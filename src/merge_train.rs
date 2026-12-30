//! Zero-business-coupled FIFO local merge-train backed by compare-and-swap refs.

use crate::slot_pool::acquire_pool_lock;
use crate::{
    atomic_write_bytes, is_valid_branch_name, is_valid_sha, json_escape, json_str_array,
    normalize_slash, normalize_slash_str, resolve_common_dir, resolve_ref, run_git, unix_now_ms,
    unix_now_nanos, Config,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

const QUEUE_FILE: &str = "merge-queue.json";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobState {
    Queued,
    Running,
    Merged,
    ConflictReturned,
    VerifyFailed,
}

impl JobState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Merged => "merged",
            Self::ConflictReturned => "conflict_returned",
            Self::VerifyFailed => "verify_failed",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "queued" => Some(Self::Queued),
            "running" => Some(Self::Running),
            "merged" => Some(Self::Merged),
            "conflict_returned" => Some(Self::ConflictReturned),
            "verify_failed" => Some(Self::VerifyFailed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeJob {
    pub job_id: String,
    pub branch: String,
    pub candidate_sha: String,
    pub expected_base_sha: String,
    pub exclusive_paths: Vec<String>,
    pub state: JobState,
    pub merged_sha: Option<String>,
    pub conflict_files: Vec<String>,
    pub message: String,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl MergeJob {
    pub fn to_json(&self) -> String {
        let j = json_escape;
        let merged = self
            .merged_sha
            .as_ref()
            .map_or("null".to_string(), |s| format!("\"{}\"", j(s)));
        format!(
            "{{\"job_id\":\"{}\",\"branch\":\"{}\",\"candidate_sha\":\"{}\",\"expected_base_sha\":\"{}\",\"exclusive_paths\":{},\"state\":\"{}\",\"merged_sha\":{merged},\"conflict_files\":{},\"message\":\"{}\",\"created_at_ms\":{},\"updated_at_ms\":{}}}",
            j(&self.job_id),
            j(&self.branch),
            j(&self.candidate_sha),
            j(&self.expected_base_sha),
            json_str_array(&self.exclusive_paths),
            self.state.as_str(),
            json_str_array(&self.conflict_files),
            j(&self.message),
            self.created_at_ms,
            self.updated_at_ms
        )
    }
}

fn queue_path(cfg: &Config, common_dir: &Path) -> PathBuf {
    common_dir.join(&cfg.pool.state_dir).join(QUEUE_FILE)
}

fn save_queue(path: &Path, jobs: &[MergeJob]) -> Result<(), String> {
    let body = format!(
        "[\n{}\n]\n",
        jobs.iter()
            .map(MergeJob::to_json)
            .collect::<Vec<_>>()
            .join(",\n")
    );
    atomic_write_bytes(path, body.as_bytes())
}

fn json_unescape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('"') => out.push('"'),
            Some('\\') => out.push('\\'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                if let Ok(code) = u32::from_str_radix(&hex, 16) {
                    if let Some(c) = char::from_u32(code) {
                        out.push(c);
                    }
                }
            }
            Some(other) => out.push(other),
            None => break,
        }
    }
    out
}

fn extract_str(obj: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\":");
    let start = obj.find(&needle)? + needle.len();
    let rest = obj[start..].trim_start();
    if rest.starts_with("null") {
        return None;
    }
    let body = rest.strip_prefix('"')?;
    let mut escaped = false;
    for (i, ch) in body.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            return Some(json_unescape(&body[..i]));
        }
    }
    None
}

fn extract_str_array(obj: &str, key: &str) -> Vec<String> {
    let needle = format!("\"{key}\":[");
    let Some(pos) = obj.find(&needle) else {
        return Vec::new();
    };
    let rest = &obj[pos + needle.len()..];
    let Some(end) = rest.find(']') else {
        return Vec::new();
    };
    let mut items = Vec::new();
    let mut cur = &rest[..end];
    while let Some(q1) = cur.find('"') {
        let body = &cur[q1 + 1..];
        let mut escaped = false;
        let mut close = None;
        for (i, ch) in body.char_indices() {
            if escaped {
                escaped = false;
                continue;
            }
            if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                close = Some(i);
                break;
            }
        }
        let Some(end_q) = close else { break };
        items.push(json_unescape(&body[..end_q]));
        cur = &body[end_q + 1..];
    }
    items
}

fn extract_u64(obj: &str, key: &str) -> Option<u64> {
    let needle = format!("\"{key}\":");
    let start = obj.find(&needle)? + needle.len();
    let rest = obj[start..].trim_start();
    let end = rest
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

fn load_queue(path: &Path) -> Vec<MergeJob> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let mut jobs = Vec::new();
    let mut depth = 0usize;
    let mut start = None;
    let mut in_str = false;
    let mut escaped = false;
    for (i, ch) in raw.char_indices() {
        if in_str {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_str = false;
            }
            continue;
        }
        match ch {
            '"' => in_str = true,
            '{' => {
                if depth == 0 {
                    start = Some(i);
                }
                depth += 1;
            }
            '}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    if let Some(s) = start.take() {
                        let obj = &raw[s..=i];
                        if let (Some(job_id), Some(branch), Some(cand), Some(state_s)) = (
                            extract_str(obj, "job_id"),
                            extract_str(obj, "branch"),
                            extract_str(obj, "candidate_sha"),
                            extract_str(obj, "state"),
                        ) {
                            jobs.push(MergeJob {
                                job_id,
                                branch,
                                candidate_sha: cand,
                                expected_base_sha: extract_str(obj, "expected_base_sha")
                                    .unwrap_or_default(),
                                exclusive_paths: extract_str_array(obj, "exclusive_paths"),
                                state: JobState::parse(&state_s).unwrap_or(JobState::Queued),
                                merged_sha: extract_str(obj, "merged_sha"),
                                conflict_files: extract_str_array(obj, "conflict_files"),
                                message: extract_str(obj, "message").unwrap_or_default(),
                                created_at_ms: extract_u64(obj, "created_at_ms").unwrap_or(0),
                                updated_at_ms: extract_u64(obj, "updated_at_ms").unwrap_or(0),
                            });
                        }
                    }
                }
            }
            _ => {}
        }
    }
    jobs
}

pub fn list_jobs(cfg: &Config) -> Result<Vec<MergeJob>, String> {
    cfg.validate()?;
    let common_dir = resolve_common_dir(&cfg.pool.repo_root)?;
    Ok(load_queue(&queue_path(cfg, &common_dir)))
}

pub fn queue_json(cfg: &Config) -> Result<String, String> {
    let jobs = list_jobs(cfg)?;
    let body = jobs
        .iter()
        .map(MergeJob::to_json)
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!("{{\"ok\":true,\"jobs\":[{body}]}}"))
}

pub fn enqueue_job(
    cfg: &Config,
    branch: &str,
    candidate_sha: &str,
    expected_base_sha: Option<&str>,
    exclusive_paths: Vec<String>,
) -> Result<MergeJob, String> {
    cfg.validate()?;
    if !is_valid_branch_name(branch) {
        return Err(format!("invalid branch name: {branch}"));
    }
    if !is_valid_sha(candidate_sha) {
        return Err(format!("invalid candidate SHA: {candidate_sha}"));
    }
    let common_dir = resolve_common_dir(&cfg.pool.repo_root)?;
    let _lock = acquire_pool_lock(cfg, &common_dir)?;
    let qpath = queue_path(cfg, &common_dir);
    let mut jobs = load_queue(&qpath);
    let base = match expected_base_sha {
        Some(s) if is_valid_sha(s) => s.to_ascii_lowercase(),
        Some(bad) => return Err(format!("invalid expected base SHA: {bad}")),
        None => resolve_ref(&common_dir, &cfg.merge_train.target_ref)
            .ok_or_else(|| format!("target ref missing: {}", cfg.merge_train.target_ref))?,
    };
    let shared: Vec<String> = cfg
        .merge_train
        .shared_tail_paths
        .iter()
        .map(|s| normalize_slash_str(s).to_ascii_lowercase())
        .collect();
    let cleaned_paths: Vec<String> = exclusive_paths
        .into_iter()
        .map(|s| normalize_slash_str(&s))
        .filter(|s| !s.is_empty())
        .collect();
    for active in jobs
        .iter()
        .filter(|j| matches!(j.state, JobState::Queued | JobState::Running))
    {
        for p in &cleaned_paths {
            let pl = p.to_ascii_lowercase();
            if shared.contains(&pl) {
                continue;
            }
            if active
                .exclusive_paths
                .iter()
                .any(|o| o.eq_ignore_ascii_case(p))
            {
                return Err(format!("queue_path_conflict:{p}:{}", active.job_id));
            }
        }
    }
    let now_ms = unix_now_ms();
    let job = MergeJob {
        job_id: format!("mt-{:016x}", unix_now_nanos() as u64 ^ (now_ms << 16)),
        branch: branch.to_string(),
        candidate_sha: candidate_sha.to_ascii_lowercase(),
        expected_base_sha: base,
        exclusive_paths: cleaned_paths,
        state: JobState::Queued,
        merged_sha: None,
        conflict_files: Vec::new(),
        message: "queued".to_string(),
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
    };
    jobs.push(job.clone());
    save_queue(&qpath, &jobs)?;
    Ok(job)
}

fn ensure_integration_slot(cfg: &Config, target_sha: &str) -> Result<PathBuf, String> {
    fs::create_dir_all(&cfg.pool.pool_root).map_err(|e| e.to_string())?;
    let slot = cfg
        .pool
        .pool_root
        .join(format!("{}train-int", cfg.pool.slot_prefix));
    if slot.exists() {
        let co = run_git(&slot, &["checkout", "--detach", "--force", target_sha]);
        if co.code != 0 {
            return Err(format!("integration checkout failed: {}", co.stderr.trim()));
        }
        let _ = run_git(&slot, &["clean", "-fd"]);
        return Ok(slot);
    }
    let out = run_git(
        &cfg.pool.repo_root,
        &[
            "worktree",
            "add",
            "--detach",
            &slot.to_string_lossy(),
            target_sha,
        ],
    );
    if out.code != 0 {
        return Err(format!(
            "create integration slot failed: {}",
            out.stderr.trim()
        ));
    }
    Ok(slot)
}

fn collect_conflicts(slot: &Path) -> Vec<String> {
    let out = run_git(slot, &["diff", "--name-only", "--diff-filter=U"]);
    out.stdout
        .lines()
        .map(normalize_slash_str)
        .filter(|s| !s.is_empty())
        .collect()
}

pub fn run_next_job(cfg: &Config) -> Result<Option<MergeJob>, String> {
    cfg.validate()?;
    let common_dir = resolve_common_dir(&cfg.pool.repo_root)?;
    let _lock = acquire_pool_lock(cfg, &common_dir)?;
    let qpath = queue_path(cfg, &common_dir);
    let mut jobs = load_queue(&qpath);
    let Some(idx) = jobs.iter().position(|j| j.state == JobState::Queued) else {
        return Ok(None);
    };
    let target_ref = cfg.merge_train.target_ref.clone();
    let old_sha = resolve_ref(&common_dir, &target_ref)
        .ok_or_else(|| format!("target ref missing: {target_ref}"))?;
    jobs[idx].state = JobState::Running;
    jobs[idx].updated_at_ms = unix_now_ms();
    save_queue(&qpath, &jobs)?;

    let slot = ensure_integration_slot(cfg, &old_sha)?;
    let cand = jobs[idx].candidate_sha.clone();
    let branch = jobs[idx].branch.clone();
    let msg = format!("merge-train: integrate {branch} ({})", &cand[..8]);
    let merge_res = match cfg.merge_train.strategy.as_str() {
        "ff-only" => run_git(&slot, &["merge", "--ff-only", &cand]),
        "squash" => {
            let sq = run_git(&slot, &["merge", "--squash", &cand]);
            if sq.code == 0 {
                run_git(&slot, &["commit", "-m", &msg])
            } else {
                sq
            }
        }
        _ => run_git(&slot, &["merge", "--no-ff", "--no-edit", "-m", &msg, &cand]),
    };

    if merge_res.code != 0 {
        let conflicts = collect_conflicts(&slot);
        let _ = run_git(&slot, &["merge", "--abort"]);
        let _ = run_git(&slot, &["reset", "--hard", &old_sha]);
        jobs[idx].state = JobState::ConflictReturned;
        jobs[idx].conflict_files = conflicts;
        jobs[idx].message = merge_res.stderr.trim().to_string();
        jobs[idx].updated_at_ms = unix_now_ms();
        save_queue(&qpath, &jobs)?;
        if !cfg.merge_train.keep_integration_slot {
            let _ = run_git(
                &cfg.pool.repo_root,
                &["worktree", "remove", "--force", &normalize_slash(&slot)],
            );
        }
        return Ok(Some(jobs[idx].clone()));
    }

    if let Some((prog, args)) = cfg.merge_train.verify_command.split_first() {
        let status = Command::new(prog)
            .args(args)
            .current_dir(&slot)
            .status()
            .map_err(|e| format!("verify_command failed to spawn: {e}"))?;
        if !status.success() {
            let _ = run_git(&slot, &["reset", "--hard", &old_sha]);
            jobs[idx].state = JobState::VerifyFailed;
            jobs[idx].message = format!("verify_command exited with {:?}", status.code());
            jobs[idx].updated_at_ms = unix_now_ms();
            save_queue(&qpath, &jobs)?;
            return Ok(Some(jobs[idx].clone()));
        }
    }

    let head_out = run_git(&slot, &["rev-parse", "HEAD"]);
    if head_out.code != 0 {
        return Err(format!("rev-parse failed: {}", head_out.stderr.trim()));
    }
    let new_sha = head_out.stdout.trim().to_ascii_lowercase();
    let cas = run_git(
        &cfg.pool.repo_root,
        &["update-ref", &target_ref, &new_sha, &old_sha],
    );
    if cas.code != 0 {
        jobs[idx].state = JobState::ConflictReturned;
        jobs[idx].message = format!("cas_update_ref_failed: {}", cas.stderr.trim());
        jobs[idx].updated_at_ms = unix_now_ms();
        save_queue(&qpath, &jobs)?;
        return Ok(Some(jobs[idx].clone()));
    }
    if cfg.merge_train.allow_remote_push {
        let _ = run_git(&cfg.pool.repo_root, &["push", "origin", &target_ref]);
    }
    if !cfg.merge_train.keep_integration_slot {
        let _ = run_git(
            &cfg.pool.repo_root,
            &["worktree", "remove", "--force", &normalize_slash(&slot)],
        );
    }

    jobs[idx].state = JobState::Merged;
    jobs[idx].merged_sha = Some(new_sha);
    jobs[idx].message = "merged".to_string();
    jobs[idx].updated_at_ms = unix_now_ms();
    save_queue(&qpath, &jobs)?;
    Ok(Some(jobs[idx].clone()))
}

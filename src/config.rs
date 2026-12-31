//! Configuration structs, TOML parser, validation, and clean-room safety policy helpers.

use crate::{json_escape, json_str_array, normalize_slash, normalize_target_ref};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolConfig {
    pub repo_root: PathBuf,
    pub pool_root: PathBuf,
    pub state_dir: String,
    pub slot_prefix: String,
    pub branch_prefix: String,
    pub lock_namespace: String,
    pub target_ref: String,
    pub max_slots: usize,
    pub warm_target: usize,
    pub global_max_linked_worktrees: usize,
    pub parked_ref_prefix: String,
    pub parked_records_subdir: String,
    pub pending_scope_dirs: Vec<String>,
    pub protected_markers: Vec<String>,
    pub disposable_ignored_roots: Vec<String>,
    pub seal_max_age_secs: u64,
    pub lock_timeout_ms: u64,
    pub move_retry_delays_ms: Vec<u64>,
    pub protected_branches: Vec<String>,
    pub infra_path_patterns: Vec<String>,
    pub preserve_local_paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaperConfig {
    pub start_time_tolerance_ms: u64,
    pub dead_owner_grace_secs: u64,
    pub idle_ttl_secs: u64,
    pub require_merged_for_removal: bool,
    pub dry_run_default: bool,
    pub unlock_dead_pid_merged: bool,
    pub dead_pid_start_time_slack_ms: u64,
    pub locked_dead_pid_ttl_secs: u64,
    pub reclaimable_lock_prefixes: Vec<String>,
    pub protected_lock_prefixes: Vec<String>,
    pub completed_admin_files: Vec<String>,
    pub terminal_intent_states: Vec<String>,
    pub revalidate_under_pool_lock: bool,
    pub preserve_non_disposable_ignored: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollisionConfig {
    pub max_workers: usize,
    pub recent_commit_count: usize,
    pub max_age_hours: u64,
    pub clean_cache_ttl_secs: u64,
    pub max_files_per_sibling: usize,
    pub enable_clean_cache: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeTrainConfig {
    pub target_ref: String,
    pub strategy: String,
    pub shared_tail_paths: Vec<String>,
    pub verify_command: Vec<String>,
    pub allow_remote_push: bool,
    pub keep_integration_slot: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub pool: PoolConfig,
    pub reaper: ReaperConfig,
    pub collision: CollisionConfig,
    pub merge_train: MergeTrainConfig,
}

pub fn normalize_ref_prefix(raw: &str) -> String {
    let trimmed = raw.trim().replace('\\', "/");
    if trimmed.is_empty() {
        return String::new();
    }
    let with_refs = if trimmed.starts_with("refs/") {
        trimmed
    } else {
        format!("refs/{}", trimmed.trim_start_matches('/'))
    };
    format!("{}/", with_refs.trim_end_matches('/'))
}

fn norm_rel_policy_path(raw: &str) -> String {
    let s = raw.trim().trim_matches('"').replace('\\', "/");
    s.strip_prefix("./").unwrap_or(&s).to_string()
}

fn is_unsafe_rel_path(rel: &str) -> bool {
    if rel.is_empty() || rel.starts_with('/') {
        return true;
    }
    let b = rel.as_bytes();
    if b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':' {
        return true;
    }
    rel.split('/').any(|seg| seg == "..")
}

pub fn is_path_preserved_or_marked(
    rel: &str,
    preserve_local_paths: &[String],
    protected_markers: &[String],
) -> bool {
    let norm = norm_rel_policy_path(rel);
    if norm.is_empty() {
        return false;
    }
    let lower = norm.to_ascii_lowercase();
    for marker in protected_markers {
        let m = marker.trim().to_ascii_lowercase();
        if !m.is_empty() && (lower == m || lower.ends_with(&format!("/{m}"))) {
            return true;
        }
    }
    for kept in preserve_local_paths {
        let p = norm_rel_policy_path(kept)
            .trim_end_matches('/')
            .to_ascii_lowercase();
        if !p.is_empty() && (lower == p || lower.starts_with(&format!("{p}/"))) {
            return true;
        }
    }
    false
}

/// Returns true only when `rel` is a safe relative path under an allowlisted disposable root
/// and does not match any protected marker or preserved local path.
pub fn is_disposable_ignored_path(
    rel: &str,
    disposable_roots: &[String],
    preserve_local_paths: &[String],
    protected_markers: &[String],
) -> bool {
    let norm = norm_rel_policy_path(rel);
    if is_unsafe_rel_path(&norm) {
        return false;
    }
    if is_path_preserved_or_marked(&norm, preserve_local_paths, protected_markers) {
        return false;
    }
    let lower = norm.to_ascii_lowercase();
    disposable_roots.iter().any(|root| {
        let r = norm_rel_policy_path(root)
            .trim_end_matches('/')
            .to_ascii_lowercase();
        !r.is_empty() && (lower == r || lower.starts_with(&format!("{r}/")))
    })
}

/// Bidirectional dead-PID lock eligibility filter (rejects empty, idle, infra, review,
/// and protected lock reasons; allows only explicit reclaimable prefixes or parked/active locks).
pub fn is_lock_reason_reclaimable(
    reason: &str,
    lock_namespace: &str,
    reaper: &ReaperConfig,
) -> bool {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return false;
    }
    let idle = format!("{lock_namespace}:idle");
    let infra = format!("{lock_namespace}:infra");
    let review = format!("{lock_namespace}:review");
    if trimmed == idle || trimmed == infra || trimmed == review {
        return false;
    }
    if reaper
        .protected_lock_prefixes
        .iter()
        .any(|p| !p.trim().is_empty() && trimmed.starts_with(p.trim()))
    {
        return false;
    }
    let parked = format!("{lock_namespace}:parked:");
    let active = format!("{lock_namespace}:active");
    if trimmed.starts_with(&parked)
        || trimmed == active
        || trimmed.starts_with(&format!("{active}:"))
    {
        return true;
    }
    reaper
        .reclaimable_lock_prefixes
        .iter()
        .any(|p| !p.trim().is_empty() && trimmed.starts_with(p.trim()))
}

impl Config {
    pub fn default_with_roots(repo_root: PathBuf, pool_root: PathBuf) -> Self {
        let s = |v: &str| v.to_string();
        Self {
            pool: PoolConfig {
                repo_root,
                pool_root,
                state_dir: s(".worktree-pool"),
                slot_prefix: s("slot-"),
                branch_prefix: s("wt/"),
                lock_namespace: s("worktree-pool"),
                target_ref: s("refs/heads/main"),
                max_slots: 16,
                warm_target: 2,
                global_max_linked_worktrees: 12,
                parked_ref_prefix: s("refs/wtforge-parked/"),
                parked_records_subdir: s("parked-sessions"),
                pending_scope_dirs: Vec::new(),
                protected_markers: vec![s(".delivered-v1"), s(".keep")],
                disposable_ignored_roots: Vec::new(),
                seal_max_age_secs: 86_400,
                lock_timeout_ms: 5_000,
                move_retry_delays_ms: vec![150, 300, 500, 800],
                protected_branches: vec![s("main"), s("master")],
                infra_path_patterns: Vec::new(),
                preserve_local_paths: vec![s(".env"), s(".env.local")],
            },
            reaper: ReaperConfig {
                start_time_tolerance_ms: 2_000,
                dead_owner_grace_secs: 30,
                idle_ttl_secs: 0,
                require_merged_for_removal: true,
                dry_run_default: true,
                unlock_dead_pid_merged: false,
                dead_pid_start_time_slack_ms: 600_000,
                locked_dead_pid_ttl_secs: 21_600,
                reclaimable_lock_prefixes: vec![s("initializing")],
                protected_lock_prefixes: vec![s("added with --lock")],
                completed_admin_files: vec![
                    s("commondir"),
                    s("gitdir"),
                    s("HEAD"),
                    s("index"),
                    s("ORIG_HEAD"),
                    s("locked"),
                    s("COMMIT_EDITMSG"),
                    s("FETCH_HEAD"),
                ],
                terminal_intent_states: vec![
                    s("merged"),
                    s("conflict_returned"),
                    s("gate_failed"),
                    s("cancelled"),
                ],
                revalidate_under_pool_lock: true,
                preserve_non_disposable_ignored: true,
            },
            collision: CollisionConfig {
                max_workers: 8,
                recent_commit_count: 10,
                max_age_hours: 72,
                clean_cache_ttl_secs: 600,
                max_files_per_sibling: 200,
                enable_clean_cache: true,
            },
            merge_train: MergeTrainConfig {
                target_ref: s("refs/heads/main"),
                strategy: s("no-ff"),
                shared_tail_paths: Vec::new(),
                verify_command: Vec::new(),
                allow_remote_push: false,
                keep_integration_slot: true,
            },
        }
    }

    pub fn load_from_file(path: &Path) -> Result<Self, String> {
        let raw = fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
        Self::from_toml_str(&raw)
    }

    pub fn from_toml_str(input: &str) -> Result<Self, String> {
        let (mut cfg, mut sec) = (Self::default_with_roots(PathBuf::new(), PathBuf::new()), "");
        for (i, raw) in input.lines().enumerate() {
            let line = strip_comment(raw).trim();
            if line.is_empty() {
                continue;
            }
            if let Some(h) = line
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .map(str::trim)
            {
                if matches!(h, "pool" | "reaper" | "collision" | "merge_train") {
                    sec = h;
                    continue;
                }
                return Err(format!("line {}: unknown section [{h}]", i + 1));
            }
            let (k, v) = line
                .split_once('=')
                .ok_or_else(|| format!("line {}: expected k = v", i + 1))?;
            apply_kv(&mut cfg, sec, k.trim(), v.trim())
                .map_err(|e| format!("line {} ([{sec}].{}): {e}", i + 1, k.trim()))?;
        }
        cfg.pool.target_ref = normalize_target_ref(&cfg.pool.target_ref);
        cfg.pool.parked_ref_prefix = normalize_ref_prefix(&cfg.pool.parked_ref_prefix);
        cfg.merge_train.target_ref = normalize_target_ref(&cfg.merge_train.target_ref);
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), String> {
        let p = &self.pool;
        if p.repo_root.as_os_str().is_empty() || p.pool_root.as_os_str().is_empty() {
            return Err("pool.repo_root and pool.pool_root must be configured".into());
        }
        if p.state_dir.trim().is_empty()
            || p.state_dir.contains(['/', '\\'])
            || matches!(p.state_dir.as_str(), "." | "..")
        {
            return Err("pool.state_dir must be a single directory name".into());
        }
        if p.slot_prefix.trim().is_empty() || p.branch_prefix.trim().is_empty() {
            return Err("pool.slot_prefix and pool.branch_prefix must be non-empty".into());
        }
        if p.lock_namespace.trim().is_empty() || p.lock_namespace.contains([':', '/', '\\']) {
            return Err("pool.lock_namespace must be non-empty and free of :/\\".into());
        }
        if p.max_slots == 0 || p.warm_target > p.max_slots {
            return Err("require 1 <= max_slots and warm_target <= max_slots".into());
        }
        if p.global_max_linked_worktrees == 0 {
            return Err("pool.global_max_linked_worktrees must be >= 1".into());
        }
        if !p.parked_ref_prefix.starts_with("refs/")
            || !p.parked_ref_prefix.ends_with('/')
            || p.parked_ref_prefix.contains("..")
            || p.parked_ref_prefix
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
        {
            return Err("pool.parked_ref_prefix must be a clean refs/<name>/ prefix".into());
        }
        if p.parked_records_subdir.trim().is_empty()
            || p.parked_records_subdir.contains(['/', '\\'])
            || matches!(p.parked_records_subdir.as_str(), "." | "..")
        {
            return Err("pool.parked_records_subdir must be a single directory name".into());
        }
        if !matches!(
            self.merge_train.strategy.as_str(),
            "no-ff" | "ff-only" | "squash"
        ) {
            return Err("merge_train.strategy must be no-ff, ff-only, or squash".into());
        }
        Ok(())
    }

    pub fn to_json(&self) -> String {
        let (p, r, c, m) = (&self.pool, &self.reaper, &self.collision, &self.merge_train);
        let d: Vec<String> = p.move_retry_delays_ms.iter().map(u64::to_string).collect();
        let (j, a) = (json_escape, json_str_array);
        format!(
            concat!(
                "{{\"pool\":{{\"repo_root\":\"{}\",\"pool_root\":\"{}\",\"state_dir\":\"{}\",\"slot_prefix\":\"{}\",\"branch_prefix\":\"{}\",\"lock_namespace\":\"{}\",\"target_ref\":\"{}\",\"max_slots\":{},\"warm_target\":{},\"global_max_linked_worktrees\":{},\"parked_ref_prefix\":\"{}\",\"parked_records_subdir\":\"{}\",\"pending_scope_dirs\":{},\"protected_markers\":{},\"disposable_ignored_roots\":{},\"seal_max_age_secs\":{},\"lock_timeout_ms\":{},\"move_retry_delays_ms\":[{}],\"protected_branches\":{},\"infra_path_patterns\":{},\"preserve_local_paths\":{}}},",
                "\"reaper\":{{\"start_time_tolerance_ms\":{},\"dead_owner_grace_secs\":{},\"idle_ttl_secs\":{},\"require_merged_for_removal\":{},\"dry_run_default\":{},\"unlock_dead_pid_merged\":{},\"dead_pid_start_time_slack_ms\":{},\"locked_dead_pid_ttl_secs\":{},\"reclaimable_lock_prefixes\":{},\"protected_lock_prefixes\":{},\"completed_admin_files\":{},\"terminal_intent_states\":{},\"revalidate_under_pool_lock\":{},\"preserve_non_disposable_ignored\":{}}},",
                "\"collision\":{{\"max_workers\":{},\"recent_commit_count\":{},\"max_age_hours\":{},\"clean_cache_ttl_secs\":{},\"max_files_per_sibling\":{},\"enable_clean_cache\":{}}},",
                "\"merge_train\":{{\"target_ref\":\"{}\",\"strategy\":\"{}\",\"shared_tail_paths\":{},\"verify_command\":{},\"allow_remote_push\":{},\"keep_integration_slot\":{}}}}}"
            ),
            j(&normalize_slash(&p.repo_root)), j(&normalize_slash(&p.pool_root)),
            j(&p.state_dir), j(&p.slot_prefix), j(&p.branch_prefix), j(&p.lock_namespace),
            j(&p.target_ref), p.max_slots, p.warm_target, p.global_max_linked_worktrees,
            j(&p.parked_ref_prefix), j(&p.parked_records_subdir), a(&p.pending_scope_dirs),
            a(&p.protected_markers), a(&p.disposable_ignored_roots), p.seal_max_age_secs,
            p.lock_timeout_ms, d.join(","), a(&p.protected_branches), a(&p.infra_path_patterns),
            a(&p.preserve_local_paths), r.start_time_tolerance_ms, r.dead_owner_grace_secs,
            r.idle_ttl_secs, r.require_merged_for_removal, r.dry_run_default,
            r.unlock_dead_pid_merged, r.dead_pid_start_time_slack_ms, r.locked_dead_pid_ttl_secs,
            a(&r.reclaimable_lock_prefixes), a(&r.protected_lock_prefixes),
            a(&r.completed_admin_files), a(&r.terminal_intent_states),
            r.revalidate_under_pool_lock, r.preserve_non_disposable_ignored,
            c.max_workers, c.recent_commit_count, c.max_age_hours, c.clean_cache_ttl_secs,
            c.max_files_per_sibling, c.enable_clean_cache, j(&m.target_ref), j(&m.strategy),
            a(&m.shared_tail_paths), a(&m.verify_command), m.allow_remote_push, m.keep_integration_slot,
        )
    }
}

#[derive(Default)]
struct Quote {
    dbl: bool,
    sgl: bool,
    esc: bool,
}
impl Quote {
    fn step(&mut self, c: char) -> bool {
        if self.esc {
            self.esc = false;
            return true;
        }
        if self.dbl {
            self.esc = c == '\\';
            self.dbl = c != '"';
            return true;
        }
        if self.sgl {
            self.sgl = c != '\'';
            return true;
        }
        (self.dbl, self.sgl) = (c == '"', c == '\'');
        false
    }
}

fn strip_comment(line: &str) -> &str {
    let mut q = Quote::default();
    line.char_indices()
        .find(|&(_, c)| !q.step(c) && c == '#')
        .map_or(line, |(i, _)| &line[..i])
}

fn parse_str(v: &str) -> Result<String, String> {
    if let Some(s) = v.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        return Ok(s.into());
    }
    let inner = v
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .ok_or("expected string")?;
    let (mut out, mut it) = (String::with_capacity(inner.len()), inner.chars());
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        out.push(match it.next() {
            Some('\\') => '\\',
            Some('"') => '"',
            Some('n') => '\n',
            Some('r') => '\r',
            Some('t') => '\t',
            Some(o) => return Err(format!("bad escape \\{o}")),
            None => return Err("trailing \\".into()),
        });
    }
    Ok(out)
}

fn parse_bool(v: &str) -> Result<bool, String> {
    match v {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err("expected bool".into()),
    }
}

fn parse_u64(v: &str) -> Result<u64, String> {
    v.replace('_', "")
        .parse()
        .map_err(|_| format!("invalid int '{v}'"))
}

fn parse_arr<T>(v: &str, f: fn(&str) -> Result<T, String>) -> Result<Vec<T>, String> {
    let inner = v
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or("expected array")?;
    let (mut out, mut st, mut q) = (Vec::new(), 0usize, Quote::default());
    for (i, c) in inner.char_indices() {
        if !q.step(c) && c == ',' {
            let p = inner[st..i].trim();
            if !p.is_empty() {
                out.push(f(p)?);
            }
            st = i + 1;
        }
    }
    if q.dbl || q.sgl {
        return Err("unterminated quote".into());
    }
    let tail = inner[st..].trim();
    if !tail.is_empty() {
        out.push(f(tail)?);
    }
    Ok(out)
}

fn apply_kv(cfg: &mut Config, sec: &str, k: &str, v: &str) -> Result<(), String> {
    let (p, r, c, m) = (
        &mut cfg.pool,
        &mut cfg.reaper,
        &mut cfg.collision,
        &mut cfg.merge_train,
    );
    match (sec, k) {
        ("pool", "repo_root") => p.repo_root = PathBuf::from(parse_str(v)?),
        ("pool", "pool_root") => p.pool_root = PathBuf::from(parse_str(v)?),
        ("pool", "state_dir") => p.state_dir = parse_str(v)?,
        ("pool", "slot_prefix") => p.slot_prefix = parse_str(v)?,
        ("pool", "branch_prefix") => p.branch_prefix = parse_str(v)?,
        ("pool", "lock_namespace") => p.lock_namespace = parse_str(v)?,
        ("pool", "target_ref") => p.target_ref = parse_str(v)?,
        ("pool", "max_slots") => p.max_slots = parse_u64(v)? as usize,
        ("pool", "warm_target") => p.warm_target = parse_u64(v)? as usize,
        ("pool", "global_max_linked_worktrees") => {
            p.global_max_linked_worktrees = parse_u64(v)? as usize
        }
        ("pool", "parked_ref_prefix") => p.parked_ref_prefix = parse_str(v)?,
        ("pool", "parked_records_subdir") => p.parked_records_subdir = parse_str(v)?,
        ("pool", "pending_scope_dirs") => p.pending_scope_dirs = parse_arr(v, parse_str)?,
        ("pool", "protected_markers") => p.protected_markers = parse_arr(v, parse_str)?,
        ("pool", "disposable_ignored_roots") => {
            p.disposable_ignored_roots = parse_arr(v, parse_str)?
        }
        ("pool", "seal_max_age_secs") => p.seal_max_age_secs = parse_u64(v)?,
        ("pool", "lock_timeout_ms") => p.lock_timeout_ms = parse_u64(v)?,
        ("pool", "move_retry_delays_ms") => p.move_retry_delays_ms = parse_arr(v, parse_u64)?,
        ("pool", "protected_branches") => p.protected_branches = parse_arr(v, parse_str)?,
        ("pool", "infra_path_patterns") => p.infra_path_patterns = parse_arr(v, parse_str)?,
        ("pool", "preserve_local_paths") => p.preserve_local_paths = parse_arr(v, parse_str)?,
        ("reaper", "start_time_tolerance_ms") => r.start_time_tolerance_ms = parse_u64(v)?,
        ("reaper", "dead_owner_grace_secs") => r.dead_owner_grace_secs = parse_u64(v)?,
        ("reaper", "idle_ttl_secs") => r.idle_ttl_secs = parse_u64(v)?,
        ("reaper", "require_merged_for_removal") => r.require_merged_for_removal = parse_bool(v)?,
        ("reaper", "dry_run_default") => r.dry_run_default = parse_bool(v)?,
        ("reaper", "unlock_dead_pid_merged") => r.unlock_dead_pid_merged = parse_bool(v)?,
        ("reaper", "dead_pid_start_time_slack_ms") => {
            r.dead_pid_start_time_slack_ms = parse_u64(v)?
        }
        ("reaper", "locked_dead_pid_ttl_secs") => r.locked_dead_pid_ttl_secs = parse_u64(v)?,
        ("reaper", "reclaimable_lock_prefixes") => {
            r.reclaimable_lock_prefixes = parse_arr(v, parse_str)?
        }
        ("reaper", "protected_lock_prefixes") => {
            r.protected_lock_prefixes = parse_arr(v, parse_str)?
        }
        ("reaper", "completed_admin_files") => r.completed_admin_files = parse_arr(v, parse_str)?,
        ("reaper", "terminal_intent_states") => r.terminal_intent_states = parse_arr(v, parse_str)?,
        ("reaper", "revalidate_under_pool_lock") => r.revalidate_under_pool_lock = parse_bool(v)?,
        ("reaper", "preserve_non_disposable_ignored") => {
            r.preserve_non_disposable_ignored = parse_bool(v)?
        }
        ("collision", "max_workers") => c.max_workers = parse_u64(v)? as usize,
        ("collision", "recent_commit_count") => c.recent_commit_count = parse_u64(v)? as usize,
        ("collision", "max_age_hours") => c.max_age_hours = parse_u64(v)?,
        ("collision", "clean_cache_ttl_secs") => c.clean_cache_ttl_secs = parse_u64(v)?,
        ("collision", "max_files_per_sibling") => c.max_files_per_sibling = parse_u64(v)? as usize,
        ("collision", "enable_clean_cache") => c.enable_clean_cache = parse_bool(v)?,
        ("merge_train", "target_ref") => m.target_ref = parse_str(v)?,
        ("merge_train", "strategy") => m.strategy = parse_str(v)?,
        ("merge_train", "shared_tail_paths") => m.shared_tail_paths = parse_arr(v, parse_str)?,
        ("merge_train", "verify_command") => m.verify_command = parse_arr(v, parse_str)?,
        ("merge_train", "allow_remote_push") => m.allow_remote_push = parse_bool(v)?,
        ("merge_train", "keep_integration_slot") => m.keep_integration_slot = parse_bool(v)?,
        _ => return Err("unknown config key".into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_toml_config_with_bounded_and_safety_keys() {
        let doc = "# sample\n[pool]\nrepo_root = '/tmp/r'\npool_root = '/tmp/p'\nbranch_prefix = \"agent/\"\nslot_prefix = \"warm-\"\ntarget_ref = \"develop\"\nmax_slots = 8\nwarm_target = 3\nglobal_max_linked_worktrees = 12\nparked_ref_prefix = \"refs/custom-parked\"\nparked_records_subdir = \"parked\"\ndisposable_ignored_roots = [\".tmp-cache/\", \"web/node_modules/\"]\nmove_retry_delays_ms = [50, 100]\n[reaper]\nstart_time_tolerance_ms = 1500\ndry_run_default = false\nunlock_dead_pid_merged = true\ndead_pid_start_time_slack_ms = 600000\nlocked_dead_pid_ttl_secs = 21600\nreclaimable_lock_prefixes = [\"initializing\", \"stale-agent;\"]\n[collision]\nenable_clean_cache = false\n[merge_train]\nstrategy = \"ff-only\"\nverify_command = [\"cargo\", \"check\"]\n";
        let cfg = Config::from_toml_str(doc).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.pool.branch_prefix, "agent/");
        assert_eq!(cfg.pool.target_ref, "refs/heads/develop");
        assert_eq!(cfg.pool.max_slots, 8);
        assert_eq!(cfg.pool.global_max_linked_worktrees, 12);
        assert_eq!(cfg.pool.parked_ref_prefix, "refs/custom-parked/");
        assert_eq!(cfg.pool.parked_records_subdir, "parked");
        assert_eq!(cfg.pool.move_retry_delays_ms, vec![50, 100]);
        assert!(!cfg.reaper.dry_run_default);
        assert!(cfg.reaper.unlock_dead_pid_merged);
        assert_eq!(cfg.reaper.idle_ttl_secs, 0);
        assert!(!cfg.collision.enable_clean_cache);
        assert_eq!(cfg.merge_train.strategy, "ff-only");
        assert!(cfg.to_json().contains("\"global_max_linked_worktrees\":12"));
    }

    #[test]
    fn validates_bounded_pool_and_parked_ref_prefix() {
        let mut cfg = Config::default_with_roots(PathBuf::from("/r"), PathBuf::from("/p"));
        cfg.pool.global_max_linked_worktrees = 0;
        assert!(cfg.validate().is_err());
        cfg.pool.global_max_linked_worktrees = 12;
        cfg.pool.parked_ref_prefix = "refs/../bad/".into();
        assert!(cfg.validate().is_err());
        cfg.pool.parked_ref_prefix = "refs/wtforge-parked/".into();
        cfg.pool.parked_records_subdir = "a/b".into();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn enforces_disposable_ignored_and_reclaimable_lock_rules() {
        let disposable = vec![".tmp-cache/".into(), "web/node_modules/".into()];
        let preserved = vec![".env.local".into(), "data-local/".into()];
        let markers = vec![".keep".into(), ".delivered-v1".into()];
        assert!(is_disposable_ignored_path(
            "web/node_modules/pkg/index.js",
            &disposable,
            &preserved,
            &markers
        ));
        assert!(!is_disposable_ignored_path(
            ".tmp-cache/.keep",
            &disposable,
            &preserved,
            &markers
        ));
        assert!(!is_disposable_ignored_path(
            "data-local/state.db",
            &disposable,
            &preserved,
            &markers
        ));
        assert!(!is_disposable_ignored_path(
            "../outside",
            &disposable,
            &preserved,
            &markers
        ));
        assert!(!is_disposable_ignored_path(
            "unknown-dir/file",
            &disposable,
            &preserved,
            &markers
        ));

        let mut cfg = Config::default_with_roots(PathBuf::from("/r"), PathBuf::from("/p"));
        cfg.reaper
            .reclaimable_lock_prefixes
            .push("stale-task;".into());
        assert!(!is_lock_reason_reclaimable(
            "",
            "worktree-pool",
            &cfg.reaper
        ));
        assert!(!is_lock_reason_reclaimable(
            "worktree-pool:idle",
            "worktree-pool",
            &cfg.reaper
        ));
        assert!(!is_lock_reason_reclaimable(
            "worktree-pool:infra",
            "worktree-pool",
            &cfg.reaper
        ));
        assert!(!is_lock_reason_reclaimable(
            "worktree-pool:review",
            "worktree-pool",
            &cfg.reaper
        ));
        assert!(!is_lock_reason_reclaimable(
            "added with --lock",
            "worktree-pool",
            &cfg.reaper
        ));
        assert!(is_lock_reason_reclaimable(
            "initializing",
            "worktree-pool",
            &cfg.reaper
        ));
        assert!(is_lock_reason_reclaimable(
            "worktree-pool:parked:sess-1",
            "worktree-pool",
            &cfg.reaper
        ));
        assert!(is_lock_reason_reclaimable(
            "stale-task; owner exit",
            "worktree-pool",
            &cfg.reaper
        ));
    }

    #[test]
    fn validates_branch_and_sha_rules() {
        assert!(crate::is_valid_branch_name("wt/feature-1"));
        assert!(!crate::is_valid_branch_name("wt/../bad"));
        assert!(!crate::is_valid_branch_name("wt/bad.lock"));
        assert!(crate::is_valid_sha(
            "0123456789abcdef0123456789abcdef01234567"
        ));
        assert!(!crate::is_valid_sha("short"));
    }
}

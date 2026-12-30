//! Parallel cross-worktree file collision auditor with clean-state caching.

use crate::slot_pool::{self, SlotState};
use crate::{
    atomic_write_bytes, file_fingerprint, fnv1a_64, json_escape, json_str_array,
    matches_infra_pattern, norm_cmp, normalize_slash, normalize_slash_str, read_locked_reason,
    resolve_common_dir, resolve_head_sha, resolve_ref, run_git, run_git_owned, unix_now_secs,
    Config,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Instant, UNIX_EPOCH};

const CLEAN_CACHE_FILE: &str = "collision-clean.tsv";

#[derive(Clone)]
struct CleanEntry {
    head_sha: String,
    index_len: u64,
    index_mtime_ns: u128,
    root_count: usize,
    root_hash: u64,
    ts_unix: u64,
}

struct WorktreeCand {
    path: PathBuf,
    path_slash: String,
    branch: String,
    check_ahead: bool,
    cache_fp: Option<(String, String, u64, u128, usize, u64)>,
}

#[derive(Debug, Clone)]
pub struct RecentCommit {
    pub sha: String,
    pub subject: String,
    pub files: Vec<String>,
    pub areas: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct ActiveSibling {
    pub path: String,
    pub branch: String,
    pub dirty_count: usize,
    pub ahead_count: usize,
    pub files: Vec<String>,
    pub areas: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct FileCollision {
    pub file: String,
    pub siblings: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct AreaOverlap {
    pub area: String,
    pub siblings: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct CollisionReport {
    pub target_ref: String,
    pub target_head: String,
    pub recent_commits: Vec<RecentCommit>,
    pub active_siblings: Vec<ActiveSibling>,
    pub exact_collisions: Vec<FileCollision>,
    pub area_overlaps: Vec<AreaOverlap>,
    pub skipped_uninitialized: usize,
    pub elapsed_ms: u128,
}

impl CollisionReport {
    pub fn has_collisions(&self) -> bool {
        !self.exact_collisions.is_empty()
    }

    pub fn to_json(&self) -> String {
        let j = json_escape;
        let a = json_str_array;
        let commits = self
            .recent_commits
            .iter()
            .map(|c| {
                format!(
                    "{{\"sha\":\"{}\",\"subject\":\"{}\",\"files\":{},\"areas\":{}}}",
                    j(&c.sha),
                    j(&c.subject),
                    a(&c.files),
                    a(&c.areas)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let siblings = self
            .active_siblings
            .iter()
            .map(|s| {
                format!(
                    "{{\"path\":\"{}\",\"branch\":\"{}\",\"dirty_count\":{},\"ahead_count\":{},\"files\":{},\"areas\":{}}}",
                    j(&s.path),
                    j(&s.branch),
                    s.dirty_count,
                    s.ahead_count,
                    a(&s.files),
                    a(&s.areas)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let exact = self
            .exact_collisions
            .iter()
            .map(|c| {
                format!(
                    "{{\"file\":\"{}\",\"siblings\":{}}}",
                    j(&c.file),
                    a(&c.siblings)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let areas = self
            .area_overlaps
            .iter()
            .map(|c| {
                format!(
                    "{{\"area\":\"{}\",\"siblings\":{}}}",
                    j(&c.area),
                    a(&c.siblings)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{{\"ok\":true,\"target_ref\":\"{}\",\"target_head\":\"{}\",\"recent_commits\":[{commits}],\"active_siblings\":[{siblings}],\"exact_collisions\":[{exact}],\"area_overlaps\":[{areas}],\"skipped_uninitialized\":{},\"elapsed_ms\":{}}}",
            j(&self.target_ref),
            j(&self.target_head),
            self.skipped_uninitialized,
            self.elapsed_ms
        )
    }
}

fn norm_rel(raw: &str) -> String {
    let mut s = normalize_slash_str(raw);
    while let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    s.trim_end_matches('/').to_string()
}

fn area_of(rel: &str) -> String {
    let n = norm_rel(rel);
    let segs: Vec<&str> = n.split('/').filter(|s| !s.is_empty()).collect();
    match segs.as_slice() {
        [] => String::new(),
        [a] => (*a).to_string(),
        [a, b, ..] => format!("{a}/{b}"),
    }
}

fn unique_areas(files: &[String]) -> Vec<String> {
    files
        .iter()
        .map(|f| area_of(f))
        .filter(|a| !a.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn root_fp(slot: &Path) -> Option<(usize, u64)> {
    let mut names: Vec<String> = fs::read_dir(slot)
        .ok()?
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| !n.eq_ignore_ascii_case(".git"))
        .map(|n| {
            if cfg!(windows) {
                n.to_ascii_lowercase()
            } else {
                n
            }
        })
        .collect();
    names.sort();
    let mut buf = Vec::new();
    for n in &names {
        buf.extend_from_slice(n.as_bytes());
        buf.push(0xff);
    }
    Some((names.len(), fnv1a_64(&buf)))
}

fn cache_file(cfg: &Config, common_dir: &Path) -> PathBuf {
    common_dir.join(&cfg.pool.state_dir).join(CLEAN_CACHE_FILE)
}

fn load_cache(path: &Path, now: u64, ttl: u64) -> HashMap<String, CleanEntry> {
    let mut map = HashMap::new();
    let Ok(raw) = fs::read_to_string(path) else {
        return map;
    };
    for line in raw.lines() {
        let cols: Vec<&str> = line.split('\t').collect();
        if cols.len() != 7 {
            continue;
        }
        let (Ok(il), Ok(im), Ok(rc), Ok(rh), Ok(ts)) = (
            cols[2].parse(),
            cols[3].parse(),
            cols[4].parse(),
            u64::from_str_radix(cols[5], 16),
            cols[6].parse(),
        ) else {
            continue;
        };
        if now.saturating_sub(ts) <= ttl {
            map.insert(
                cols[0].to_string(),
                CleanEntry {
                    head_sha: cols[1].to_ascii_lowercase(),
                    index_len: il,
                    index_mtime_ns: im,
                    root_count: rc,
                    root_hash: rh,
                    ts_unix: ts,
                },
            );
        }
    }
    map
}

fn save_cache(path: &Path, map: &HashMap<String, CleanEntry>) {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    let body = keys
        .into_iter()
        .map(|k| {
            let e = &map[k];
            format!(
                "{k}\t{}\t{}\t{}\t{}\t{:016x}\t{}",
                e.head_sha, e.index_len, e.index_mtime_ns, e.root_count, e.root_hash, e.ts_unix
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let _ = atomic_write_bytes(path, format!("{body}\n").as_bytes());
}

fn file_mtime_secs(path: &Path) -> Option<u64> {
    fs::metadata(path)
        .ok()?
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs())
}

fn collect_recent_commits(repo: &Path, target_ref: &str, count: usize) -> Vec<RecentCommit> {
    if count == 0 {
        return Vec::new();
    }
    let out = run_git(
        repo,
        &[
            "-c",
            "core.quotePath=false",
            "log",
            "-n",
            &count.to_string(),
            "--no-renames",
            "--name-only",
            "--format=__C__%h%x09%s",
            target_ref,
            "--",
        ],
    );
    if out.code != 0 {
        return Vec::new();
    }
    let mut list = Vec::new();
    let mut cur: Option<(String, String, Vec<String>)> = None;
    for raw in out.stdout.lines() {
        let line = raw.trim_end_matches('\r');
        if let Some(meta) = line.strip_prefix("__C__") {
            if let Some((sha, subject, files)) = cur.take() {
                let areas = unique_areas(&files);
                list.push(RecentCommit {
                    sha,
                    subject,
                    files,
                    areas,
                });
            }
            let (sha, subj) = meta.split_once('\t').unwrap_or((meta, ""));
            cur = Some((sha.into(), subj.into(), Vec::new()));
        } else if let Some((_, _, ref mut files)) = cur {
            let rel = norm_rel(line);
            if !rel.is_empty() {
                files.push(rel);
            }
        }
    }
    if let Some((sha, subject, files)) = cur {
        let areas = unique_areas(&files);
        list.push(RecentCommit {
            sha,
            subject,
            files,
            areas,
        });
    }
    list
}

fn commit_timestamps(repo: &Path, shas: &[String]) -> HashMap<String, u64> {
    let uniq: Vec<String> = shas
        .iter()
        .filter(|s| s.len() == 40)
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut map = HashMap::new();
    for chunk in uniq.chunks(64) {
        let mut args = vec![
            "log".into(),
            "--no-walk".into(),
            "--format=%H%x09%ct".into(),
        ];
        args.extend(chunk.iter().cloned());
        let out = run_git_owned(repo, &args);
        if out.code != 0 {
            continue;
        }
        for line in out.stdout.lines() {
            if let Some((h, ts)) = line.split_once('\t') {
                if let Ok(sec) = ts.trim().parse::<u64>() {
                    map.insert(h.trim().to_ascii_lowercase(), sec);
                }
            }
        }
    }
    map
}

fn inspect_sibling(
    cand: &WorktreeCand,
    target_ref: &str,
    max_files: usize,
) -> (Option<ActiveSibling>, bool) {
    let st = run_git(
        &cand.path,
        &[
            "--no-optional-locks",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.quotePath=false",
            "status",
            "--porcelain=v1",
            "-z",
            "-unormal",
        ],
    );
    let mut dirty = Vec::new();
    if st.code == 0 {
        let mut it = st.stdout.split('\0');
        while let Some(e) = it.next() {
            if e.len() < 4 {
                continue;
            }
            let sb = e.as_bytes();
            let rel = norm_rel(&e[3..]);
            if !rel.is_empty() {
                dirty.push(rel);
            }
            if matches!(sb[0], b'R' | b'C') || matches!(sb[1], b'R' | b'C') {
                let _ = it.next();
            }
        }
    }
    let mut ahead_count = 0usize;
    let mut ahead_ok = !cand.check_ahead;
    let mut ahead = Vec::new();
    if cand.check_ahead {
        let range = format!("{target_ref}..HEAD");
        let cnt = run_git(&cand.path, &["rev-list", "--count", &range]);
        if cnt.code == 0 {
            if let Ok(n) = cnt.stdout.trim().parse::<usize>() {
                ahead_count = n;
                ahead_ok = true;
            }
        }
        if ahead_count > 0 {
            let diff_range = format!("{target_ref}...HEAD");
            let df = run_git(
                &cand.path,
                &[
                    "-c",
                    "core.quotePath=false",
                    "diff",
                    "--no-renames",
                    "--name-only",
                    &diff_range,
                ],
            );
            if df.code == 0 {
                ahead.extend(df.stdout.lines().map(norm_rel).filter(|s| !s.is_empty()));
            }
        }
    }
    if dirty.is_empty() && ahead_count == 0 {
        return (None, st.code == 0 && ahead_ok);
    }
    let mut all: Vec<String> = dirty
        .iter()
        .chain(ahead.iter())
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let areas = unique_areas(&all);
    all.truncate(max_files);
    (
        Some(ActiveSibling {
            path: cand.path_slash.clone(),
            branch: cand.branch.clone(),
            dirty_count: dirty.len(),
            ahead_count,
            files: all,
            areas,
        }),
        false,
    )
}

pub fn audit_collisions(
    cfg: &Config,
    exclude_path: Option<&Path>,
) -> Result<CollisionReport, String> {
    cfg.validate()?;
    let started = Instant::now();
    let common_dir = resolve_common_dir(&cfg.pool.repo_root)?;
    let target_ref = &cfg.pool.target_ref;
    let target_sha = resolve_ref(&common_dir, target_ref).unwrap_or_default();
    let target_head = target_sha.chars().take(9).collect::<String>();
    let now = unix_now_secs();
    let ttl = cfg.collision.clean_cache_ttl_secs;
    let cache_enabled = cfg.collision.enable_clean_cache && cfg.collision.max_age_hours > 0;
    let cpath = cache_file(cfg, &common_dir);
    let mut cache = if cache_enabled {
        load_cache(&cpath, now, ttl)
    } else {
        HashMap::new()
    };

    let exclude_norm = exclude_path.map(norm_cmp).unwrap_or_default();
    let mut cands = Vec::new();
    let mut skipped_uninitialized = 0usize;
    let mut raw_rows = Vec::new();
    if let Ok(rd) = fs::read_dir(common_dir.join("worktrees")) {
        for entry in rd.flatten() {
            let gd = entry.path();
            let Ok(raw_gd) = fs::read_to_string(gd.join("gitdir")) else {
                continue;
            };
            let Some(wt) = Path::new(raw_gd.trim()).parent().map(Path::to_path_buf) else {
                continue;
            };
            if !wt.is_dir() || matches_infra_pattern(&wt, &cfg.pool.infra_path_patterns) {
                continue;
            }
            let pn = norm_cmp(&wt);
            if !exclude_norm.is_empty() && pn == exclude_norm {
                continue;
            }
            let locked = read_locked_reason(&gd).unwrap_or_default();
            let state = slot_pool::state_from_lock_reason(&locked, &cfg.pool.lock_namespace);
            if matches!(
                state,
                SlotState::Initializing | SlotState::Evicting | SlotState::Infra
            ) {
                skipped_uninitialized += 1;
                continue;
            }
            let branch = fs::read_to_string(gd.join("HEAD"))
                .unwrap_or_default()
                .trim()
                .strip_prefix("ref: refs/heads/")
                .map_or_else(|| "detached".into(), ToOwned::to_owned);
            if cfg.pool.protected_branches.iter().any(|b| b == &branch) {
                continue;
            }
            let head_sha = resolve_head_sha(&gd, &common_dir)
                .map(|(s, _)| s)
                .unwrap_or_default();
            let (il, im) = file_fingerprint(&gd.join("index"));
            if !head_sha.is_empty() && il == 0 {
                skipped_uninitialized += 1;
                continue;
            }
            if !target_sha.is_empty()
                && head_sha == target_sha
                && state == SlotState::Idle
                && slot_pool::verify_slot_seal(&wt, &gd, &common_dir, cfg).is_some()
            {
                continue;
            }
            raw_rows.push((gd, wt, pn, branch, head_sha, il, im));
        }
    }

    let shas: Vec<String> = raw_rows.iter().map(|r| r.4.clone()).collect();
    let cts = commit_timestamps(&cfg.pool.repo_root, &shas);
    let max_age_secs = cfg.collision.max_age_hours.saturating_mul(3600);
    let cutoff = now.saturating_sub(max_age_secs);

    for (gd, wt, pn, branch, head, il, im) in raw_rows {
        let is_target = !target_sha.is_empty() && head == target_sha;
        let head_recent = cfg.collision.max_age_hours == 0
            || is_target
            || cts
                .get(&head)
                .is_some_and(|&t| now.saturating_sub(t) <= max_age_secs);
        let meta_recent = file_mtime_secs(&gd.join("index")).map_or(true, |m| m >= cutoff);
        if cfg.collision.max_age_hours > 0 && !head_recent && !meta_recent {
            continue;
        }
        let mut cache_fp = None;
        if cache_enabled && !head.is_empty() && il > 0 && !gd.join("index.lock").exists() {
            if let Some((rc, rh)) = root_fp(&wt) {
                if cache.get(&pn).is_some_and(|e| {
                    e.head_sha == head
                        && e.index_len == il
                        && e.index_mtime_ns == im
                        && e.root_count == rc
                        && e.root_hash == rh
                }) {
                    continue;
                }
                cache_fp = Some((pn.clone(), head.clone(), il, im, rc, rh));
            }
        }
        cands.push(WorktreeCand {
            path_slash: normalize_slash(&wt),
            path: wt,
            branch,
            check_ahead: !target_sha.is_empty() && !is_target,
            cache_fp,
        });
    }

    let workers = cands.len().clamp(1, cfg.collision.max_workers.max(1));
    let queue = Arc::new(Mutex::new(cands));
    let found = Arc::new(Mutex::new(Vec::<ActiveSibling>::new()));
    let updates = Arc::new(Mutex::new(Vec::<(String, Option<CleanEntry>)>::new()));
    let max_files = cfg.collision.max_files_per_sibling.max(1);
    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let (q, f, u) = (Arc::clone(&queue), Arc::clone(&found), Arc::clone(&updates));
        let tref = target_ref.clone();
        handles.push(thread::spawn(move || loop {
            let next = q.lock().ok().and_then(|mut g| g.pop());
            let Some(c) = next else { break };
            let (sib, clean) = inspect_sibling(&c, &tref, max_files);
            if cache_enabled {
                if let Some((pn, h, il, im, rc, rh)) = c.cache_fp {
                    let entry = clean.then_some(CleanEntry {
                        head_sha: h,
                        index_len: il,
                        index_mtime_ns: im,
                        root_count: rc,
                        root_hash: rh,
                        ts_unix: now,
                    });
                    if let Ok(mut g) = u.lock() {
                        g.push((pn, entry));
                    }
                }
            }
            if let Some(s) = sib {
                if let Ok(mut g) = f.lock() {
                    g.push(s);
                }
            }
        }));
    }
    for h in handles {
        let _ = h.join();
    }
    if cache_enabled {
        let mut dirty_cache = false;
        if let Ok(g) = updates.lock() {
            for (k, v) in g.iter() {
                match v {
                    Some(e) => {
                        cache.insert(k.clone(), e.clone());
                        dirty_cache = true;
                    }
                    None => dirty_cache |= cache.remove(k).is_some(),
                }
            }
        }
        if dirty_cache {
            save_cache(&cpath, &cache);
        }
    }

    let mut siblings = found.lock().map(|g| g.clone()).unwrap_or_default();
    siblings.sort_by(|a, b| a.path.cmp(&b.path));
    let mut file_owners: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut area_owners: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for s in &siblings {
        let id = format!("{} ({})", s.branch, s.path);
        for f in &s.files {
            file_owners.entry(f.clone()).or_default().push(id.clone());
        }
        for a in &s.areas {
            area_owners.entry(a.clone()).or_default().push(id.clone());
        }
    }
    let exact_collisions = file_owners
        .into_iter()
        .filter(|(_, v)| v.len() > 1)
        .map(|(file, siblings)| FileCollision { file, siblings })
        .collect();
    let area_overlaps = area_owners
        .into_iter()
        .filter(|(_, v)| v.len() > 1)
        .map(|(area, siblings)| AreaOverlap { area, siblings })
        .collect();
    let recent_commits = if target_sha.is_empty() {
        Vec::new()
    } else {
        collect_recent_commits(
            &cfg.pool.repo_root,
            target_ref,
            cfg.collision.recent_commit_count,
        )
    };
    Ok(CollisionReport {
        target_ref: target_ref.clone(),
        target_head,
        recent_commits,
        active_siblings: siblings,
        exact_collisions,
        area_overlaps,
        skipped_uninitialized,
        elapsed_ms: started.elapsed().as_millis(),
    })
}

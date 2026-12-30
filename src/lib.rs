//! Zero-dependency Git worktree warm-slot pool and PID-reuse-safe reaper.
//! All paths, branch prefixes, and policies are injected via TOML or CLI.

pub mod collision;
pub mod merge_train;
pub mod reaper;
pub mod slot_pool;

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

pub const ACTIVE_GIT_MARKERS: &[&str] = &[
    "index.lock",
    "HEAD.lock",
    "MERGE_HEAD",
    "REBASE_HEAD",
    "CHERRY_PICK_HEAD",
    "rebase-apply",
    "rebase-merge",
];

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
                "{{\"pool\":{{\"repo_root\":\"{}\",\"pool_root\":\"{}\",\"state_dir\":\"{}\",\"slot_prefix\":\"{}\",\"branch_prefix\":\"{}\",\"lock_namespace\":\"{}\",\"target_ref\":\"{}\",\"max_slots\":{},\"warm_target\":{},\"seal_max_age_secs\":{},\"lock_timeout_ms\":{},\"move_retry_delays_ms\":[{}],\"protected_branches\":{},\"infra_path_patterns\":{},\"preserve_local_paths\":{}}},",
                "\"reaper\":{{\"start_time_tolerance_ms\":{},\"dead_owner_grace_secs\":{},\"idle_ttl_secs\":{},\"require_merged_for_removal\":{},\"dry_run_default\":{}}},",
                "\"collision\":{{\"max_workers\":{},\"recent_commit_count\":{},\"max_age_hours\":{},\"clean_cache_ttl_secs\":{},\"max_files_per_sibling\":{},\"enable_clean_cache\":{}}},",
                "\"merge_train\":{{\"target_ref\":\"{}\",\"strategy\":\"{}\",\"shared_tail_paths\":{},\"verify_command\":{},\"allow_remote_push\":{},\"keep_integration_slot\":{}}}}}"
            ),
            j(&normalize_slash(&p.repo_root)), j(&normalize_slash(&p.pool_root)),
            j(&p.state_dir), j(&p.slot_prefix), j(&p.branch_prefix), j(&p.lock_namespace),
            j(&p.target_ref), p.max_slots, p.warm_target, p.seal_max_age_secs, p.lock_timeout_ms,
            d.join(","), a(&p.protected_branches), a(&p.infra_path_patterns), a(&p.preserve_local_paths),
            r.start_time_tolerance_ms, r.dead_owner_grace_secs, r.idle_ttl_secs,
            r.require_merged_for_removal, r.dry_run_default, c.max_workers, c.recent_commit_count,
            c.max_age_hours, c.clean_cache_ttl_secs, c.max_files_per_sibling, c.enable_clean_cache,
            j(&m.target_ref), j(&m.strategy), a(&m.shared_tail_paths), a(&m.verify_command),
            m.allow_remote_push, m.keep_integration_slot,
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

pub fn parse_kv_map(text: &str) -> HashMap<String, String> {
    text.lines()
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.trim().into(), v.trim().into()))
        .collect()
}

pub fn json_escape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

pub fn json_str_array(items: &[String]) -> String {
    format!(
        "[{}]",
        items
            .iter()
            .map(|s| format!("\"{}\"", json_escape(s)))
            .collect::<Vec<_>>()
            .join(",")
    )
}

pub fn normalize_slash(path: &Path) -> String {
    normalize_slash_str(&path.to_string_lossy())
}
pub fn normalize_slash_str(raw: &str) -> String {
    let r = raw.trim().replace('\\', "/");
    let s = r.strip_prefix("//?/").unwrap_or(&r);
    if s.len() == 3
        && s.as_bytes()[1] == b':'
        && s.as_bytes()[2] == b'/'
        && s.as_bytes()[0].is_ascii_alphabetic()
    {
        return s.into();
    }
    let t = s.trim_end_matches('/');
    if t.is_empty() && s.starts_with('/') {
        "/".into()
    } else {
        t.into()
    }
}
pub fn norm_cmp(path: &Path) -> String {
    norm_str_cmp(&path.to_string_lossy())
}
pub fn norm_str_cmp(raw: &str) -> String {
    let s = normalize_slash_str(raw);
    if cfg!(windows) {
        s.to_ascii_lowercase()
    } else {
        s
    }
}

pub fn is_same_volume(a: &Path, b: &Path) -> bool {
    let key = |p: &Path| -> Option<String> {
        let n = normalize_slash(p);
        if n.starts_with("//") {
            return None;
        }
        let bs = n.as_bytes();
        if cfg!(windows) {
            (bs.len() >= 2 && bs[0].is_ascii_alphabetic() && bs[1] == b':')
                .then(|| format!("{}:", (bs[0] as char).to_ascii_lowercase()))
        } else {
            n.starts_with('/').then(|| "/".into())
        }
    };
    matches!((key(a), key(b)), (Some(x), Some(y)) if x == y)
}

pub fn is_absent(path: &Path) -> bool {
    matches!(fs::symlink_metadata(path), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

pub fn is_plain_path(path: &Path, expect_dir: bool) -> bool {
    let Ok(m) = fs::symlink_metadata(path) else {
        return false;
    };
    #[cfg(windows)]
    if std::os::windows::fs::MetadataExt::file_attributes(&m) & 0x400 != 0 {
        return false;
    }
    !m.file_type().is_symlink() && if expect_dir { m.is_dir() } else { m.is_file() }
}

pub fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("no parent for {}", path.display()))?;
    fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("atomic");
    let tmp = parent.join(format!(
        "{name}.{}.{}.tmp",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let res = (|| -> Result<(), String> {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)
            .map_err(|e| e.to_string())?;
        f.write_all(bytes)
            .and_then(|_| f.flush())
            .map_err(|e| e.to_string())?;
        drop(f);
        if cfg!(windows) && path.exists() {
            let _ = fs::remove_file(path);
        }
        fs::rename(&tmp, path).map_err(|e| e.to_string())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

pub fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
pub fn unix_now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}
pub fn fnv1a_64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ *b as u64).wrapping_mul(0x0100_0000_01b3)
    })
}
pub fn file_fingerprint(path: &Path) -> (u64, u128) {
    let Ok(m) = fs::metadata(path) else {
        return (0, 0);
    };
    (
        m.len(),
        m.modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos()),
    )
}
pub fn is_valid_sha(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}
pub fn is_valid_branch_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('/')
        && !name.ends_with('/')
        && !name.ends_with(".lock")
        && !name.contains("..")
        && !name.contains("//")
        && !name.contains("@{")
        && !name.chars().any(|c| {
            c.is_control()
                || c.is_whitespace()
                || matches!(c, '~' | '^' | ':' | '?' | '*' | '[' | '\\')
        })
}
pub fn matches_infra_pattern(path: &Path, patterns: &[String]) -> bool {
    let norm = norm_cmp(path);
    patterns.iter().any(|p| {
        let pat = norm_str_cmp(p);
        !pat.is_empty() && norm.contains(&pat)
    })
}

#[derive(Debug, Clone)]
pub struct GitOutput {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

pub fn run_git(cwd: &Path, args: &[&str]) -> GitOutput {
    match Command::new("git").current_dir(cwd).args(args).output() {
        Ok(o) => GitOutput {
            code: o.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&o.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&o.stderr).into_owned(),
        },
        Err(e) => GitOutput {
            code: -1,
            stdout: String::new(),
            stderr: e.to_string(),
        },
    }
}
pub fn run_git_owned(cwd: &Path, args: &[String]) -> GitOutput {
    run_git(cwd, &args.iter().map(String::as_str).collect::<Vec<_>>())
}

#[derive(Debug, Clone)]
pub struct WorktreeAdmin {
    pub wt_gitdir: PathBuf,
    pub common_dir: PathBuf,
}

fn canon(p: &Path) -> PathBuf {
    fs::canonicalize(p)
        .map(|x| {
            x.to_string_lossy()
                .strip_prefix(r"\\?\")
                .map_or_else(|| x.clone(), PathBuf::from)
        })
        .unwrap_or_else(|_| p.to_path_buf())
}
pub fn resolve_worktree_admin(wt: &Path) -> Result<WorktreeAdmin, String> {
    let dot_git = wt.join(".git");
    if !is_plain_path(&dot_git, false) {
        return Err("not_linked_worktree".into());
    }
    let raw = fs::read_to_string(&dot_git).map_err(|_| "read_dot_git_failed")?;
    let gd = PathBuf::from(
        raw.lines()
            .next()
            .unwrap_or("")
            .trim()
            .strip_prefix("gitdir:")
            .map(str::trim)
            .ok_or("invalid_dot_git")?,
    );
    let wt_gitdir = canon(&if gd.is_absolute() { gd } else { wt.join(gd) });
    let cm = PathBuf::from(
        fs::read_to_string(wt_gitdir.join("commondir"))
            .map_err(|_| "missing_commondir")?
            .trim(),
    );
    let common_dir = canon(&if cm.is_absolute() {
        cm
    } else {
        wt_gitdir.join(cm)
    });
    if norm_cmp(wt_gitdir.parent().ok_or("invalid_gitdir_parent")?)
        != norm_cmp(&common_dir.join("worktrees"))
    {
        return Err("gitdir_outside_common_worktrees".into());
    }
    Ok(WorktreeAdmin {
        wt_gitdir,
        common_dir,
    })
}
pub fn resolve_common_dir(repo: &Path) -> Result<PathBuf, String> {
    let dg = repo.join(".git");
    if is_plain_path(&dg, true) {
        return Ok(canon(&dg));
    }
    Ok(resolve_worktree_admin(repo)?.common_dir)
}
pub fn normalize_target_ref(raw: &str) -> String {
    let t = raw.trim();
    if t.starts_with("refs/") {
        t.into()
    } else if t.starts_with("origin/") {
        format!("refs/remotes/{t}")
    } else {
        format!("refs/heads/{t}")
    }
}
pub fn short_branch_name(target_ref: &str) -> String {
    target_ref
        .strip_prefix("refs/heads/")
        .unwrap_or(target_ref)
        .into()
}
pub fn parse_packed_refs(content: &str, refname: &str) -> Option<String> {
    content.lines().find_map(|line| {
        let mut p = line.split_whitespace();
        let (sha, name) = (p.next()?, p.next()?);
        (!sha.starts_with('#') && !sha.starts_with('^') && name == refname && is_valid_sha(sha))
            .then(|| sha.to_ascii_lowercase())
    })
}
pub fn resolve_ref(common: &Path, refname: &str) -> Option<String> {
    let loose = refname
        .split('/')
        .filter(|s| !s.is_empty())
        .fold(common.to_path_buf(), |p, s| p.join(s));
    if let Ok(raw) = fs::read_to_string(loose) {
        let v = raw.trim();
        if is_valid_sha(v) {
            return Some(v.to_ascii_lowercase());
        }
        if let Some(n) = v
            .strip_prefix("ref:")
            .map(str::trim)
            .filter(|n| *n != refname)
        {
            return resolve_ref(common, n);
        }
    }
    parse_packed_refs(
        &fs::read_to_string(common.join("packed-refs")).ok()?,
        refname,
    )
}
pub fn resolve_head_sha(gd: &Path, common: &Path) -> Option<(String, bool)> {
    let raw = fs::read_to_string(gd.join("HEAD")).ok()?;
    let t = raw.trim();
    if is_valid_sha(t) {
        return Some((t.to_ascii_lowercase(), true));
    }
    t.strip_prefix("ref:")
        .and_then(|r| resolve_ref(common, r.trim()))
        .map(|s| (s, false))
}
pub fn read_locked_reason(gd: &Path) -> Option<String> {
    fs::read_to_string(gd.join("locked"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}
pub fn is_ancestor(repo: &Path, anc: &str, desc: &str) -> Result<bool, String> {
    match run_git(repo, &["merge-base", "--is-ancestor", anc, desc]).code {
        0 => Ok(true),
        1 => Ok(false),
        _ => Err("merge-base failed".into()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirtyReport {
    pub dirty: bool,
    pub hidden_index_flag: bool,
    pub active_git_marker: Option<String>,
    pub changed_files: Vec<String>,
}

pub fn inspect_worktree_dirty(wt: &Path, gd: &Path) -> Result<DirtyReport, String> {
    if let Some(m) = ACTIVE_GIT_MARKERS.iter().find(|m| !is_absent(&gd.join(m))) {
        return Ok(DirtyReport {
            dirty: true,
            hidden_index_flag: false,
            active_git_marker: Some((*m).into()),
            changed_files: Vec::new(),
        });
    }
    let idx = run_git(wt, &["ls-files", "-v", "-z"]);
    if idx.code != 0 {
        return Err(format!("ls-files failed: {}", idx.stderr.trim()));
    }
    let hidden = idx
        .stdout
        .split('\0')
        .filter(|e| !e.is_empty())
        .any(|e| e.as_bytes()[0].is_ascii_lowercase() || e.as_bytes()[0] == b'S');
    let st = run_git(
        wt,
        &[
            "--no-optional-locks",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.quotePath=false",
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    );
    if st.code != 0 {
        return Err(format!("status failed: {}", st.stderr.trim()));
    }
    let (mut files, mut it) = (Vec::new(), st.stdout.split('\0'));
    while let Some(e) = it.next() {
        if e.len() < 4 {
            continue;
        }
        let sb = e.as_bytes();
        files.push(normalize_slash_str(&e[3..]));
        if matches!(sb[0], b'R' | b'C') || matches!(sb[1], b'R' | b'C') {
            if let Some(orig) = it.next().filter(|s| !s.is_empty()) {
                files.push(normalize_slash_str(orig));
            }
        }
    }
    Ok(DirtyReport {
        dirty: hidden || !files.is_empty(),
        hidden_index_flag: hidden,
        active_git_marker: None,
        changed_files: files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_toml_config_without_hardcoded_defaults() {
        let doc = "# sample\n[pool]\nrepo_root = '/tmp/r'\npool_root = '/tmp/p'\nbranch_prefix = \"agent/\"\nslot_prefix = \"warm-\"\ntarget_ref = \"develop\"\nmax_slots = 8\nwarm_target = 3\nmove_retry_delays_ms = [50, 100]\n[reaper]\nstart_time_tolerance_ms = 1500\ndry_run_default = false\n[collision]\nenable_clean_cache = false\n[merge_train]\nstrategy = \"ff-only\"\nverify_command = [\"cargo\", \"check\"]\n";
        let cfg = Config::from_toml_str(doc).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.pool.branch_prefix, "agent/");
        assert_eq!(cfg.pool.target_ref, "refs/heads/develop");
        assert_eq!(cfg.pool.max_slots, 8);
        assert_eq!(cfg.pool.move_retry_delays_ms, vec![50, 100]);
        assert!(!cfg.reaper.dry_run_default);
        assert!(!cfg.collision.enable_clean_cache);
        assert_eq!(cfg.merge_train.strategy, "ff-only");
        assert_eq!(cfg.merge_train.verify_command.len(), 2);
    }

    #[test]
    fn validates_branch_and_sha_rules() {
        assert!(is_valid_branch_name("wt/feature-1"));
        assert!(!is_valid_branch_name("wt/../bad"));
        assert!(!is_valid_branch_name("wt/bad.lock"));
        assert!(is_valid_sha("0123456789abcdef0123456789abcdef01234567"));
        assert!(!is_valid_sha("short"));
    }
}

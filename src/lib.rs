//! Zero-dependency Git worktree warm-slot pool and PID-reuse-safe reaper.
//! All paths, branch prefixes, and policies are injected via TOML or CLI.

pub mod cold_park;
pub mod cold_park_contract;
pub mod collision;
pub mod config;
pub mod merge_train;
pub mod reaper;
pub mod slot_pool;
pub mod sparse_profile;

pub use config::{CollisionConfig, Config, MergeTrainConfig, PoolConfig, ReaperConfig};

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

/// Lists ignored entries (`!! `) using `--untracked-files=all --ignored=matching`
/// so callers can protect non-disposable ignored data without parent-dir false positives.
pub fn inspect_worktree_ignored_files(wt: &Path) -> Result<Vec<String>, String> {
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
            "--ignored=matching",
            "--ignore-submodules=none",
        ],
    );
    if st.code != 0 {
        return Err(format!("ignored status failed: {}", st.stderr.trim()));
    }
    Ok(st
        .stdout
        .split('\0')
        .filter_map(|e| e.strip_prefix("!! "))
        .filter(|p| !p.is_empty())
        .map(normalize_slash_str)
        .collect())
}

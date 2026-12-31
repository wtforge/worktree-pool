//! Global capacity cap, lease heartbeat, pending/ignored protection, and dead-PID unlock gating.

use super::{state_from_lock_reason, PoolLock, SlotState};
use crate::cold_park_contract::{
    ParkedSlotRecord, ParkedSlotState, PoolCapacitySnapshot, CAPACITY_REACHED_ERROR,
};
use crate::config::{is_disposable_ignored_path, is_lock_reason_reclaimable};
use crate::reaper::{
    last_activity_utc_ms, path_created_ms, LeaseRecord, ProcessProbe, ProcessStatus, ReapCandidate,
};
use crate::{
    inspect_worktree_dirty, inspect_worktree_ignored_files, is_ancestor, is_plain_path,
    matches_infra_pattern, norm_cmp, norm_str_cmp, read_locked_reason, resolve_head_sha,
    resolve_worktree_admin, unix_now_ms, Config,
};
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};

const MAX_PENDING_FILE_BYTES: u64 = 1024 * 1024;
const UNLOCKED_ADMIN_FILES: &[&str] = &["commondir", "gitdir", "HEAD", "index", "ORIG_HEAD"];

fn parked_records_dir(cfg: &Config, common_dir: &Path) -> PathBuf {
    common_dir
        .join(&cfg.pool.state_dir)
        .join(&cfg.pool.parked_records_subdir)
}

fn slot_state_for_entry(cfg: &Config, slot_path: &Path, wt_gitdir: &Path) -> SlotState {
    if matches_infra_pattern(slot_path, &cfg.pool.infra_path_patterns) {
        return SlotState::Infra;
    }
    if let Some(lease) = LeaseRecord::read_from(wt_gitdir, &cfg.pool.lock_namespace) {
        return lease.state;
    }
    let locked = read_locked_reason(wt_gitdir).unwrap_or_default();
    state_from_lock_reason(&locked, &cfg.pool.lock_namespace)
}

/// Scans all ordinary linked worktrees registered under `common_dir/worktrees`
/// (excluding `infra` worktrees) and cold-parked records, comparing against
/// `cfg.pool.global_max_linked_worktrees`.
pub fn check_global_capacity(cfg: &Config, common_dir: &Path) -> PoolCapacitySnapshot {
    let (mut warm_idle, mut active, mut warm_parked, mut cold_parked, mut infra) =
        (0usize, 0usize, 0usize, 0usize, 0usize);
    if let Some(rd) = fs::read_dir(common_dir.join("worktrees")).ok() {
        for gd in rd.flatten().map(|e| e.path()) {
            let Some(slot) = fs::read_to_string(gd.join("gitdir"))
                .ok()
                .and_then(|r| Path::new(r.trim()).parent().map(Path::to_path_buf))
                .filter(|p| p.exists())
            else {
                continue;
            };
            match slot_state_for_entry(cfg, &slot, &gd) {
                SlotState::Infra => infra += 1,
                SlotState::Idle => warm_idle += 1,
                SlotState::Parked => warm_parked += 1,
                _ => active += 1,
            }
        }
    }
    let parked_dir = parked_records_dir(cfg, common_dir);
    if is_plain_path(&parked_dir, true) {
        cold_parked = fs::read_dir(&parked_dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.extension().and_then(|e| e.to_str()) == Some("v1") && is_plain_path(p, false)
            })
            .filter_map(|p| ParkedSlotRecord::parse_kv(&fs::read_to_string(p).ok()?, &[]))
            .filter(|r| r.state == ParkedSlotState::ColdParked)
            .count();
    }
    let linked_worktrees = warm_idle + active + warm_parked;
    let hard_limit = cfg.pool.global_max_linked_worktrees;
    let exceeded = linked_worktrees >= hard_limit;
    PoolCapacitySnapshot {
        linked_worktrees,
        hard_limit,
        warm_idle,
        active,
        warm_parked,
        cold_parked,
        infra,
        exceeded,
        error_code: exceeded.then(|| CAPACITY_REACHED_ERROR.to_string()),
    }
}

pub fn enforce_global_capacity(
    cfg: &Config,
    common_dir: &Path,
) -> Result<PoolCapacitySnapshot, String> {
    let snap = check_global_capacity(cfg, common_dir);
    if snap.exceeded {
        Err(CAPACITY_REACHED_ERROR.into())
    } else {
        Ok(snap)
    }
}

/// Renews an active slot lease after verifying explicit `(pid, start_time_utc_ms)` ownership.
pub fn heartbeat_slot(
    cfg: &Config,
    slot: &Path,
    pid: u32,
    start_ms: u64,
    lease_ttl_secs: Option<u64>,
) -> Result<LeaseRecord, String> {
    cfg.validate()?;
    if pid == 0 || start_ms == 0 {
        return Err("invalid_owner_identity".into());
    }
    let admin = resolve_worktree_admin(slot)?;
    let _lock: PoolLock = super::acquire_pool_lock(cfg, &admin.common_dir)?;
    let mut lease = LeaseRecord::read_from(&admin.wt_gitdir, &cfg.pool.lock_namespace)
        .ok_or_else(|| "missing_lease_record".to_string())?;
    let same_pid = lease.pid == pid;
    let within_tol =
        lease.start_time_utc_ms.abs_diff(start_ms) <= cfg.reaper.start_time_tolerance_ms;
    if !same_pid || !within_tol {
        return Err("lease_owner_mismatch".into());
    }
    lease.created_at_utc_ms = unix_now_ms();
    if let Some(ttl) = lease_ttl_secs {
        lease.lease_ttl_secs = ttl;
    }
    lease.write_to(&admin.wt_gitdir, &cfg.pool.lock_namespace)?;
    Ok(lease)
}

fn try_open_exclusive_probe(path: &Path) -> Result<(), &'static str> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        return match OpenOptions::new().read(true).share_mode(0).open(path) {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err("pending_scope_busy"),
        };
    }
    #[cfg(not(windows))]
    {
        let _ = OpenOptions::new().read(true).open(path);
        Ok(())
    }
}

fn validate_json_object(raw: &str) -> bool {
    let t = raw.trim();
    if !t.starts_with('{') || !t.ends_with('}') {
        return false;
    }
    let (mut depth, mut in_str, mut esc) = (0i32, false, false);
    for ch in t.chars() {
        if in_str {
            (esc, in_str) = if esc {
                (false, true)
            } else if ch == '\\' {
                (true, true)
            } else {
                (false, ch != '"')
            };
        } else {
            match ch {
                '"' => in_str = true,
                '{' | '[' => depth += 1,
                '}' | ']' => {
                    depth -= 1;
                    if depth < 0 {
                        return false;
                    }
                }
                _ => {}
            }
        }
    }
    !in_str && depth == 0
}

fn extract_json_strings(raw: &str, key: &str) -> Vec<String> {
    let needle = format!("\"{key}\"");
    let (mut out, mut rest) = (Vec::new(), raw);
    while let Some(idx) = rest.find(&needle) {
        let Some(after_q) = rest[idx + needle.len()..]
            .trim_start()
            .strip_prefix(':')
            .and_then(|s| s.trim_start().strip_prefix('"'))
        else {
            rest = &rest[idx + needle.len()..];
            continue;
        };
        let (mut val, mut esc, mut end) = (String::new(), false, None);
        for (i, ch) in after_q.char_indices() {
            if esc {
                val.push(match ch {
                    '\\' => '\\',
                    '"' => '"',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    o => o,
                });
                esc = false;
            } else if ch == '\\' {
                esc = true;
            } else if ch == '"' {
                end = Some(i);
                break;
            } else {
                val.push(ch);
            }
        }
        if let Some(pos) = end {
            if !val.is_empty() {
                out.push(val);
            }
            rest = &after_q[pos + 1..];
        } else {
            break;
        }
    }
    out
}

fn is_plain_no_reparse(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    if std::os::windows::fs::MetadataExt::file_attributes(meta) & 0x400 != 0 {
        return false;
    }
    !meta.file_type().is_symlink()
}

fn read_checked_pending_file(path: &Path) -> Result<String, String> {
    let meta = fs::symlink_metadata(path).map_err(|_| "unsafe_pending_scope".to_string())?;
    if !is_plain_no_reparse(&meta) || !meta.is_file() || meta.len() > MAX_PENDING_FILE_BYTES {
        return Err("unsafe_pending_scope".into());
    }
    fs::read_to_string(path).map_err(|_| "unsafe_pending_scope".into())
}

fn scan_pending_dir(
    cfg: &Config,
    dir: &Path,
    is_parked_dir: bool,
    out: &mut HashSet<String>,
) -> Result<(), String> {
    if !dir.exists() {
        return Ok(());
    }
    if !is_plain_path(dir, true) {
        return Err("unsafe_pending_scope".into());
    }
    for entry in fs::read_dir(dir).map_err(|_| "unsafe_pending_scope".to_string())? {
        let entry = entry.map_err(|_| "unsafe_pending_scope".to_string())?;
        let (path, name) = (
            entry.path(),
            entry.file_name().to_string_lossy().into_owned(),
        );
        if path.is_dir() {
            if !is_plain_path(&path, true) {
                return Err("unsafe_pending_scope".into());
            }
            continue;
        }
        if name.ends_with(".lock") {
            let _ = read_checked_pending_file(&path)?;
            try_open_exclusive_probe(&path).map_err(str::to_string)?;
        } else if is_parked_dir && name.ends_with(".v1") {
            let rec = ParkedSlotRecord::parse_kv(&read_checked_pending_file(&path)?, &[])
                .ok_or("invalid_parked_record")?;
            if !rec.is_terminal_evicted() {
                for p in [rec.wt_gitdir, rec.slot_path, rec.original_worktree] {
                    if !p.trim().is_empty() {
                        out.insert(norm_str_cmp(&p));
                    }
                }
            }
        } else if name.ends_with(".json") {
            let raw = read_checked_pending_file(&path)?;
            let is_return = name.starts_with("return-");
            if !validate_json_object(&raw) || (is_return && !raw.contains("\"entries\"")) {
                return Err("malformed_pending_json".into());
            }
            if !is_return
                && extract_json_strings(&raw, "state")
                    .iter()
                    .any(|s| cfg.reaper.terminal_intent_states.iter().any(|t| t == s))
            {
                continue;
            }
            let keys: &[&str] = if is_return {
                &["task"]
            } else {
                &["gitDir", "worktree", "task"]
            };
            for key in keys {
                for val in extract_json_strings(&raw, key) {
                    out.insert(norm_str_cmp(&val));
                }
            }
        }
    }
    Ok(())
}

/// Collects normalized paths/gitdirs protected by active parked records, return queues,
/// and non-terminal intent records. Fails closed on malformed JSON, reparse points, or busy locks.
pub fn collect_pending_worktrees(
    cfg: &Config,
    common_dir: &Path,
) -> Result<HashSet<String>, String> {
    let mut pending = HashSet::new();
    scan_pending_dir(
        cfg,
        &parked_records_dir(cfg, common_dir),
        true,
        &mut pending,
    )?;
    for rel in &cfg.pool.pending_scope_dirs {
        let trimmed = rel.trim().replace('\\', "/");
        if trimmed.is_empty() || trimmed.contains("..") {
            return Err("unsafe_pending_scope".into());
        }
        let is_parked = trimmed
            .trim_end_matches('/')
            .ends_with(&cfg.pool.parked_records_subdir);
        scan_pending_dir(cfg, &common_dir.join(&trimmed), is_parked, &mut pending)?;
    }
    Ok(pending)
}

pub fn is_admin_dir_plain_and_allowed(
    wt_gitdir: &Path,
    lock_namespace: &str,
    allow_completed: bool,
    completed_files: &[String],
) -> bool {
    if !is_plain_path(wt_gitdir, true) {
        return false;
    }
    let Ok(rd) = fs::read_dir(wt_gitdir) else {
        return false;
    };
    let (lease_name, seal_name) = (
        format!("{lock_namespace}.lease"),
        format!("{lock_namespace}.seal"),
    );
    for entry in rd {
        let Ok(entry) = entry else {
            return false;
        };
        let (path, name) = (
            entry.path(),
            entry.file_name().to_string_lossy().into_owned(),
        );
        let Ok(meta) = fs::symlink_metadata(&path) else {
            return false;
        };
        if !is_plain_no_reparse(&meta) {
            return false;
        }
        if meta.is_dir() {
            if !matches!(name.as_str(), "refs" | "logs") {
                return false;
            }
            let Ok(sub) = fs::read_dir(&path) else {
                return false;
            };
            for nested in sub {
                let Ok(nested) = nested else {
                    return false;
                };
                if name != "logs"
                    || nested.file_name() != "HEAD"
                    || !is_plain_path(&nested.path(), false)
                {
                    return false;
                }
            }
        } else if !UNLOCKED_ADMIN_FILES.iter().any(|f| *f == name)
            && !(allow_completed
                && (name == lease_name
                    || name == seal_name
                    || completed_files.iter().any(|f| f == &name)))
        {
            return false;
        }
    }
    true
}

pub fn find_protected_marker(slot_path: &Path, cfg: &Config) -> Option<String> {
    let mut dirs = vec![slot_path.to_path_buf()];
    for root in &cfg.pool.disposable_ignored_roots {
        if let Some(first) = root
            .trim()
            .replace('\\', "/")
            .split('/')
            .find(|s| !s.is_empty())
        {
            let sub = slot_path.join(first);
            if sub.is_dir() {
                dirs.push(sub);
            }
        }
    }
    for dir in dirs {
        if let Some(m) = cfg
            .pool
            .protected_markers
            .iter()
            .map(|m| m.trim())
            .find(|m| !m.is_empty() && dir.join(m).exists())
        {
            return Some(format!("protected_marker:{m}"));
        }
    }
    None
}

pub fn check_ignored_safety(
    slot_path: &Path,
    cfg: &Config,
    allow_disposable: bool,
) -> Result<(), String> {
    if cfg
        .pool
        .preserve_local_paths
        .iter()
        .map(|k| k.trim().trim_end_matches(['/', '\\']))
        .any(|r| !r.is_empty() && slot_path.join(r).exists())
    {
        return Err("preserved_local_path_present".into());
    }
    if !cfg.reaper.preserve_non_disposable_ignored {
        return Ok(());
    }
    let ignored = inspect_worktree_ignored_files(slot_path)?;
    if ignored.is_empty() {
        return Ok(());
    }
    if !allow_disposable {
        return Err("extra_or_ignored_preserved".into());
    }
    if ignored.iter().any(|rel| {
        !is_disposable_ignored_path(
            rel,
            &cfg.pool.disposable_ignored_roots,
            &cfg.pool.preserve_local_paths,
            &cfg.pool.protected_markers,
        )
    }) {
        return Err("non_disposable_ignored_preserved".into());
    }
    Ok(())
}

fn trailing_pid_hex(text: &str) -> Option<&str> {
    let (p, h) = text.rsplit_once('-')?;
    let d = p.rsplit_once('-').map_or(p, |(_, x)| x);
    (!h.is_empty()
        && h.bytes().all(|b| b.is_ascii_hexdigit())
        && !d.is_empty()
        && d.bytes().all(|b| b.is_ascii_digit()))
    .then_some(d)
}

pub fn extract_owner_pids(slot_path: &Path, branch: &str) -> Vec<u32> {
    let mut pids = Vec::new();
    for src in [slot_path.file_name().and_then(|n| n.to_str()), Some(branch)] {
        if let Some(p) = src
            .and_then(trailing_pid_hex)
            .and_then(|d| d.parse::<u32>().ok())
            .filter(|&p| p > 0 && !pids.contains(&p))
        {
            pids.push(p);
        }
    }
    pids
}

pub fn evaluate_dead_pid_lock_reclaim(
    cfg: &Config,
    slot_path: &Path,
    branch: &str,
    lock_reason: &str,
    probe: &dyn ProcessProbe,
    now_ms: u64,
) -> Result<&'static str, &'static str> {
    if !cfg.reaper.unlock_dead_pid_merged {
        return Err("locked");
    }
    if !is_lock_reason_reclaimable(lock_reason, &cfg.pool.lock_namespace, &cfg.reaper) {
        return Err("locked");
    }
    let owner_pids = extract_owner_pids(slot_path, branch);
    if owner_pids.is_empty() {
        return Err("locked_no_owner_pid");
    }
    let created_ms = path_created_ms(slot_path).ok_or("locked_creation_time_unknown")?;
    if now_ms.saturating_sub(created_ms) < cfg.reaper.locked_dead_pid_ttl_secs.saturating_mul(1_000)
    {
        return Err("ttl_not_met");
    }
    let cutoff = created_ms.saturating_add(cfg.reaper.dead_pid_start_time_slack_ms);
    for pid in owner_pids {
        match probe.probe(pid) {
            ProcessStatus::Missing => continue,
            ProcessStatus::Unknown => return Err("locked_owner_unknown"),
            ProcessStatus::Alive { start_time_utc_ms } if start_time_utc_ms <= cutoff => {
                return Err("locked_active_pid");
            }
            ProcessStatus::Alive { .. } => continue,
        }
    }
    Ok("dead_pid_reclaimed")
}

pub fn build_reap_candidate(
    cfg: &Config,
    common_dir: &Path,
    wt_gitdir: &Path,
    target_sha: &str,
    pending: &HashSet<String>,
    probe: &dyn ProcessProbe,
    now_ms: u64,
) -> Option<ReapCandidate> {
    let gd_raw = fs::read_to_string(wt_gitdir.join("gitdir")).ok()?;
    let slot_path = Path::new(gd_raw.trim()).parent()?.to_path_buf();
    let is_reparse = !is_plain_path(&slot_path, true);
    let branch = fs::read_to_string(wt_gitdir.join("HEAD"))
        .unwrap_or_default()
        .trim()
        .strip_prefix("ref: refs/heads/")
        .map_or_else(|| "detached".into(), ToOwned::to_owned);
    let head_sha = resolve_head_sha(wt_gitdir, common_dir)
        .map(|(s, _)| s)
        .unwrap_or_default();
    let locked_reason = read_locked_reason(wt_gitdir).unwrap_or_default();
    let lease = LeaseRecord::read_from(wt_gitdir, &cfg.pool.lock_namespace);
    let state = slot_state_for_entry(cfg, &slot_path, wt_gitdir);
    let reserved_reason = (pending.contains(&norm_cmp(&slot_path))
        || pending.contains(&norm_cmp(wt_gitdir)))
    .then(|| "reserved_pending".to_string());
    let protected_marker = if is_reparse {
        None
    } else {
        find_protected_marker(&slot_path, cfg)
    };
    let dead_pid_fallback_ok = if lease.is_none() && !locked_reason.is_empty() && !is_reparse {
        evaluate_dead_pid_lock_reclaim(cfg, &slot_path, &branch, &locked_reason, probe, now_ms)
            .ok()
            .map(str::to_string)
    } else {
        None
    };
    let allow_completed = lease.is_some() || dead_pid_fallback_ok.is_some();
    let admin_allowed = is_admin_dir_plain_and_allowed(
        wt_gitdir,
        &cfg.pool.lock_namespace,
        allow_completed,
        &cfg.reaper.completed_admin_files,
    );
    let (dirty, active_git_marker, ignored_block) = if is_reparse {
        (false, None, None)
    } else {
        let (d, m) = match inspect_worktree_dirty(&slot_path, wt_gitdir) {
            Ok(r) => (r.dirty, r.active_git_marker),
            Err(_) => (true, Some("status_probe_failed".into())),
        };
        let ign = check_ignored_safety(&slot_path, cfg, dead_pid_fallback_ok.is_some()).err();
        (d, m, ign)
    };
    let merged = !target_sha.is_empty()
        && !head_sha.is_empty()
        && is_ancestor(&cfg.pool.repo_root, &head_sha, target_sha).unwrap_or(false);
    let last_activity_utc_ms = last_activity_utc_ms(wt_gitdir, now_ms);
    Some(ReapCandidate {
        slot_path,
        wt_gitdir: wt_gitdir.to_path_buf(),
        branch,
        head_sha,
        state,
        is_symlink_or_reparse: is_reparse,
        dirty,
        active_git_marker,
        merged_into_target: merged,
        lease,
        locked_reason,
        reserved_reason,
        protected_marker,
        ignored_block,
        admin_allowed,
        last_activity_utc_ms,
        dead_pid_fallback_ok,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reaper::{evaluate_candidate, reap_pool};
    use crate::{atomic_write_bytes, resolve_common_dir, run_git, unix_now_nanos};
    use std::collections::HashMap;

    struct MapProbe(HashMap<u32, ProcessStatus>);
    impl ProcessProbe for MapProbe {
        fn probe(&self, pid: u32) -> ProcessStatus {
            self.0.get(&pid).cloned().unwrap_or(ProcessStatus::Missing)
        }
        fn current_process_identity(&self) -> (u32, u64) {
            (777, 1_000_000)
        }
    }

    fn mk_repo(tag: &str) -> (PathBuf, Config, PathBuf) {
        let base = std::env::temp_dir().join(format!(
            "wtp-bc-{tag}-{}-{}",
            std::process::id(),
            unix_now_nanos()
        ));
        let (repo, pool) = (base.join("repo"), base.join("pool"));
        fs::create_dir_all(&repo).unwrap();
        for args in [
            &["init", "-b", "main"][..],
            &["config", "user.email", "t@example.invalid"],
            &["config", "user.name", "T"],
        ] {
            assert_eq!(run_git(&repo, args).code, 0);
        }
        fs::write(repo.join(".gitignore"), ".cache/\n.secret.local\n").unwrap();
        fs::write(repo.join("seed.txt"), "ok\n").unwrap();
        for args in [&["add", "."][..], &["commit", "-m", "init"]] {
            assert_eq!(run_git(&repo, args).code, 0);
        }
        let common = resolve_common_dir(&repo).unwrap();
        let mut cfg = Config::default_with_roots(repo, pool);
        cfg.pool.warm_target = 0;
        cfg.pool.disposable_ignored_roots = vec![".cache/".into()];
        cfg.pool.preserve_local_paths = vec![".secret.local".into()];
        cfg.pool.pending_scope_dirs = vec!["pending-intents".into()];
        (base, cfg, common)
    }

    fn add_wt(repo: &Path, path: &Path, branch: &str) {
        let p = path.to_string_lossy();
        let rc = run_git(repo, &["worktree", "add", "-b", branch, &p, "main"]).code;
        assert_eq!(rc, 0);
    }

    #[test]
    fn enforces_global_capacity_across_ordinary_worktrees_excluding_infra() {
        let (base, mut cfg, common) = mk_repo("cap");
        cfg.pool.global_max_linked_worktrees = 1;
        cfg.pool.infra_path_patterns = vec!["/infra-slot/".into()];
        add_wt(&cfg.pool.repo_root, &base.join("ext-1"), "wt/e1");
        add_wt(&cfg.pool.repo_root, &base.join("infra-slot/keep"), "wt/i1");
        let s = check_global_capacity(&cfg, &common);
        assert_eq!((s.linked_worktrees, s.infra, s.exceeded), (1, 1, true));
        assert_eq!(
            enforce_global_capacity(&cfg, &common).unwrap_err(),
            CAPACITY_REACHED_ERROR
        );
        let err = super::super::acquire_slot(&cfg, "overflow", None, 100, 100_000).unwrap_err();
        assert_eq!(err, CAPACITY_REACHED_ERROR);
        let _ = fs::remove_dir_all(base);
    }

    #[test]
    fn protects_pending_malformed_parked_and_non_disposable_ignored() {
        let (base, cfg, common) = mk_repo("pending");
        let wt = base.join("4242-abcd0001");
        add_wt(&cfg.pool.repo_root, &wt, "wt/p1");
        let adm = resolve_worktree_admin(&wt).unwrap().wt_gitdir;
        let a_s = adm.to_string_lossy().replace('\\', "/");
        let pdir = common.join("pending-intents");
        fs::create_dir_all(&pdir).unwrap();
        atomic_write_bytes(&pdir.join("return-bad.json"), b"{").unwrap();
        assert!(collect_pending_worktrees(&cfg, &common).is_err());
        let _ = fs::remove_file(pdir.join("return-bad.json"));
        let j = |s| format!("{{\"state\":\"{s}\",\"gitDir\":\"{a_s}\"}}");
        atomic_write_bytes(&pdir.join("d.json"), j("merged").as_bytes()).unwrap();
        assert!(collect_pending_worktrees(&cfg, &common).unwrap().is_empty());
        atomic_write_bytes(&pdir.join("a.json"), j("queued").as_bytes()).unwrap();
        assert!(collect_pending_worktrees(&cfg, &common)
            .unwrap()
            .contains(&norm_cmp(&adm)));
        let _ = fs::remove_file(pdir.join("a.json"));
        let pf = parked_records_dir(&cfg, &common).join("s.v1");
        let pk = |s| {
            format!("schema=worktree_pool.parked_slot.v1\nsession_id=s\nstate={s}\ndirty_hint=false\nwt_gitdir={a_s}\n")
        };
        atomic_write_bytes(&pf, pk("cold_parked").as_bytes()).unwrap();
        assert!(collect_pending_worktrees(&cfg, &common)
            .unwrap()
            .contains(&norm_cmp(&adm)));
        atomic_write_bytes(&pf, pk("evicted_clean").as_bytes()).unwrap();
        assert!(collect_pending_worktrees(&cfg, &common).unwrap().is_empty());
        fs::write(wt.join(".secret.local"), "tok").unwrap();
        assert!(check_ignored_safety(&wt, &cfg, true).is_err());
        let _ = fs::remove_file(wt.join(".secret.local"));
        fs::create_dir_all(wt.join(".cache")).unwrap();
        fs::write(wt.join(".cache/a.tmp"), "ok").unwrap();
        assert!(check_ignored_safety(&wt, &cfg, true).is_ok());
        assert!(check_ignored_safety(&wt, &cfg, false).is_err());
        let _ = fs::remove_dir_all(base);
    }

    #[test]
    fn bidirectional_dead_pid_gate_and_cold_park_idle() {
        let (base, mut cfg, common) = mk_repo("dead");
        cfg.reaper.unlock_dead_pid_merged = true;
        cfg.reaper.locked_dead_pid_ttl_secs = 0;
        cfg.reaper
            .reclaimable_lock_prefixes
            .push("stale-agent;".into());
        let wt = base.join("9191-deadbeef");
        add_wt(&cfg.pool.repo_root, &wt, "wt/d1");
        let adm = resolve_worktree_admin(&wt).unwrap().wt_gitdir;
        let lock = adm.join("locked");
        atomic_write_bytes(&lock, b"stale-agent; done\n").unwrap();
        let (dead, unk, now) = (
            MapProbe(HashMap::new()),
            MapProbe(HashMap::from([(9191, ProcessStatus::Unknown)])),
            unix_now_ms(),
        );
        let eval = |p: &dyn ProcessProbe| {
            evaluate_dead_pid_lock_reclaim(&cfg, &wt, "wt/d1", "stale-agent; done", p, now)
        };
        assert!(eval(&unk).is_err() && eval(&dead).is_ok());
        for (apply, exp_applied, exp_exists) in [(false, false, true), (true, true, false)] {
            let r = reap_pool(&cfg, &dead, Some(apply)).unwrap();
            let e = r.entries.iter().find(|x| x.branch == "wt/d1").unwrap();
            assert_eq!(
                (e.decision.as_str(), e.applied, lock.exists()),
                ("unlock_stale_lock", exp_applied, exp_exists)
            );
        }
        cfg.reaper.idle_ttl_secs = 60;
        let lease = LeaseRecord {
            pid: 55,
            start_time_utc_ms: 100_000,
            slot_id: "s".into(),
            state: SlotState::Active,
            branch: "wt/d1".into(),
            created_at_utc_ms: 100_000,
            lease_ttl_secs: 900,
        };
        lease.write_to(&adm, &cfg.pool.lock_namespace).unwrap();
        let alive = MapProbe(HashMap::from([(
            55,
            ProcessStatus::Alive {
                start_time_utc_ms: 100_500,
            },
        )]));
        let mut c = build_reap_candidate(&cfg, &common, &adm, "", &HashSet::new(), &alive, 200_000)
            .unwrap();
        c.last_activity_utc_ms = Some(100_000);
        assert_eq!(
            evaluate_candidate(&cfg, &c, &alive, 200_000).0.kind(),
            "cold_park_idle"
        );
        assert_eq!(
            evaluate_candidate(&cfg, &c, &alive, 120_000).0.kind(),
            "keep_protected"
        );
        let _ = fs::remove_dir_all(base);
    }

    #[test]
    fn heartbeat_slot_renews_and_rejects_mismatched_owner() {
        let (base, cfg, _) = mk_repo("hb");
        let acq = super::super::acquire_slot(&cfg, "hb-1", None, 400, 100_000).unwrap();
        let slot = Path::new(&acq.slot_path);
        let check = |pid, ms, ttl| heartbeat_slot(&cfg, slot, pid, ms, ttl);
        assert_eq!(
            check(401, 100_000, None).unwrap_err(),
            "lease_owner_mismatch"
        );
        assert_eq!(
            check(400, 999_999, None).unwrap_err(),
            "lease_owner_mismatch"
        );
        assert_eq!(
            check(400, 100_500, Some(1800)).unwrap().lease_ttl_secs,
            1800
        );
        let _ = fs::remove_dir_all(base);
    }
}

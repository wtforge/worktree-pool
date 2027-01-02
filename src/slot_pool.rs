//! Warm Git worktree slot pool with atomic sealing and retry-guarded moves.

use crate::reaper::LeaseRecord;
use crate::{
    atomic_write_bytes, file_fingerprint, fnv1a_64, inspect_worktree_dirty, is_ancestor,
    is_plain_path, is_same_volume, is_valid_branch_name, is_valid_sha, json_escape, norm_cmp,
    normalize_slash, parse_kv_map, read_locked_reason, resolve_common_dir, resolve_head_sha,
    resolve_ref, resolve_worktree_admin, run_git, short_branch_name, unix_now_ms, unix_now_nanos,
    unix_now_secs, Config,
};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[path = "bounded_cap.rs"]
pub mod bounded_cap;
pub use bounded_cap::{check_global_capacity, enforce_global_capacity, heartbeat_slot};

pub const SEAL_SCHEMA: &str = "worktree_pool.seal.v1";
static SLOT_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotState {
    Idle,
    Initializing,
    Active,
    Parked,
    Infra,
    Evicting,
}

impl SlotState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Initializing => "initializing",
            Self::Active => "active",
            Self::Parked => "parked",
            Self::Infra => "infra",
            Self::Evicting => "evicting",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "idle" => Some(Self::Idle),
            "initializing" => Some(Self::Initializing),
            "active" => Some(Self::Active),
            "parked" => Some(Self::Parked),
            "infra" => Some(Self::Infra),
            "evicting" => Some(Self::Evicting),
            _ => None,
        }
    }
}

pub fn lock_reason(ns: &str, state: SlotState) -> String {
    format!("{ns}:{}", state.as_str())
}

pub fn state_from_lock_reason(reason: &str, ns: &str) -> SlotState {
    reason
        .strip_prefix(&format!("{ns}:"))
        .and_then(|r| r.split(':').next())
        .and_then(SlotState::parse)
        .unwrap_or(SlotState::Active)
}

pub struct PoolLock {
    _file: Option<File>,
    cleanup_path: Option<PathBuf>,
}

impl Drop for PoolLock {
    fn drop(&mut self) {
        if let Some(p) = self.cleanup_path.take() {
            let _ = fs::remove_file(p);
        }
    }
}

pub fn acquire_pool_lock(cfg: &Config, common_dir: &Path) -> Result<PoolLock, String> {
    let dir = common_dir.join(&cfg.pool.state_dir);
    fs::create_dir_all(&dir).map_err(|e| format!("mkdir state dir: {e}"))?;
    let path = dir.join("pool.lock");
    let deadline = Instant::now() + Duration::from_millis(cfg.pool.lock_timeout_ms.max(100));
    let mut delay = Duration::from_millis(25);
    loop {
        match try_open_lock(&path) {
            Ok(lock) => return Ok(lock),
            Err(true) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err("pool_lock_timeout".into());
                }
                thread::sleep(delay.min(left));
                delay = (delay * 2).min(Duration::from_millis(200));
            }
            Err(false) => return Err("pool_lock_io".into()),
        }
    }
}

#[cfg(windows)]
fn try_open_lock(path: &Path) -> Result<PoolLock, bool> {
    use std::os::windows::fs::OpenOptionsExt;
    match OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .share_mode(0)
        .open(path)
    {
        Ok(f) => Ok(PoolLock {
            _file: Some(f),
            cleanup_path: None,
        }),
        Err(e) => Err(matches!(e.raw_os_error(), Some(32 | 33))),
    }
}

#[cfg(not(windows))]
fn try_open_lock(path: &Path) -> Result<PoolLock, bool> {
    match OpenOptions::new().create_new(true).write(true).open(path) {
        Ok(f) => Ok(PoolLock {
            _file: Some(f),
            cleanup_path: Some(path.to_path_buf()),
        }),
        Err(e) => Err(e.kind() == std::io::ErrorKind::AlreadyExists),
    }
}

pub fn seal_path(wt_gitdir: &Path, ns: &str) -> PathBuf {
    wt_gitdir.join(format!("{ns}.seal"))
}

pub fn compute_root_entries_fingerprint(slot_path: &Path) -> Result<(usize, u64), String> {
    let mut names: Vec<String> = fs::read_dir(slot_path)
        .map_err(|e| format!("read_dir slot: {e}"))?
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
    Ok((names.len(), fnv1a_64(&buf)))
}

pub fn write_slot_seal(
    slot: &Path,
    gd: &Path,
    common: &Path,
    ns: &str,
    head: &str,
) -> Result<PathBuf, String> {
    let (il, im) = file_fingerprint(&gd.join("index"));
    if il == 0 {
        return Err("missing_index".into());
    }
    let (rc, rh) = compute_root_entries_fingerprint(slot)?;
    let (el, em) = file_fingerprint(&common.join("info").join("exclude"));
    let (gl, gm) = file_fingerprint(&slot.join(".gitignore"));
    let body = format!(
        "schema={SEAL_SCHEMA}\nhead_sha={head}\nindex_len={il}\nindex_mtime_ns={im}\nroot_entry_count={rc}\nroot_entries_hash={rh:016x}\nexclude_len={el}\nexclude_mtime_ns={em}\ngitignore_len={gl}\ngitignore_mtime_ns={gm}\nsealed_at_unix={}\n",
        unix_now_secs()
    );
    let p = seal_path(gd, ns);
    atomic_write_bytes(&p, body.as_bytes())?;
    Ok(p)
}

pub fn verify_slot_seal(slot: &Path, gd: &Path, common: &Path, cfg: &Config) -> Option<String> {
    if !is_plain_path(slot, true) || gd.join("index.lock").exists() {
        return None;
    }
    let m = parse_kv_map(&fs::read_to_string(seal_path(gd, &cfg.pool.lock_namespace)).ok()?);
    let head_sha = m.get("head_sha")?;
    if m.get("schema").map(String::as_str) != Some(SEAL_SCHEMA) || !is_valid_sha(head_sha) {
        return None;
    }
    let (actual_head, detached) = resolve_head_sha(gd, common)?;
    if !detached || actual_head != head_sha.to_ascii_lowercase() {
        return None;
    }
    let sealed_at: u64 = m.get("sealed_at_unix")?.parse().ok()?;
    if unix_now_secs().saturating_sub(sealed_at) > cfg.pool.seal_max_age_secs {
        return None;
    }
    let p = |k: &str| m.get(k).and_then(|v| v.parse::<u64>().ok());
    let pn = |k: &str| m.get(k).and_then(|v| v.parse::<u128>().ok());
    if file_fingerprint(&gd.join("index")) != (p("index_len")?, pn("index_mtime_ns")?) {
        return None;
    }
    let rh = u64::from_str_radix(m.get("root_entries_hash")?, 16).ok()?;
    if compute_root_entries_fingerprint(slot).ok()? != (p("root_entry_count")? as usize, rh) {
        return None;
    }
    if file_fingerprint(&common.join("info").join("exclude"))
        != (p("exclude_len")?, pn("exclude_mtime_ns")?)
    {
        return None;
    }
    if file_fingerprint(&slot.join(".gitignore"))
        != (p("gitignore_len")?, pn("gitignore_mtime_ns")?)
    {
        return None;
    }
    Some(actual_head)
}

pub fn move_worktree_with_retry(
    repo: &Path,
    src: &Path,
    dst: &Path,
    delays_ms: &[u64],
) -> Result<(), String> {
    if !is_same_volume(src, dst) {
        return Err("cross_volume_move_rejected".into());
    }
    let (src_s, dst_s) = (
        src.to_string_lossy().into_owned(),
        dst.to_string_lossy().into_owned(),
    );
    let mut last_err = String::new();
    for attempt in 0..=delays_ms.len() {
        let out = run_git(repo, &["worktree", "move", &src_s, &dst_s]);
        if out.code == 0 {
            return Ok(());
        }
        last_err = out.stderr.trim().to_string();
        if !src.exists() || dst.exists() {
            return Err(format!("half_moved_state_aborted: {last_err}"));
        }
        if let Some(&ms) = delays_ms.get(attempt) {
            thread::sleep(Duration::from_millis(ms));
        }
    }
    Err(format!("worktree_move_failed: {last_err}"))
}

fn generate_slot_path(pool_root: &Path, prefix: &str) -> PathBuf {
    for i in 0u64..16 {
        let mix = unix_now_nanos()
            ^ ((std::process::id() as u128) << 16)
            ^ (i as u128 * 0x9e37_79b9)
            ^ (SLOT_SEQ.fetch_add(1, Ordering::Relaxed) as u128);
        let cand = pool_root.join(format!("{prefix}{:08x}", mix as u32));
        if !cand.exists() {
            return cand;
        }
    }
    pool_root.join(format!("{prefix}{:08x}", std::process::id()))
}

#[derive(Debug, Clone)]
pub struct SlotInfo {
    pub slot_path: PathBuf,
    pub wt_gitdir: PathBuf,
    pub head_sha: String,
    pub detached: bool,
    pub branch: String,
    pub state: SlotState,
    pub seal_valid: bool,
    pub owner_pid: Option<u32>,
    pub owner_start_ms: Option<u64>,
}

fn canon_soft(path: &Path) -> PathBuf {
    fs::canonicalize(path)
        .map(|p| {
            p.to_string_lossy()
                .strip_prefix(r"\\?\")
                .map_or_else(|| p.clone(), PathBuf::from)
        })
        .unwrap_or_else(|_| path.to_path_buf())
}

pub fn scan_pool_slots(cfg: &Config, common_dir: &Path) -> Vec<SlotInfo> {
    let Ok(rd) = fs::read_dir(common_dir.join("worktrees")) else {
        return Vec::new();
    };
    let pool_prefix = format!("{}/", norm_cmp(&canon_soft(&cfg.pool.pool_root)));
    let mut out = Vec::new();
    for entry in rd.flatten() {
        let gd = entry.path();
        let Ok(gd_raw) = fs::read_to_string(gd.join("gitdir")) else {
            continue;
        };
        let Some(slot_path) = Path::new(gd_raw.trim()).parent().map(Path::to_path_buf) else {
            continue;
        };
        if !norm_cmp(&canon_soft(&slot_path)).starts_with(&pool_prefix) || !slot_path.exists() {
            continue;
        }
        let branch = fs::read_to_string(gd.join("HEAD"))
            .unwrap_or_default()
            .trim()
            .strip_prefix("ref: refs/heads/")
            .map_or_else(|| "detached".into(), ToOwned::to_owned);
        let (head_sha, detached) = resolve_head_sha(&gd, common_dir).unwrap_or_default();
        let locked = read_locked_reason(&gd).unwrap_or_default();
        let lease = LeaseRecord::read_from(&gd, &cfg.pool.lock_namespace);
        let state = lease.as_ref().map_or_else(
            || state_from_lock_reason(&locked, &cfg.pool.lock_namespace),
            |l| l.state,
        );
        let seal_valid = verify_slot_seal(&slot_path, &gd, common_dir, cfg).is_some();
        out.push(SlotInfo {
            slot_path,
            wt_gitdir: gd,
            head_sha,
            detached,
            branch,
            state,
            seal_valid,
            owner_pid: lease.as_ref().map(|l| l.pid),
            owner_start_ms: lease.as_ref().map(|l| l.start_time_utc_ms),
        });
    }
    out.sort_by(|a, b| a.slot_path.cmp(&b.slot_path));
    out
}

#[derive(Debug, Clone)]
pub struct WarmReport {
    pub created: usize,
    pub idle_total: usize,
    pub target_sha: String,
    pub slots: Vec<String>,
}

impl WarmReport {
    pub fn to_json(&self) -> String {
        format!(
            "{{\"ok\":true,\"created\":{},\"idle_total\":{},\"target_sha\":\"{}\",\"slots\":{}}}",
            self.created,
            self.idle_total,
            json_escape(&self.target_sha),
            crate::json_str_array(&self.slots)
        )
    }
}

pub fn warm_pool(cfg: &Config) -> Result<WarmReport, String> {
    cfg.validate()?;
    fs::create_dir_all(&cfg.pool.pool_root).map_err(|e| e.to_string())?;
    let common = resolve_common_dir(&cfg.pool.repo_root)?;
    let _lock = acquire_pool_lock(cfg, &common)?;
    let target_sha = resolve_ref(&common, &cfg.pool.target_ref).ok_or("target ref not found")?;
    let existing = scan_pool_slots(cfg, &common);
    let mut idle: Vec<String> = existing
        .iter()
        .filter(|s| s.state == SlotState::Idle && s.seal_valid)
        .map(|s| normalize_slash(&s.slot_path))
        .collect();
    let (mut total, mut created) = (existing.len(), 0usize);
    while idle.len() < cfg.pool.warm_target && total < cfg.pool.max_slots {
        if bounded_cap::check_global_capacity(cfg, &common).exceeded {
            break;
        }
        let slot = generate_slot_path(&cfg.pool.pool_root, &cfg.pool.slot_prefix);
        let out = run_git(
            &cfg.pool.repo_root,
            &[
                "worktree",
                "add",
                "--detach",
                &slot.to_string_lossy(),
                &target_sha,
            ],
        );
        if out.code != 0 {
            return Err(format!("worktree add failed: {}", out.stderr.trim()));
        }
        let admin = resolve_worktree_admin(&slot)?;
        write_slot_seal(
            &slot,
            &admin.wt_gitdir,
            &common,
            &cfg.pool.lock_namespace,
            &target_sha,
        )?;
        atomic_write_bytes(
            &admin.wt_gitdir.join("locked"),
            format!(
                "{}\n",
                lock_reason(&cfg.pool.lock_namespace, SlotState::Idle)
            )
            .as_bytes(),
        )?;
        idle.push(normalize_slash(&slot));
        total += 1;
        created += 1;
    }
    Ok(WarmReport {
        created,
        idle_total: idle.len(),
        target_sha,
        slots: idle,
    })
}

#[derive(Debug, Clone)]
pub struct AcquireReport {
    pub slot_path: String,
    pub branch: String,
    pub head_sha: String,
    pub reused_warm_slot: bool,
    pub owner_pid: u32,
    pub owner_start_ms: u64,
}

impl AcquireReport {
    pub fn to_json(&self) -> String {
        format!(
            "{{\"ok\":true,\"slot_path\":\"{}\",\"branch\":\"{}\",\"head_sha\":\"{}\",\"reused_warm_slot\":{},\"owner_pid\":{},\"owner_start_time_utc_ms\":{}}}",
            json_escape(&self.slot_path), json_escape(&self.branch), json_escape(&self.head_sha), self.reused_warm_slot, self.owner_pid, self.owner_start_ms
        )
    }
}

pub fn acquire_slot(
    cfg: &Config,
    branch_suffix: &str,
    dest: Option<&Path>,
    pid: u32,
    start_ms: u64,
) -> Result<AcquireReport, String> {
    cfg.validate()?;
    if pid == 0 || start_ms == 0 {
        return Err("invalid_owner_identity".into());
    }
    let branch = if branch_suffix.starts_with(&cfg.pool.branch_prefix) {
        branch_suffix.into()
    } else {
        format!("{}{branch_suffix}", cfg.pool.branch_prefix)
    };
    if !is_valid_branch_name(&branch) {
        return Err(format!("invalid branch name: {branch}"));
    }
    let common = resolve_common_dir(&cfg.pool.repo_root)?;
    let _lock = acquire_pool_lock(cfg, &common)?;
    let target_sha = resolve_ref(&common, &cfg.pool.target_ref).ok_or("target ref not found")?;
    let existing = scan_pool_slots(cfg, &common);
    let (slot, reused) = if let Some(idle) = existing
        .iter()
        .find(|s| s.state == SlotState::Idle && s.seal_valid)
    {
        let final_p = if let Some(dst) = dest.filter(|d| norm_cmp(d) != norm_cmp(&idle.slot_path)) {
            move_worktree_with_retry(
                &cfg.pool.repo_root,
                &idle.slot_path,
                dst,
                &cfg.pool.move_retry_delays_ms,
            )?;
            dst.to_path_buf()
        } else {
            idle.slot_path.clone()
        };
        let co = run_git(&final_p, &["checkout", "-B", &branch, &target_sha]);
        if co.code != 0 {
            return Err(format!("branch create failed: {}", co.stderr.trim()));
        }
        (final_p, true)
    } else {
        bounded_cap::enforce_global_capacity(cfg, &common)?;
        if existing.len() >= cfg.pool.max_slots {
            return Err("pool_capacity_reached".into());
        }
        fs::create_dir_all(&cfg.pool.pool_root).map_err(|e| e.to_string())?;
        let final_p = dest.map_or_else(
            || generate_slot_path(&cfg.pool.pool_root, &cfg.pool.slot_prefix),
            Path::to_path_buf,
        );
        let out = run_git(
            &cfg.pool.repo_root,
            &[
                "worktree",
                "add",
                "-B",
                &branch,
                &final_p.to_string_lossy(),
                &target_sha,
            ],
        );
        if out.code != 0 {
            return Err(format!("worktree add failed: {}", out.stderr.trim()));
        }
        (final_p, false)
    };
    let admin = resolve_worktree_admin(&slot)?;
    let _ = fs::remove_file(seal_path(&admin.wt_gitdir, &cfg.pool.lock_namespace));
    atomic_write_bytes(
        &admin.wt_gitdir.join("locked"),
        format!(
            "{}\n",
            lock_reason(&cfg.pool.lock_namespace, SlotState::Active)
        )
        .as_bytes(),
    )?;
    let slot_id = slot
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("slot")
        .to_string();
    LeaseRecord {
        pid,
        start_time_utc_ms: start_ms,
        slot_id,
        state: SlotState::Active,
        branch: branch.clone(),
        created_at_utc_ms: unix_now_ms(),
        lease_ttl_secs: 900,
    }
    .write_to(&admin.wt_gitdir, &cfg.pool.lock_namespace)?;
    Ok(AcquireReport {
        slot_path: normalize_slash(&slot),
        branch,
        head_sha: target_sha,
        reused_warm_slot: reused,
        owner_pid: pid,
        owner_start_ms: start_ms,
    })
}

#[derive(Debug, Clone)]
pub struct ReleaseReport {
    pub slot_path: String,
    pub recycled_to_idle: bool,
    pub head_sha: String,
}

impl ReleaseReport {
    pub fn to_json(&self) -> String {
        format!(
            "{{\"ok\":true,\"slot_path\":\"{}\",\"recycled_to_idle\":{},\"head_sha\":\"{}\"}}",
            json_escape(&self.slot_path),
            self.recycled_to_idle,
            json_escape(&self.head_sha)
        )
    }
}

pub fn release_slot(cfg: &Config, slot: &Path, recycle: bool) -> Result<ReleaseReport, String> {
    cfg.validate()?;
    if !is_plain_path(slot, true) {
        return Err("slot_not_plain_directory".into());
    }
    let admin = resolve_worktree_admin(slot)?;
    let _lock = acquire_pool_lock(cfg, &admin.common_dir)?;
    release_slot_unlocked(cfg, slot, recycle)
}

pub(crate) fn release_slot_unlocked(
    cfg: &Config,
    slot: &Path,
    recycle: bool,
) -> Result<ReleaseReport, String> {
    if !is_plain_path(slot, true) {
        return Err("slot_not_plain_directory".into());
    }
    let admin = resolve_worktree_admin(slot)?;
    let common = admin.common_dir.clone();
    if inspect_worktree_dirty(slot, &admin.wt_gitdir)?.dirty {
        return Err("slot_is_dirty_refusing_release".into());
    }
    let target_sha = resolve_ref(&common, &cfg.pool.target_ref).ok_or("target ref not found")?;
    let (head_sha, _) = resolve_head_sha(&admin.wt_gitdir, &common).ok_or("cannot_resolve_head")?;
    if cfg.reaper.require_merged_for_removal
        && !is_ancestor(&cfg.pool.repo_root, &head_sha, &target_sha)?
    {
        return Err("slot_branch_unmerged_refusing_release".into());
    }
    let final_p = if recycle {
        let co = run_git(slot, &["checkout", "--detach", &target_sha]);
        if co.code != 0 {
            return Err(format!("detach failed: {}", co.stderr.trim()));
        }
        let dst = if norm_cmp(&canon_soft(slot))
            .starts_with(&format!("{}/", norm_cmp(&canon_soft(&cfg.pool.pool_root))))
        {
            slot.to_path_buf()
        } else {
            fs::create_dir_all(&cfg.pool.pool_root).map_err(|e| e.to_string())?;
            let p = generate_slot_path(&cfg.pool.pool_root, &cfg.pool.slot_prefix);
            move_worktree_with_retry(
                &cfg.pool.repo_root,
                slot,
                &p,
                &cfg.pool.move_retry_delays_ms,
            )?;
            p
        };
        let ta = resolve_worktree_admin(&dst)?;
        let _ = fs::remove_file(LeaseRecord::lease_path(
            &ta.wt_gitdir,
            &cfg.pool.lock_namespace,
        ));
        write_slot_seal(
            &dst,
            &ta.wt_gitdir,
            &common,
            &cfg.pool.lock_namespace,
            &target_sha,
        )?;
        atomic_write_bytes(
            &ta.wt_gitdir.join("locked"),
            format!(
                "{}\n",
                lock_reason(&cfg.pool.lock_namespace, SlotState::Idle)
            )
            .as_bytes(),
        )?;
        dst
    } else {
        let _ = fs::remove_file(admin.wt_gitdir.join("locked"));
        let _ = fs::remove_file(LeaseRecord::lease_path(
            &admin.wt_gitdir,
            &cfg.pool.lock_namespace,
        ));
        let _ = fs::remove_file(seal_path(&admin.wt_gitdir, &cfg.pool.lock_namespace));
        let rm = run_git(
            &cfg.pool.repo_root,
            &["worktree", "remove", &slot.to_string_lossy()],
        );
        if rm.code != 0 {
            return Err(format!("worktree remove failed: {}", rm.stderr.trim()));
        }
        slot.to_path_buf()
    };
    Ok(ReleaseReport {
        slot_path: normalize_slash(&final_p),
        recycled_to_idle: recycle,
        head_sha: target_sha,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_reap_decision(
    cfg: &Config,
    common_dir: &Path,
    wt_gitdir: &Path,
    slot_path: &Path,
    target_sha: &str,
    probe: &dyn crate::reaper::ProcessProbe,
    decision: &mut crate::reaper::ReapDecision,
    owner_status: &mut Option<String>,
) -> bool {
    use crate::reaper::{evaluate_candidate, ReapDecision};
    let mut lock_guard = None;
    if cfg.reaper.revalidate_under_pool_lock {
        let Ok(g) = acquire_pool_lock(cfg, common_dir) else {
            *decision = ReapDecision::KeepProtected("pool_lock_timeout".into());
            *owner_status = Some("skipped".into());
            return false;
        };
        let Ok(fp) = bounded_cap::collect_pending_worktrees(cfg, common_dir) else {
            *decision = ReapDecision::KeepProtected("pending_scope_recheck_failed".into());
            return false;
        };
        let ts = unix_now_ms();
        let Some(fc) = bounded_cap::build_reap_candidate(
            cfg, common_dir, wt_gitdir, target_sha, &fp, probe, ts,
        ) else {
            return false;
        };
        (*decision, *owner_status) = evaluate_candidate(cfg, &fc, probe, ts);
        if !matches!(
            decision,
            ReapDecision::UnlockStaleLock(_) | ReapDecision::RecycleToIdle(_)
        ) {
            return false;
        }
        lock_guard = Some(g);
    }
    let applied = match decision {
        ReapDecision::UnlockStaleLock(_) => {
            let lock_file = wt_gitdir.join("locked");
            let saved = fs::read(&lock_file).ok();
            let _ = fs::remove_file(&lock_file);
            let lp = LeaseRecord::lease_path(wt_gitdir, &cfg.pool.lock_namespace);
            if lp.exists() && fs::remove_file(&lp).is_err() {
                if let Some(orig) = saved {
                    let _ = atomic_write_bytes(&lock_file, &orig);
                }
                false
            } else {
                true
            }
        }
        ReapDecision::RecycleToIdle(_) if lock_guard.is_some() => {
            release_slot_unlocked(cfg, slot_path, true).is_ok()
        }
        ReapDecision::RecycleToIdle(_) => release_slot(cfg, slot_path, true).is_ok(),
        _ => false,
    };
    drop(lock_guard);
    applied
}

pub fn pool_status_json(cfg: &Config) -> Result<String, String> {
    cfg.validate()?;
    let slots = scan_pool_slots(cfg, &resolve_common_dir(&cfg.pool.repo_root)?);
    let items = slots.iter().map(|s| {
        format!(
            "{{\"slot_path\":\"{}\",\"branch\":\"{}\",\"head_sha\":\"{}\",\"detached\":{},\"state\":\"{}\",\"seal_valid\":{},\"owner_pid\":{},\"owner_start_time_utc_ms\":{}}}",
            json_escape(&normalize_slash(&s.slot_path)), json_escape(&s.branch), json_escape(&s.head_sha),
            s.detached, s.state.as_str(), s.seal_valid,
            s.owner_pid.map_or("null".into(), |v| v.to_string()),
            s.owner_start_ms.map_or("null".into(), |v| v.to_string()),
        )
    }).collect::<Vec<_>>().join(",");
    Ok(format!(
        "{{\"ok\":true,\"target_branch\":\"{}\",\"slot_count\":{},\"slots\":[{items}]}}",
        json_escape(&short_branch_name(&cfg.pool.target_ref)),
        slots.len()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup(tag: &str) -> (PathBuf, Config) {
        let base = std::env::temp_dir().join(format!(
            "wtp-{tag}-{}-{}",
            std::process::id(),
            unix_now_nanos()
        ));
        let (repo, pool) = (base.join("repo"), base.join("pool"));
        fs::create_dir_all(&repo).unwrap();
        assert_eq!(run_git(&repo, &["init", "-b", "main"]).code, 0);
        assert_eq!(
            run_git(&repo, &["config", "user.email", "t@example.invalid"]).code,
            0
        );
        assert_eq!(run_git(&repo, &["config", "user.name", "T"]).code, 0);
        fs::write(repo.join("seed.txt"), "ok\n").unwrap();
        assert_eq!(run_git(&repo, &["add", "seed.txt"]).code, 0);
        assert_eq!(run_git(&repo, &["commit", "-m", "init"]).code, 0);
        let mut cfg = Config::default_with_roots(repo, pool);
        cfg.pool.warm_target = 1;
        cfg.pool.max_slots = 4;
        (base, cfg)
    }

    #[test]
    fn warms_acquires_and_recycles_slot_end_to_end() {
        let (base, cfg) = setup("warm");
        let warm = warm_pool(&cfg).unwrap();
        assert_eq!((warm.created, warm.idle_total), (1, 1));
        let acq = acquire_slot(&cfg, "demo-1", None, std::process::id(), unix_now_ms()).unwrap();
        assert!(acq.reused_warm_slot && acq.branch == "wt/demo-1");
        assert!(
            release_slot(&cfg, Path::new(&acq.slot_path), true)
                .unwrap()
                .recycled_to_idle
        );
        let st = pool_status_json(&cfg).unwrap();
        assert!(st.contains("\"state\":\"idle\"") && st.contains("\"seal_valid\":true"));
        let _ = fs::remove_dir_all(base);
    }

    #[test]
    fn rejects_release_of_dirty_slot() {
        let (base, cfg) = setup("dirty");
        warm_pool(&cfg).unwrap();
        let acq = acquire_slot(&cfg, "dirty-1", None, std::process::id(), unix_now_ms()).unwrap();
        fs::write(Path::new(&acq.slot_path).join("scratch.txt"), "x\n").unwrap();
        assert_eq!(
            release_slot(&cfg, Path::new(&acq.slot_path), true).unwrap_err(),
            "slot_is_dirty_refusing_release"
        );
        let _ = fs::remove_dir_all(base);
    }
}

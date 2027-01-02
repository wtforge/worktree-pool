//! Atomic double-tree cold parking, cross-slot restore, legacy migration, and idle eviction.

use crate::cold_park_contract::{
    build_parked_ref, ColdParkOutcome, ColdRestoreOutcome, LegacyParkedMigrationEntry,
    LegacyParkedMigrationReport, ParkedSlotRecord, ParkedSlotState, DEFAULT_PARKED_RECORD_SCHEMA,
};
use crate::reaper::{reap_pool, LeaseRecord, ProcessProbe};
use crate::slot_pool::{
    acquire_pool_lock, bounded_cap, lock_reason, move_worktree_with_retry, scan_pool_slots,
    seal_path, state_from_lock_reason, write_slot_seal, SlotState,
};
use crate::{
    atomic_write_bytes, fnv1a_64, inspect_worktree_dirty, is_plain_path, is_valid_branch_name,
    is_valid_sha, json_escape, norm_cmp, norm_str_cmp, normalize_slash, read_locked_reason,
    resolve_common_dir, resolve_head_sha, resolve_ref, resolve_worktree_admin, run_git,
    unix_now_ms, unix_now_nanos, unix_now_secs, Config, GitOutput,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

static COLD_SLOT_SEQ: AtomicU64 = AtomicU64::new(1);

pub fn parked_records_dir(cfg: &Config, common_dir: &Path) -> PathBuf {
    common_dir
        .join(&cfg.pool.state_dir)
        .join(&cfg.pool.parked_records_subdir)
}

pub fn session_key_hash16(session_id: &str) -> String {
    format!("{:016x}", fnv1a_64(session_id.as_bytes()))
}

pub fn parked_record_path(cfg: &Config, common_dir: &Path, session_id: &str) -> PathBuf {
    parked_records_dir(cfg, common_dir).join(format!("{}.v1", session_key_hash16(session_id)))
}

fn next_slot_path(pool_root: &Path, prefix: &str) -> PathBuf {
    for i in 0u64..16 {
        let mix = unix_now_nanos()
            ^ ((std::process::id() as u128) << 16)
            ^ (i as u128 * 0x9e37_79b9)
            ^ (COLD_SLOT_SEQ.fetch_add(1, Ordering::Relaxed) as u128);
        let cand = pool_root.join(format!("{prefix}{:08x}", mix as u32));
        if !cand.exists() {
            return cand;
        }
    }
    pool_root.join(format!("{prefix}{:08x}", std::process::id()))
}

fn is_under_pool(cfg: &Config, path: &Path) -> bool {
    let norm = |p: &Path| {
        let c = fs::canonicalize(p)
            .map(|x| {
                let s = x.to_string_lossy();
                s.strip_prefix(r"\\?\")
                    .map_or_else(|| x.clone(), PathBuf::from)
            })
            .unwrap_or_else(|_| p.to_path_buf());
        norm_cmp(&c)
    };
    norm(path).starts_with(&format!("{}/", norm(&cfg.pool.pool_root)))
}

fn git_ok(cwd: &Path, args: &[&str], tag: &str) -> Result<String, String> {
    let out = run_git(cwd, args);
    if out.code != 0 {
        return Err(format!("{tag}: {}", out.stderr.trim()));
    }
    Ok(out.stdout.trim().to_string())
}

fn git_idx(cwd: &Path, idx: &Path, args: &[&str]) -> GitOutput {
    let mut cmd = Command::new("git");
    cmd.current_dir(cwd).args(args).env("GIT_INDEX_FILE", idx);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000);
    }
    match cmd.output() {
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

fn set_locked_state(cfg: &Config, gd: &Path, state: SlotState) -> Result<(), String> {
    let msg = format!("{}\n", lock_reason(&cfg.pool.lock_namespace, state));
    atomic_write_bytes(&gd.join("locked"), msg.as_bytes())
}

/// Captures `(staged_tree, worktree_tree)` using two temp `GIT_INDEX_FILE` copies.
pub fn capture_worktree_trees(slot: &Path, gd: &Path) -> Result<(String, String), String> {
    let src = gd.join("index");
    if !src.is_file() {
        return Err("missing_worktree_index".into());
    }
    let n = unix_now_nanos();
    let (ts, tw) = (
        gd.join(format!("wtp-st-{n}.idx")),
        gd.join(format!("wtp-wt-{n}.idx")),
    );
    let wt = (|| {
        fs::copy(&src, &ts).map_err(|e| e.to_string())?;
        fs::copy(&src, &tw).map_err(|e| e.to_string())?;
        let s = git_idx(slot, &ts, &["write-tree"]);
        let st = s.stdout.trim().to_ascii_lowercase();
        if s.code != 0 || !is_valid_sha(&st) {
            return Err("write_staged_tree_failed".into());
        }
        if git_idx(slot, &tw, &["add", "-A"]).code != 0 {
            return Err("stage_worktree_snapshot_failed".into());
        }
        let w = git_idx(slot, &tw, &["write-tree"]);
        let wt = w.stdout.trim().to_ascii_lowercase();
        if w.code != 0 || !is_valid_sha(&wt) {
            return Err("write_worktree_tree_failed".into());
        }
        Ok((st, wt))
    })();
    let _ = fs::remove_file(&ts);
    let _ = fs::remove_file(&tw);
    wt
}

fn anchor_ref(
    cfg: &Config,
    cwd: &Path,
    common: &Path,
    sid: &str,
    branch: &str,
    head: &str,
    trees: Option<(&str, &str)>,
) -> Result<String, String> {
    let r = build_parked_ref(&cfg.pool.parked_ref_prefix, sid, unix_now_nanos())?;
    let oid = if let Some((st, wt)) = trees {
        let i = git_ok(
            cwd,
            &["commit-tree", st, "-p", head, "-m", "parked-index"],
            "commit_index_tree_failed",
        )?;
        let msg = format!("parked-snapshot session={sid} branch={branch} staged={st}");
        git_ok(
            cwd,
            &["commit-tree", wt, "-p", &i, "-m", &msg],
            "commit_worktree_tree_failed",
        )?
    } else {
        head.to_ascii_lowercase()
    };
    let oid = oid.to_ascii_lowercase();
    if !is_valid_sha(&oid) {
        return Err("invalid_snapshot_oid".into());
    }
    git_ok(cwd, &["update-ref", &r, &oid, ""], "update_ref_failed")?;
    if resolve_ref(common, &r).as_deref() != Some(oid.as_str()) {
        return Err("update_ref_verify_failed".into());
    }
    Ok(r)
}

fn add_detached_wt(cfg: &Config, common: &Path, dst: &Path, sha: &str) -> Result<PathBuf, String> {
    bounded_cap::enforce_global_capacity(cfg, common)?;
    let p = dst.to_string_lossy();
    git_ok(
        &cfg.pool.repo_root,
        &["worktree", "add", "--detach", &p, sha],
        "restore_worktree_add_failed",
    )?;
    Ok(dst.to_path_buf())
}

fn find_idle_slot(cfg: &Config, common: &Path) -> Option<PathBuf> {
    scan_pool_slots(cfg, common)
        .into_iter()
        .find(|s| s.state == SlotState::Idle && s.seal_valid)
        .map(|s| s.slot_path)
}

fn move_locked_wt(cfg: &Config, src: &Path, gd: &Path, dst: &Path) -> Result<(), String> {
    let lock_file = gd.join("locked");
    let saved = fs::read(&lock_file).ok();
    let _ = fs::remove_file(&lock_file);
    let res = move_worktree_with_retry(
        &cfg.pool.repo_root,
        src,
        dst,
        &cfg.pool.move_retry_delays_ms,
    );
    if res.is_err() {
        if let Some(orig) = saved {
            let _ = atomic_write_bytes(&lock_file, &orig);
        }
    }
    res
}

fn recycle_to_idle(
    cfg: &Config,
    slot: &Path,
    common: &Path,
    head: &str,
) -> Result<PathBuf, String> {
    let detach = resolve_ref(common, &cfg.pool.target_ref).unwrap_or_else(|| head.into());
    git_ok(
        slot,
        &["checkout", "--detach", &detach],
        "park_detach_failed",
    )?;
    let dst = if is_under_pool(cfg, slot) {
        slot.to_path_buf()
    } else {
        fs::create_dir_all(&cfg.pool.pool_root).map_err(|e| e.to_string())?;
        let p = next_slot_path(&cfg.pool.pool_root, &cfg.pool.slot_prefix);
        let gd = resolve_worktree_admin(slot)?.wt_gitdir;
        move_locked_wt(cfg, slot, &gd, &p)?;
        p
    };
    let ta = resolve_worktree_admin(&dst)?;
    let ns = &cfg.pool.lock_namespace;
    let _ = fs::remove_file(LeaseRecord::lease_path(&ta.wt_gitdir, ns));
    write_slot_seal(&dst, &ta.wt_gitdir, common, ns, &detach)?;
    set_locked_state(cfg, &ta.wt_gitdir, SlotState::Idle)?;
    Ok(dst)
}

/// Cold-parks a linked worktree under `cfg.pool.parked_ref_prefix` via atomic double-tree
/// `commit-tree`. When `release_slot` is true, resets from the snapshot and recycles the slot.
pub fn cold_park_slot(
    cfg: &Config,
    slot: &Path,
    session_id: &str,
    release_slot: bool,
) -> Result<ColdParkOutcome, String> {
    cfg.validate()?;
    let sid = session_id.trim();
    if sid.is_empty() || !is_plain_path(slot, true) {
        return Err("invalid_cold_park_args".into());
    }
    let admin = resolve_worktree_admin(slot)?;
    let (common, gd) = (&admin.common_dir, &admin.wt_gitdir);
    let _lock = acquire_pool_lock(cfg, common)?;
    let rec_path = parked_record_path(cfg, common, sid);
    if rec_path.exists() {
        let prev = fs::read_to_string(&rec_path)
            .ok()
            .and_then(|s| ParkedSlotRecord::parse_kv(&s, &[]));
        if !matches!(prev, Some(r) if r.is_terminal_evicted()) {
            return Err("session_already_parked".into());
        }
    }
    if let Some(m) = bounded_cap::find_protected_marker(slot, cfg) {
        return Err(m);
    }
    bounded_cap::check_ignored_safety(slot, cfg, true)?;
    let dirty = inspect_worktree_dirty(slot, gd)?;
    if let Some(m) = dirty.active_git_marker {
        return Err(format!("active_git_operation:{m}"));
    }
    if dirty.hidden_index_flag {
        return Err("hidden_index_flag_present".into());
    }
    let raw_h = fs::read_to_string(gd.join("HEAD")).map_err(|_| "read_head_failed")?;
    let branch = raw_h
        .trim()
        .strip_prefix("ref: refs/heads/")
        .filter(|b| is_valid_branch_name(b))
        .ok_or("detached_or_invalid_branch")?
        .to_string();
    let (head_sha, detached) = resolve_head_sha(gd, common).ok_or("cannot_resolve_head")?;
    if detached {
        return Err("detached_head_cannot_cold_park".into());
    }
    let lease = LeaseRecord::read_from(gd, &cfg.pool.lock_namespace);
    let (st, wt) = if dirty.dirty {
        capture_worktree_trees(slot, gd)?
    } else {
        (String::new(), String::new())
    };
    let trees = dirty.dirty.then_some((st.as_str(), wt.as_str()));
    let snap_ref = anchor_ref(cfg, slot, common, sid, &branch, &head_sha, trees)?;
    let rec = ParkedSlotRecord {
        schema: DEFAULT_PARKED_RECORD_SCHEMA.into(),
        session_id: sid.into(),
        slot_path: if release_slot {
            String::new()
        } else {
            normalize_slash(slot)
        },
        original_worktree: normalize_slash(slot),
        wt_gitdir: normalize_slash(gd),
        branch: branch.clone(),
        head_sha: head_sha.clone(),
        state: ParkedSlotState::ColdParked,
        parked_at_unix: unix_now_secs(),
        dirty_hint: dirty.dirty,
        snapshot_ref: snap_ref.clone(),
        staged_tree: st.clone(),
        worktree_tree: wt.clone(),
        owner_pid: lease.as_ref().map(|l| l.pid),
        owner_start_time_utc_ms: lease.as_ref().map(|l| l.start_time_utc_ms),
        ..Default::default()
    };
    atomic_write_bytes(&rec_path, rec.to_kv_string().as_bytes())?;
    let ok = fs::read_to_string(&rec_path)
        .ok()
        .and_then(|s| ParkedSlotRecord::parse_kv(&s, &[]));
    if ok.is_none() {
        return Err("parked_record_verify_failed".into());
    }
    let final_slot = if release_slot {
        if dirty.dirty {
            git_ok(slot, &["read-tree", &wt], "park_read_tree_failed")?;
            let _ = run_git(slot, &["update-index", "--refresh"]);
            git_ok(
                slot,
                &["read-tree", "-m", "-u", &wt, &head_sha],
                "park_reset_failed",
            )?;
            if inspect_worktree_dirty(slot, gd)?.dirty {
                return Err("worktree_remained_dirty_after_snapshot_reset".into());
            }
        }
        recycle_to_idle(cfg, slot, common, &head_sha)?
    } else {
        let _ = fs::remove_file(seal_path(gd, &cfg.pool.lock_namespace));
        set_locked_state(cfg, gd, SlotState::Parked)?;
        slot.to_path_buf()
    };
    Ok(ColdParkOutcome {
        session_id: sid.into(),
        slot_path: normalize_slash(&final_slot),
        branch,
        head_sha,
        dirty: dirty.dirty,
        snapshot_ref: snap_ref,
        staged_tree: st,
        worktree_tree: wt,
        released_slot: release_slot,
    })
}

fn select_restore_slot(
    cfg: &Config,
    common: &Path,
    target: Option<&Path>,
    head: &str,
) -> Result<PathBuf, String> {
    if let Some(dst) = target {
        if dst.exists() {
            if !is_plain_path(dst, true) {
                return Err("target_slot_not_plain_directory".into());
            }
            let a = resolve_worktree_admin(dst)?;
            if norm_cmp(&a.common_dir) != norm_cmp(common) {
                return Err("target_slot_wrong_repository".into());
            }
            if inspect_worktree_dirty(dst, &a.wt_gitdir)?.dirty {
                return Err("target_slot_is_dirty".into());
            }
            if let Some(r) = read_locked_reason(&a.wt_gitdir) {
                if state_from_lock_reason(&r, &cfg.pool.lock_namespace) != SlotState::Idle {
                    return Err("target_slot_is_locked".into());
                }
            }
            return Ok(dst.to_path_buf());
        }
        if let Some(idle) = find_idle_slot(cfg, common) {
            let gd = resolve_worktree_admin(&idle)?.wt_gitdir;
            move_locked_wt(cfg, &idle, &gd, dst)?;
            return Ok(dst.to_path_buf());
        }
        return add_detached_wt(cfg, common, dst, head);
    }
    if let Some(idle) = find_idle_slot(cfg, common) {
        return Ok(idle);
    }
    fs::create_dir_all(&cfg.pool.pool_root).map_err(|e| e.to_string())?;
    let slot = next_slot_path(&cfg.pool.pool_root, &cfg.pool.slot_prefix);
    add_detached_wt(cfg, common, &slot, head)
}

/// Restores a cold-parked session into `target_slot` or any sealed idle warm slot.
pub fn restore_cold_parked_slot(
    cfg: &Config,
    session_id: &str,
    target_slot: Option<&Path>,
    pid: u32,
    start_ms: u64,
) -> Result<ColdRestoreOutcome, String> {
    cfg.validate()?;
    let sid = session_id.trim();
    if sid.is_empty() || pid == 0 || start_ms == 0 {
        return Err("invalid_restore_args".into());
    }
    let common = resolve_common_dir(&cfg.pool.repo_root)?;
    let _lock = acquire_pool_lock(cfg, &common)?;
    let rec_path = parked_record_path(cfg, &common, sid);
    let raw = fs::read_to_string(&rec_path).map_err(|_| "parked_record_not_found".to_string())?;
    let rec = ParkedSlotRecord::parse_kv(&raw, &[]).ok_or("invalid_parked_record")?;
    let restorable = matches!(rec.state, ParkedSlotState::ColdParked)
        || matches!(&rec.state, ParkedSlotState::Custom(s) if s == "parked_snapshot");
    if rec.session_id != sid || !restorable {
        return Err("parked_record_not_restorable".into());
    }
    rec.validate_for_cold_restore(&cfg.pool.parked_ref_prefix)?;
    if !rec.snapshot_ref.is_empty()
        && run_git(&cfg.pool.repo_root, &["cat-file", "-e", &rec.snapshot_ref]).code != 0
    {
        return Err("snapshot_ref_missing".into());
    }
    let existing = resolve_ref(&common, &format!("refs/heads/{}", rec.branch));
    if existing.as_deref().is_some_and(|s| s != rec.head_sha) {
        return Err("parked_branch_diverged".into());
    }
    let slot = select_restore_slot(cfg, &common, target_slot, &rec.head_sha)?;
    let co_args: Vec<&str> = if existing.is_some() {
        vec!["checkout", "--no-overwrite-ignore", &rec.branch]
    } else {
        vec![
            "checkout",
            "--no-overwrite-ignore",
            "-B",
            &rec.branch,
            &rec.head_sha,
        ]
    };
    git_ok(&slot, &co_args, "restore_checkout_failed")?;
    if rec.dirty_hint {
        git_ok(
            &slot,
            &["read-tree", "--reset", "-u", &rec.worktree_tree],
            "restore_wt_failed",
        )?;
        git_ok(
            &slot,
            &["read-tree", &rec.staged_tree],
            "restore_idx_failed",
        )?;
    }
    let gd = resolve_worktree_admin(&slot)?.wt_gitdir;
    let ns = &cfg.pool.lock_namespace;
    let _ = fs::remove_file(seal_path(&gd, ns));
    set_locked_state(cfg, &gd, SlotState::Active)?;
    let slot_id = slot
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("slot")
        .into();
    LeaseRecord {
        pid,
        start_time_utc_ms: start_ms,
        slot_id,
        state: SlotState::Active,
        branch: rec.branch.clone(),
        created_at_utc_ms: unix_now_ms(),
        lease_ttl_secs: 900,
    }
    .write_to(&gd, ns)?;
    let _ = fs::remove_file(&rec_path);
    let cross_slot = !rec.original_worktree.is_empty()
        && norm_cmp(&slot) != norm_str_cmp(&rec.original_worktree);
    Ok(ColdRestoreOutcome {
        session_id: sid.into(),
        slot_path: normalize_slash(&slot),
        branch: rec.branch,
        head_sha: rec.head_sha,
        restored_dirty: rec.dirty_hint,
        snapshot_ref: rec.snapshot_ref,
        cross_slot,
    })
}

#[allow(clippy::too_many_arguments)]
fn save_migrated(
    cfg: &Config,
    cwd: &Path,
    common: &Path,
    path: &Path,
    rec: &mut ParkedSlotRecord,
    head: String,
    trees: Option<(String, String)>,
    reason: &str,
) -> Result<LegacyParkedMigrationEntry, String> {
    let t_ref = trees.as_ref().map(|(s, w)| (s.as_str(), w.as_str()));
    let mk = |act: &str, sr: &str, rsn: &str| LegacyParkedMigrationEntry {
        record_path: normalize_slash(path),
        session_id: rec.session_id.clone(),
        action: act.into(),
        snapshot_ref: sr.into(),
        reason: rsn.into(),
    };
    let Ok(sr) = anchor_ref(cfg, cwd, common, &rec.session_id, &rec.branch, &head, t_ref) else {
        return Ok(mk("skip", "", "anchor_ref_failed"));
    };
    rec.head_sha = head;
    rec.dirty_hint = trees.is_some();
    if let Some((st, wt)) = trees {
        rec.staged_tree = st;
        rec.worktree_tree = wt;
    }
    rec.snapshot_ref = sr.clone();
    rec.state = ParkedSlotState::ColdParked;
    atomic_write_bytes(path, rec.to_kv_string().as_bytes())?;
    Ok(mk("migrated", &sr, reason))
}

fn migrate_one(
    cfg: &Config,
    common: &Path,
    path: &Path,
    dry_run: bool,
) -> Result<LegacyParkedMigrationEntry, String> {
    let mk = |sid: &str, act: &str, sr: &str, rsn: &str| LegacyParkedMigrationEntry {
        record_path: normalize_slash(path),
        session_id: sid.into(),
        action: act.into(),
        snapshot_ref: sr.into(),
        reason: rsn.into(),
    };
    let Some(mut rec) = fs::read_to_string(path)
        .ok()
        .and_then(|r| ParkedSlotRecord::parse_kv(&r, &[]))
    else {
        return Ok(mk("", "skip", "", "invalid_record"));
    };
    if !rec.needs_cold_snapshot_migration() {
        let rsn = if rec.is_terminal_evicted() {
            "terminal_evicted"
        } else {
            "already_has_snapshot_ref"
        };
        return Ok(mk(&rec.session_id, "skip", &rec.snapshot_ref, rsn));
    }
    let slot = PathBuf::from(&rec.slot_path);
    let live = (!rec.slot_path.is_empty() && is_plain_path(&slot, true))
        .then(|| resolve_worktree_admin(&slot).ok())
        .flatten()
        .filter(|a| norm_cmp(&a.common_dir) == norm_cmp(common));
    if let Some(adm) = live {
        let Ok(d) = inspect_worktree_dirty(&slot, &adm.wt_gitdir) else {
            return Ok(mk(&rec.session_id, "skip", "", "status_probe_failed"));
        };
        let head = if is_valid_sha(&rec.head_sha) {
            rec.head_sha.clone()
        } else {
            resolve_head_sha(&adm.wt_gitdir, common)
                .map(|(h, _)| h)
                .unwrap_or_default()
        };
        let rsn = if d.dirty {
            "live_dirty_worktree"
        } else {
            "live_clean_worktree"
        };
        if dry_run {
            return Ok(mk(&rec.session_id, "would_migrate", "", rsn));
        }
        let trees = if d.dirty {
            match capture_worktree_trees(&slot, &adm.wt_gitdir) {
                Ok(t) => Some(t),
                Err(_) => return Ok(mk(&rec.session_id, "skip", "", "capture_snapshot_failed")),
            }
        } else {
            None
        };
        return save_migrated(cfg, &slot, common, path, &mut rec, head, trees, rsn);
    }
    let head_ok = !rec.dirty_hint
        && is_valid_sha(&rec.head_sha)
        && run_git(
            &cfg.pool.repo_root,
            &["cat-file", "-e", &format!("{}^{{commit}}", rec.head_sha)],
        )
        .code
            == 0;
    if !head_ok {
        return Ok(mk(
            &rec.session_id,
            "skip",
            "",
            "slot_missing_or_unrecoverable",
        ));
    }
    if dry_run {
        return Ok(mk(
            &rec.session_id,
            "would_migrate",
            "",
            "missing_clean_head_commit",
        ));
    }
    let head = rec.head_sha.clone();
    save_migrated(
        cfg,
        &cfg.pool.repo_root,
        common,
        path,
        &mut rec,
        head,
        None,
        "missing_clean_head_commit",
    )
}

/// Scans legacy `.v1` parked records with empty `snapshot_ref` and anchors them.
pub fn migrate_legacy_parked_records(
    cfg: &Config,
    dry_run: bool,
) -> Result<LegacyParkedMigrationReport, String> {
    cfg.validate()?;
    let common = resolve_common_dir(&cfg.pool.repo_root)?;
    let _lock = acquire_pool_lock(cfg, &common)?;
    let dir = parked_records_dir(cfg, &common);
    let (mut scanned, mut migrated, mut skipped, mut entries) = (0, 0, 0, Vec::new());
    if is_plain_path(&dir, true) {
        let mut paths: Vec<PathBuf> = fs::read_dir(&dir)
            .map_err(|e| e.to_string())?
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.extension().and_then(|e| e.to_str()) == Some("v1") && is_plain_path(p, false)
            })
            .collect();
        paths.sort();
        for p in paths {
            scanned += 1;
            let e = migrate_one(cfg, &common, &p, dry_run)?;
            if matches!(e.action.as_str(), "migrated" | "would_migrate") {
                migrated += 1;
            } else {
                skipped += 1;
            }
            entries.push(e);
        }
    }
    Ok(LegacyParkedMigrationReport {
        dry_run,
        scanned,
        migrated,
        skipped,
        entries,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvictIdleEntry {
    pub slot_path: String,
    pub branch: String,
    pub session_id: String,
    pub action: String,
    pub snapshot_ref: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvictIdleReport {
    pub dry_run: bool,
    pub evicted: usize,
    pub skipped: usize,
    pub entries: Vec<EvictIdleEntry>,
}

impl EvictIdleReport {
    pub fn to_json(&self) -> String {
        let j = json_escape;
        let items: Vec<String> = self
            .entries
            .iter()
            .map(|e| format!(
                "{{\"slot_path\":\"{}\",\"branch\":\"{}\",\"session_id\":\"{}\",\"action\":\"{}\",\"snapshot_ref\":\"{}\",\"reason\":\"{}\"}}",
                j(&e.slot_path), j(&e.branch), j(&e.session_id), j(&e.action), j(&e.snapshot_ref), j(&e.reason),
            ))
            .collect();
        format!(
            "{{\"ok\":true,\"dry_run\":{},\"evicted\":{},\"skipped\":{},\"entries\":[{}]}}",
            self.dry_run,
            self.evicted,
            self.skipped,
            items.join(",")
        )
    }
}

/// Evicts slots flagged as `cold_park_idle` by `reap_pool`.
pub fn evict_idle_slots(
    cfg: &Config,
    probe: &dyn ProcessProbe,
    dry_run: bool,
) -> Result<EvictIdleReport, String> {
    let report = reap_pool(cfg, probe, Some(false))?;
    let (mut evicted, mut skipped, mut entries) = (0, 0, Vec::new());
    for entry in report
        .entries
        .into_iter()
        .filter(|e| e.decision == "cold_park_idle")
    {
        let sid = format!("idle-{}", session_key_hash16(&entry.slot_path));
        let (branch, action, sr, reason) = if dry_run {
            evicted += 1;
            (entry.branch, "would_cold_park", String::new(), entry.reason)
        } else {
            match cold_park_slot(cfg, Path::new(&entry.slot_path), &sid, true) {
                Ok(out) => {
                    evicted += 1;
                    (out.branch, "cold_parked", out.snapshot_ref, entry.reason)
                }
                Err(err) => {
                    skipped += 1;
                    (entry.branch, "skip", String::new(), err)
                }
            }
        };
        entries.push(EvictIdleEntry {
            slot_path: entry.slot_path,
            branch,
            session_id: sid,
            action: action.into(),
            snapshot_ref: sr,
            reason,
        });
    }
    Ok(EvictIdleReport {
        dry_run,
        evicted,
        skipped,
        entries,
    })
}

//! Safe worktree reaper using double-factor `(pid, start_time_utc_ms)` liveness.
//! Protects `idle`, `infra`, protected branches, reparse points, dirty trees,
//! unmerged branches, active Git ops, and unknown process probes (fail-closed).

use crate::slot_pool::{self, bounded_cap, SlotState};
use crate::{
    atomic_write_bytes, is_plain_path, json_escape, matches_infra_pattern, normalize_slash,
    parse_kv_map, resolve_common_dir, resolve_ref, unix_now_ms, Config,
};
use std::fs;
use std::path::{Path, PathBuf};

pub const LEASE_SCHEMA: &str = "worktree_pool.lease.v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessStatus {
    Missing,
    Alive { start_time_utc_ms: u64 },
    Unknown,
}

pub trait ProcessProbe {
    fn probe(&self, pid: u32) -> ProcessStatus;
    fn current_process_identity(&self) -> (u32, u64);
}

pub struct OsProcessProbe;

impl ProcessProbe for OsProcessProbe {
    fn probe(&self, pid: u32) -> ProcessStatus {
        if pid == 0 {
            ProcessStatus::Missing
        } else {
            os_probe_process(pid)
        }
    }

    fn current_process_identity(&self) -> (u32, u64) {
        let pid = std::process::id();
        let start = match self.probe(pid) {
            ProcessStatus::Alive { start_time_utc_ms } => start_time_utc_ms,
            _ => unix_now_ms(),
        };
        (pid, start)
    }
}

#[cfg(windows)]
fn os_probe_process(pid: u32) -> ProcessStatus {
    use core::ffi::c_void;
    const ACCESS: u32 = 0x1000;
    const STILL_ACTIVE: u32 = 259;
    const ERROR_INVALID_PARAMETER: u32 = 87;
    const EPOCH_OFFSET_MS: u64 = 11_644_473_600_000;

    #[repr(C)]
    #[derive(Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }

    extern "system" {
        fn OpenProcess(access: u32, inherit: i32, pid: u32) -> *mut c_void;
        fn GetProcessTimes(
            p: *mut c_void,
            c: *mut FileTime,
            e: *mut FileTime,
            k: *mut FileTime,
            u: *mut FileTime,
        ) -> i32;
        fn GetExitCodeProcess(p: *mut c_void, code: *mut u32) -> i32;
        fn CloseHandle(h: *mut c_void) -> i32;
        fn GetLastError() -> u32;
    }

    unsafe {
        let handle = OpenProcess(ACCESS, 0, pid);
        if handle.is_null() {
            return if GetLastError() == ERROR_INVALID_PARAMETER {
                ProcessStatus::Missing
            } else {
                ProcessStatus::Unknown
            };
        }
        let (mut code, mut c, mut e, mut k, mut u) = (
            0u32,
            FileTime::default(),
            FileTime::default(),
            FileTime::default(),
            FileTime::default(),
        );
        let ok_code = GetExitCodeProcess(handle, &mut code);
        let ok_time = GetProcessTimes(handle, &mut c, &mut e, &mut k, &mut u);
        CloseHandle(handle);
        if ok_code == 0 || ok_time == 0 {
            return ProcessStatus::Unknown;
        }
        if code != STILL_ACTIVE {
            return ProcessStatus::Missing;
        }
        let ticks = ((c.high as u64) << 32) | (c.low as u64);
        ProcessStatus::Alive {
            start_time_utc_ms: (ticks / 10_000).saturating_sub(EPOCH_OFFSET_MS),
        }
    }
}

#[cfg(target_os = "linux")]
fn os_probe_process(pid: u32) -> ProcessStatus {
    let stat = match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return ProcessStatus::Missing,
        Err(_) => return ProcessStatus::Unknown,
    };
    let Some(rparen) = stat.rfind(')') else {
        return ProcessStatus::Unknown;
    };
    let fields: Vec<&str> = stat[rparen + 1..].split_whitespace().collect();
    if fields.first().copied() == Some("Z") {
        return ProcessStatus::Missing;
    }
    let Some(ticks) = fields.get(19).and_then(|s| s.parse::<u64>().ok()) else {
        return ProcessStatus::Unknown;
    };
    let Some(btime) = fs::read_to_string("/proc/stat").ok().and_then(|s| {
        s.lines()
            .find_map(|l| l.strip_prefix("btime "))
            .and_then(|v| v.trim().parse::<u64>().ok())
    }) else {
        return ProcessStatus::Unknown;
    };
    ProcessStatus::Alive {
        start_time_utc_ms: btime.saturating_mul(1_000) + ticks.saturating_mul(10),
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
fn os_probe_process(pid: u32) -> ProcessStatus {
    let Ok(out) = std::process::Command::new("ps")
        .args(["-o", "etime=", "-p", &pid.to_string()])
        .output()
    else {
        return ProcessStatus::Unknown;
    };
    if !out.status.success() {
        return ProcessStatus::Missing;
    }
    let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let (days, rest) = raw
        .split_once('-')
        .map_or((0u64, raw.as_str()), |(d, r)| (d.parse().unwrap_or(0), r));
    let parts: Option<Vec<u64>> = rest.split(':').map(|p| p.parse().ok()).collect();
    match parts.as_deref() {
        Some([m, s]) => ProcessStatus::Alive {
            start_time_utc_ms: unix_now_ms().saturating_sub((days * 86_400 + m * 60 + s) * 1_000),
        },
        Some([h, m, s]) => ProcessStatus::Alive {
            start_time_utc_ms: unix_now_ms()
                .saturating_sub((days * 86_400 + h * 3600 + m * 60 + s) * 1_000),
        },
        _ => ProcessStatus::Unknown,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseRecord {
    pub pid: u32,
    pub start_time_utc_ms: u64,
    pub slot_id: String,
    pub state: SlotState,
    pub branch: String,
    pub created_at_utc_ms: u64,
    pub lease_ttl_secs: u64,
}

impl LeaseRecord {
    pub fn lease_path(wt_gitdir: &Path, ns: &str) -> PathBuf {
        wt_gitdir.join(format!("{ns}.lease"))
    }

    pub fn write_to(&self, wt_gitdir: &Path, ns: &str) -> Result<PathBuf, String> {
        let body = format!(
            "schema={LEASE_SCHEMA}\npid={}\nstart_time_utc_ms={}\nslot_id={}\nstate={}\nbranch={}\ncreated_at_utc_ms={}\nlease_ttl_secs={}\n",
            self.pid, self.start_time_utc_ms, self.slot_id, self.state.as_str(), self.branch, self.created_at_utc_ms, self.lease_ttl_secs
        );
        let p = Self::lease_path(wt_gitdir, ns);
        atomic_write_bytes(&p, body.as_bytes())?;
        Ok(p)
    }

    pub fn read_from(wt_gitdir: &Path, ns: &str) -> Option<Self> {
        let p = Self::lease_path(wt_gitdir, ns);
        if !is_plain_path(&p, false) {
            return None;
        }
        let m = parse_kv_map(&fs::read_to_string(p).ok()?);
        if m.get("schema").map(String::as_str) != Some(LEASE_SCHEMA) {
            return None;
        }
        Some(Self {
            pid: m.get("pid")?.parse().ok()?,
            start_time_utc_ms: m.get("start_time_utc_ms")?.parse().ok()?,
            slot_id: m.get("slot_id").cloned().unwrap_or_default(),
            state: SlotState::parse(m.get("state")?)?,
            branch: m.get("branch").cloned().unwrap_or_default(),
            created_at_utc_ms: m.get("created_at_utc_ms")?.parse().ok()?,
            lease_ttl_secs: m.get("lease_ttl_secs")?.parse().ok()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerVerdict {
    MissingOwner,
    AliveOwner,
    PidReused { actual_start_ms: u64 },
    UnknownOwner,
}

pub fn check_double_factor_owner(
    pid: u32,
    recorded_ms: u64,
    tol_ms: u64,
    probe: &dyn ProcessProbe,
) -> OwnerVerdict {
    match probe.probe(pid) {
        ProcessStatus::Missing => OwnerVerdict::MissingOwner,
        ProcessStatus::Unknown => OwnerVerdict::UnknownOwner,
        ProcessStatus::Alive { start_time_utc_ms }
            if start_time_utc_ms.abs_diff(recorded_ms) <= tol_ms =>
        {
            OwnerVerdict::AliveOwner
        }
        ProcessStatus::Alive { start_time_utc_ms } => OwnerVerdict::PidReused {
            actual_start_ms: start_time_utc_ms,
        },
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReapCandidate {
    pub slot_path: PathBuf,
    pub wt_gitdir: PathBuf,
    pub branch: String,
    pub head_sha: String,
    pub state: SlotState,
    pub is_symlink_or_reparse: bool,
    pub dirty: bool,
    pub active_git_marker: Option<String>,
    pub merged_into_target: bool,
    pub lease: Option<LeaseRecord>,
    pub locked_reason: String,
    pub reserved_reason: Option<String>,
    pub protected_marker: Option<String>,
    pub ignored_block: Option<String>,
    pub admin_allowed: bool,
    pub last_activity_utc_ms: Option<u64>,
    pub dead_pid_fallback_ok: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReapDecision {
    KeepProtected(String),
    QuarantineDirty(String),
    QuarantineUnmerged(String),
    UnlockStaleLock(String),
    ColdParkIdle(String),
    RecycleToIdle(String),
}

impl ReapDecision {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::KeepProtected(_) => "keep_protected",
            Self::QuarantineDirty(_) => "quarantine_dirty",
            Self::QuarantineUnmerged(_) => "quarantine_unmerged",
            Self::UnlockStaleLock(_) => "unlock_stale_lock",
            Self::ColdParkIdle(_) => "cold_park_idle",
            Self::RecycleToIdle(_) => "recycle_to_idle",
        }
    }
    pub fn reason(&self) -> &str {
        match self {
            Self::KeepProtected(r)
            | Self::QuarantineDirty(r)
            | Self::QuarantineUnmerged(r)
            | Self::UnlockStaleLock(r)
            | Self::ColdParkIdle(r)
            | Self::RecycleToIdle(r) => r,
        }
    }
}

pub fn evaluate_candidate(
    cfg: &Config,
    cand: &ReapCandidate,
    probe: &dyn ProcessProbe,
    now_ms: u64,
) -> (ReapDecision, Option<String>) {
    let keep =
        |r: &str, s: Option<&str>| (ReapDecision::KeepProtected(r.into()), s.map(Into::into));
    if cand.state == SlotState::Idle {
        return keep("state_is_idle", None);
    }
    if cand.state == SlotState::Infra
        || matches_infra_pattern(&cand.slot_path, &cfg.pool.infra_path_patterns)
    {
        return keep("state_or_path_is_infra", None);
    }
    if cand.is_symlink_or_reparse {
        return keep("symlink_or_reparse_point_detected", None);
    }
    if let Some(reason) = &cand.reserved_reason {
        return keep(reason, None);
    }
    if let Some(marker) = &cand.protected_marker {
        return keep(marker, None);
    }
    if cfg
        .pool
        .protected_branches
        .iter()
        .any(|b| b == &cand.branch)
    {
        return keep("branch_is_protected", None);
    }
    if !cand.admin_allowed {
        return keep("protected_admin", None);
    }
    if let Some(ign) = &cand.ignored_block {
        return keep(ign, None);
    }
    let Some(lease) = &cand.lease else {
        if let Some(tag) = &cand.dead_pid_fallback_ok {
            if let Some(m) = &cand.active_git_marker {
                return (
                    ReapDecision::QuarantineDirty(format!("active_git_operation:{m}")),
                    Some(tag.clone()),
                );
            }
            if cand.dirty {
                return (
                    ReapDecision::QuarantineDirty(
                        "worktree_is_dirty_or_has_hidden_index_flag".into(),
                    ),
                    Some(tag.clone()),
                );
            }
            if cfg.reaper.require_merged_for_removal && !cand.merged_into_target {
                return (
                    ReapDecision::QuarantineUnmerged("branch_unmerged_into_target_ref".into()),
                    Some(tag.clone()),
                );
            }
            return (
                ReapDecision::UnlockStaleLock(format!("dead_pid_clean_merged:{tag}")),
                Some(tag.clone()),
            );
        }
        return keep("missing_lease_record", None);
    };

    let owner_tag = match check_double_factor_owner(
        lease.pid,
        lease.start_time_utc_ms,
        cfg.reaper.start_time_tolerance_ms,
        probe,
    ) {
        OwnerVerdict::AliveOwner => {
            if cfg.reaper.idle_ttl_secs > 0
                && cand.state == SlotState::Active
                && cand.active_git_marker.is_none()
            {
                let last = cand.last_activity_utc_ms.unwrap_or(lease.created_at_utc_ms);
                if now_ms.saturating_sub(last) >= cfg.reaper.idle_ttl_secs.saturating_mul(1_000) {
                    return (
                        ReapDecision::ColdParkIdle("idle_ttl_exceeded_cold_park".into()),
                        Some("alive_owner".into()),
                    );
                }
            }
            return keep("owner_alive_matching_start_time", Some("alive_owner"));
        }
        OwnerVerdict::UnknownOwner => return keep("process_status_unknown", Some("unknown")),
        OwnerVerdict::MissingOwner => "missing",
        OwnerVerdict::PidReused { .. } => "pid_reused",
    };
    if now_ms.saturating_sub(lease.created_at_utc_ms)
        < cfg.reaper.dead_owner_grace_secs.saturating_mul(1_000)
    {
        return keep("within_dead_owner_grace_period", Some(owner_tag));
    }
    if let Some(m) = &cand.active_git_marker {
        return (
            ReapDecision::QuarantineDirty(format!("active_git_operation:{m}")),
            Some(owner_tag.into()),
        );
    }
    if cand.dirty {
        return (
            ReapDecision::QuarantineDirty("worktree_is_dirty_or_has_hidden_index_flag".into()),
            Some(owner_tag.into()),
        );
    }
    if cfg.reaper.require_merged_for_removal && !cand.merged_into_target {
        return (
            ReapDecision::QuarantineUnmerged("branch_unmerged_into_target_ref".into()),
            Some(owner_tag.into()),
        );
    }
    let decision = if owner_tag == "pid_reused" {
        ReapDecision::RecycleToIdle("pid_reused_clean_merged_slot".into())
    } else if cand.state == SlotState::Parked {
        ReapDecision::UnlockStaleLock("missing_owner_stale_parked_lock".into())
    } else {
        ReapDecision::RecycleToIdle("missing_owner_clean_merged_slot".into())
    };
    (decision, Some(owner_tag.into()))
}

#[derive(Debug, Clone)]
pub struct ReapEntryReport {
    pub slot_path: String,
    pub branch: String,
    pub state: String,
    pub owner_status: String,
    pub decision: String,
    pub reason: String,
    pub applied: bool,
}

#[derive(Debug, Clone)]
pub struct ReapReport {
    pub dry_run: bool,
    pub entries: Vec<ReapEntryReport>,
}

impl ReapReport {
    pub fn to_json(&self) -> String {
        let items = self.entries.iter().map(|e| {
            format!(
                "{{\"slot_path\":\"{}\",\"branch\":\"{}\",\"state\":\"{}\",\"owner_status\":\"{}\",\"decision\":\"{}\",\"reason\":\"{}\",\"applied\":{}}}",
                json_escape(&e.slot_path), json_escape(&e.branch), json_escape(&e.state),
                json_escape(&e.owner_status), json_escape(&e.decision), json_escape(&e.reason), e.applied
            )
        }).collect::<Vec<_>>().join(",");
        format!(
            "{{\"ok\":true,\"dry_run\":{},\"entries\":[{items}]}}",
            self.dry_run
        )
    }
}

pub(crate) fn path_created_ms(path: &Path) -> Option<u64> {
    let c = fs::symlink_metadata(path).ok()?.created().ok()?;
    c.duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|d| d.as_millis() as u64)
}

pub(crate) fn last_activity_utc_ms(wt_gitdir: &Path, now_ms: u64) -> Option<u64> {
    let mut latest: Option<u64> = None;
    for rel in ["locked", "index", "HEAD", "logs/HEAD"] {
        let p = wt_gitdir.join(rel);
        if !p.exists() {
            continue;
        }
        let Ok(mt) = fs::symlink_metadata(&p).and_then(|m| m.modified()) else {
            return Some(now_ms);
        };
        let ts = mt
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(now_ms, |d| d.as_millis() as u64);
        if ts > now_ms {
            return Some(now_ms);
        }
        latest = Some(latest.map_or(ts, |m| m.max(ts)));
    }
    latest
}

pub fn reap_pool(
    cfg: &Config,
    probe: &dyn ProcessProbe,
    apply_override: Option<bool>,
) -> Result<ReapReport, String> {
    cfg.validate()?;
    let dry_run = apply_override.map_or(cfg.reaper.dry_run_default, |a| !a);
    let common_dir = resolve_common_dir(&cfg.pool.repo_root)?;
    let wt_admin = common_dir.join("worktrees");
    if !wt_admin.is_dir() {
        return Ok(ReapReport {
            dry_run,
            entries: Vec::new(),
        });
    }
    let target_sha = resolve_ref(&common_dir, &cfg.pool.target_ref).unwrap_or_default();
    let now_ms = unix_now_ms();
    let pending_res = bounded_cap::collect_pending_worktrees(cfg, &common_dir);
    let mut dirs: Vec<PathBuf> = fs::read_dir(&wt_admin)
        .map_err(|e| e.to_string())?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    dirs.sort();
    let mut entries = Vec::new();
    for wt_gitdir in dirs {
        let pending = match &pending_res {
            Ok(p) => p,
            Err(reason) => {
                let slot_s = fs::read_to_string(wt_gitdir.join("gitdir"))
                    .ok()
                    .and_then(|r| Path::new(r.trim()).parent().map(normalize_slash))
                    .unwrap_or_default();
                entries.push(ReapEntryReport {
                    slot_path: slot_s,
                    branch: "unknown".into(),
                    state: "unknown".into(),
                    owner_status: "skipped".into(),
                    decision: "keep_protected".into(),
                    reason: reason.clone(),
                    applied: false,
                });
                continue;
            }
        };
        let Some(cand) = bounded_cap::build_reap_candidate(
            cfg,
            &common_dir,
            &wt_gitdir,
            &target_sha,
            pending,
            probe,
            now_ms,
        ) else {
            continue;
        };
        let (mut decision, mut owner_status) = evaluate_candidate(cfg, &cand, probe, now_ms);
        let mut applied = false;
        let eligible = matches!(
            decision,
            ReapDecision::UnlockStaleLock(_) | ReapDecision::RecycleToIdle(_)
        );
        if !dry_run && eligible {
            applied = slot_pool::apply_reap_decision(
                cfg,
                &common_dir,
                &wt_gitdir,
                &cand.slot_path,
                &target_sha,
                probe,
                &mut decision,
                &mut owner_status,
            );
        }
        entries.push(ReapEntryReport {
            slot_path: normalize_slash(&cand.slot_path),
            branch: cand.branch,
            state: cand.state.as_str().into(),
            owner_status: owner_status.unwrap_or_else(|| "skipped".into()),
            decision: decision.kind().into(),
            reason: decision.reason().into(),
            applied,
        });
    }
    Ok(ReapReport { dry_run, entries })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    struct FakeProbe(HashMap<u32, ProcessStatus>);
    impl ProcessProbe for FakeProbe {
        fn probe(&self, pid: u32) -> ProcessStatus {
            self.0.get(&pid).cloned().unwrap_or(ProcessStatus::Missing)
        }
        fn current_process_identity(&self) -> (u32, u64) {
            (999, 1_000_000)
        }
    }

    fn cfg_and_lease(pid: u32, created: u64) -> (Config, LeaseRecord) {
        let mut cfg = Config::default_with_roots(PathBuf::from("repo"), PathBuf::from("pool"));
        cfg.pool.infra_path_patterns = vec!["/infra-slot/".into()];
        let lease = LeaseRecord {
            pid,
            start_time_utc_ms: 100_000,
            slot_id: "s".into(),
            state: SlotState::Active,
            branch: "wt/a".into(),
            created_at_utc_ms: created,
            lease_ttl_secs: 600,
        };
        (cfg, lease)
    }

    fn cand(
        state: SlotState,
        path: &str,
        lease: Option<LeaseRecord>,
        dirty: bool,
        merged: bool,
    ) -> ReapCandidate {
        ReapCandidate {
            slot_path: PathBuf::from(path),
            wt_gitdir: PathBuf::from("gd"),
            branch: "wt/a".into(),
            head_sha: "0".repeat(40),
            state,
            is_symlink_or_reparse: false,
            dirty,
            active_git_marker: None,
            merged_into_target: merged,
            lease,
            locked_reason: String::new(),
            reserved_reason: None,
            protected_marker: None,
            ignored_block: None,
            admin_allowed: true,
            last_activity_utc_ms: None,
            dead_pid_fallback_ok: None,
        }
    }

    #[test]
    fn protects_idle_infra_and_alive_owner() {
        let (cfg, lease) = cfg_and_lease(42, 100_000);
        let probe = FakeProbe(HashMap::from([(
            42,
            ProcessStatus::Alive {
                start_time_utc_ms: 101_000,
            },
        )]));
        assert_eq!(
            evaluate_candidate(
                &cfg,
                &cand(SlotState::Idle, "/pool/s0", None, false, true),
                &probe,
                200_000
            )
            .0
            .kind(),
            "keep_protected"
        );
        assert_eq!(
            evaluate_candidate(
                &cfg,
                &cand(
                    SlotState::Active,
                    "/repo/infra-slot/x",
                    Some(lease.clone()),
                    false,
                    true
                ),
                &probe,
                200_000
            )
            .0
            .kind(),
            "keep_protected"
        );
        let (d, s) = evaluate_candidate(
            &cfg,
            &cand(SlotState::Active, "/pool/s1", Some(lease), false, true),
            &probe,
            200_000,
        );
        assert_eq!(
            (d.kind(), s.as_deref()),
            ("keep_protected", Some("alive_owner"))
        );
    }

    #[test]
    fn detects_pid_reuse_and_protects_dirty_or_unmerged() {
        let (cfg, lease) = cfg_and_lease(77, 100_000);
        let probe = FakeProbe(HashMap::from([(
            77,
            ProcessStatus::Alive {
                start_time_utc_ms: 900_000,
            },
        )]));
        let (d, s) = evaluate_candidate(
            &cfg,
            &cand(
                SlotState::Active,
                "/pool/s2",
                Some(lease.clone()),
                false,
                true,
            ),
            &probe,
            200_000,
        );
        assert_eq!(
            (d.kind(), s.as_deref()),
            ("recycle_to_idle", Some("pid_reused"))
        );
        assert_eq!(
            evaluate_candidate(
                &cfg,
                &cand(
                    SlotState::Active,
                    "/pool/s2",
                    Some(lease.clone()),
                    true,
                    true
                ),
                &probe,
                200_000
            )
            .0
            .kind(),
            "quarantine_dirty"
        );
        assert_eq!(
            evaluate_candidate(
                &cfg,
                &cand(SlotState::Active, "/pool/s2", Some(lease), false, false),
                &probe,
                200_000
            )
            .0
            .kind(),
            "quarantine_unmerged"
        );
    }

    #[test]
    fn fail_closed_on_unknown_probe_and_grace_period() {
        let (cfg, lease) = cfg_and_lease(88, 190_000);
        let probe = FakeProbe(HashMap::from([(88, ProcessStatus::Unknown)]));
        assert_eq!(
            evaluate_candidate(
                &cfg,
                &cand(
                    SlotState::Active,
                    "/pool/s3",
                    Some(lease.clone()),
                    false,
                    true
                ),
                &probe,
                200_000
            )
            .0
            .reason(),
            "process_status_unknown"
        );
        let mut g = lease;
        g.pid = 89;
        assert_eq!(
            evaluate_candidate(
                &cfg,
                &cand(SlotState::Active, "/pool/s3", Some(g), false, true),
                &probe,
                200_000
            )
            .0
            .reason(),
            "within_dead_owner_grace_period"
        );
    }

    #[test]
    fn os_probe_finds_current_process() {
        match OsProcessProbe.probe(std::process::id()) {
            ProcessStatus::Alive { start_time_utc_ms } => {
                assert!(start_time_utc_ms > 1_000_000_000_000)
            }
            other => panic!("expected alive, got {other:?}"),
        }
    }
}

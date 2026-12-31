//! Cold-park record schema, sparse-checkout profile contract, and capacity report types.
//! All schema identifiers and ref prefixes are configurable so host adapters stay decoupled.

use crate::config::normalize_ref_prefix;
use crate::{is_valid_branch_name, is_valid_sha, json_escape, json_str_array};
use std::collections::HashSet;

pub const DEFAULT_PARKED_RECORD_SCHEMA: &str = "worktree_pool.parked_slot.v1";
pub const DEFAULT_PARKED_REF_PREFIX: &str = "refs/wtforge-parked/";
pub const CAPACITY_REACHED_ERROR: &str = "WORKTREE_POOL_CAPACITY_REACHED";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParkedSlotState {
    WarmParked,
    ColdParked,
    Restoring,
    EvictedClean,
    Custom(String),
}

impl Default for ParkedSlotState {
    fn default() -> Self {
        Self::WarmParked
    }
}

impl ParkedSlotState {
    pub fn as_str(&self) -> &str {
        match self {
            Self::WarmParked => "warm_parked",
            Self::ColdParked => "cold_parked",
            Self::Restoring => "restoring",
            Self::EvictedClean => "evicted_clean",
            Self::Custom(s) => s.as_str(),
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw.trim() {
            "warm_parked" => Self::WarmParked,
            "cold_parked" => Self::ColdParked,
            "restoring" => Self::Restoring,
            "evicted_clean" => Self::EvictedClean,
            other => Self::Custom(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkedSlotRecord {
    pub schema: String,
    pub session_id: String,
    pub slot_path: String,
    pub original_worktree: String,
    pub wt_gitdir: String,
    pub branch: String,
    pub head_sha: String,
    pub contract_id: String,
    pub base_commit: String,
    pub workspace_task_id: String,
    pub workspace_provider: String,
    pub state: ParkedSlotState,
    pub parked_at_unix: u64,
    pub dirty_hint: bool,
    pub snapshot_ref: String,
    pub staged_tree: String,
    pub worktree_tree: String,
    pub owner_pid: Option<u32>,
    pub owner_start_time_utc_ms: Option<u64>,
}

impl Default for ParkedSlotRecord {
    fn default() -> Self {
        Self {
            schema: DEFAULT_PARKED_RECORD_SCHEMA.to_string(),
            session_id: String::new(),
            slot_path: String::new(),
            original_worktree: String::new(),
            wt_gitdir: String::new(),
            branch: String::new(),
            head_sha: String::new(),
            contract_id: String::new(),
            base_commit: String::new(),
            workspace_task_id: String::new(),
            workspace_provider: String::new(),
            state: ParkedSlotState::WarmParked,
            parked_at_unix: 0,
            dirty_hint: false,
            snapshot_ref: String::new(),
            staged_tree: String::new(),
            worktree_tree: String::new(),
            owner_pid: None,
            owner_start_time_utc_ms: None,
        }
    }
}

fn is_generic_parked_schema(schema: &str) -> bool {
    let Some(ns) = schema.strip_suffix(".parked_slot.v1") else {
        return false;
    };
    !ns.is_empty()
        && ns
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

impl ParkedSlotRecord {
    /// Parses a parked-slot key/value record. Rejects duplicate keys and requires
    /// `session_id`, `state`, and explicit `dirty_hint`. When `accepted_schemas` is empty,
    /// any valid `<namespace>.parked_slot.v1` ASCII schema is accepted.
    pub fn parse_kv(content: &str, accepted_schemas: &[&str]) -> Option<Self> {
        let mut rec = Self::default();
        let mut schema = String::new();
        let mut seen = HashSet::new();
        for line in content.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let (k, v) = line.split_once('=')?;
            let key = k.trim();
            if !seen.insert(key.to_string()) {
                return None;
            }
            let val = v.trim();
            match key {
                "schema" => schema = val.to_string(),
                "session_id" => rec.session_id = val.to_string(),
                "slot_path" => rec.slot_path = val.to_string(),
                "original_worktree" => rec.original_worktree = val.to_string(),
                "wt_gitdir" => rec.wt_gitdir = val.to_string(),
                "branch" => rec.branch = val.to_string(),
                "head_sha" => rec.head_sha = val.to_ascii_lowercase(),
                "contract_id" => rec.contract_id = val.to_string(),
                "base_commit" => rec.base_commit = val.to_ascii_lowercase(),
                "workspace_task_id" => rec.workspace_task_id = val.to_string(),
                "workspace_provider" => rec.workspace_provider = val.to_string(),
                "state" => rec.state = ParkedSlotState::parse(val),
                "parked_at_unix" => rec.parked_at_unix = val.parse().ok()?,
                "dirty_hint" => rec.dirty_hint = val.parse().ok()?,
                "snapshot_ref" => rec.snapshot_ref = val.to_string(),
                "staged_tree" => rec.staged_tree = val.to_ascii_lowercase(),
                "worktree_tree" => rec.worktree_tree = val.to_ascii_lowercase(),
                "owner_pid" if !val.is_empty() => rec.owner_pid = Some(val.parse().ok()?),
                "owner_start_time_utc_ms" if !val.is_empty() => {
                    rec.owner_start_time_utc_ms = Some(val.parse().ok()?)
                }
                _ => {}
            }
        }
        let schema_ok = if accepted_schemas.is_empty() {
            is_generic_parked_schema(&schema)
        } else {
            accepted_schemas.iter().any(|s| *s == schema)
        };
        if !schema_ok
            || rec.session_id.is_empty()
            || !seen.contains("state")
            || rec.state.as_str().is_empty()
            || !seen.contains("dirty_hint")
        {
            return None;
        }
        rec.schema = schema;
        if rec.original_worktree.is_empty() && !rec.slot_path.is_empty() {
            rec.original_worktree = rec.slot_path.clone();
        }
        Some(rec)
    }

    pub fn to_kv_string(&self) -> String {
        let mut out = format!(
            "schema={}\nsession_id={}\nslot_path={}\noriginal_worktree={}\nwt_gitdir={}\nbranch={}\nhead_sha={}\ncontract_id={}\nbase_commit={}\nworkspace_task_id={}\nworkspace_provider={}\nstate={}\nparked_at_unix={}\ndirty_hint={}\nsnapshot_ref={}\nstaged_tree={}\nworktree_tree={}\n",
            self.schema,
            self.session_id,
            self.slot_path,
            self.original_worktree,
            self.wt_gitdir,
            self.branch,
            self.head_sha,
            self.contract_id,
            self.base_commit,
            self.workspace_task_id,
            self.workspace_provider,
            self.state.as_str(),
            self.parked_at_unix,
            self.dirty_hint,
            self.snapshot_ref,
            self.staged_tree,
            self.worktree_tree,
        );
        if let Some(pid) = self.owner_pid {
            out.push_str(&format!("owner_pid={pid}\n"));
        }
        if let Some(start) = self.owner_start_time_utc_ms {
            out.push_str(&format!("owner_start_time_utc_ms={start}\n"));
        }
        out
    }

    pub fn to_json(&self) -> String {
        let j = json_escape;
        format!(
            "{{\"schema\":\"{}\",\"session_id\":\"{}\",\"slot_path\":\"{}\",\"original_worktree\":\"{}\",\"wt_gitdir\":\"{}\",\"branch\":\"{}\",\"head_sha\":\"{}\",\"contract_id\":\"{}\",\"base_commit\":\"{}\",\"workspace_task_id\":\"{}\",\"workspace_provider\":\"{}\",\"state\":\"{}\",\"parked_at_unix\":{},\"dirty_hint\":{},\"snapshot_ref\":\"{}\",\"staged_tree\":\"{}\",\"worktree_tree\":\"{}\",\"owner_pid\":{},\"owner_start_time_utc_ms\":{}}}",
            j(&self.schema),
            j(&self.session_id),
            j(&self.slot_path),
            j(&self.original_worktree),
            j(&self.wt_gitdir),
            j(&self.branch),
            j(&self.head_sha),
            j(&self.contract_id),
            j(&self.base_commit),
            j(&self.workspace_task_id),
            j(&self.workspace_provider),
            j(self.state.as_str()),
            self.parked_at_unix,
            self.dirty_hint,
            j(&self.snapshot_ref),
            j(&self.staged_tree),
            j(&self.worktree_tree),
            self.owner_pid.map_or("null".into(), |v| v.to_string()),
            self.owner_start_time_utc_ms
                .map_or("null".into(), |v| v.to_string()),
        )
    }

    pub fn is_terminal_evicted(&self) -> bool {
        self.state == ParkedSlotState::EvictedClean
    }

    pub fn needs_cold_snapshot_migration(&self) -> bool {
        !self.is_terminal_evicted() && self.snapshot_ref.trim().is_empty()
    }

    pub fn validate_for_cold_restore(&self, ref_prefix: &str) -> Result<(), String> {
        if self.session_id.trim().is_empty() {
            return Err("missing_session_id".into());
        }
        if !is_valid_branch_name(&self.branch) {
            return Err("invalid_parked_branch".into());
        }
        if !is_valid_sha(&self.head_sha) {
            return Err("invalid_parked_head_sha".into());
        }
        if self.dirty_hint {
            let prefix = normalize_ref_prefix(ref_prefix);
            if prefix.is_empty() || !self.snapshot_ref.starts_with(&prefix) {
                return Err("snapshot_ref_prefix_mismatch".into());
            }
            if !is_valid_sha(&self.staged_tree) || !is_valid_sha(&self.worktree_tree) {
                return Err("invalid_snapshot_trees".into());
            }
        }
        Ok(())
    }
}

pub fn sanitize_ref_segment(raw: &str) -> String {
    let seg: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if seg.is_empty() || seg == "." || seg == ".." || seg.contains("..") {
        "session".into()
    } else {
        seg
    }
}

pub fn build_parked_ref(ref_prefix: &str, session_id: &str, nonce: u128) -> Result<String, String> {
    let prefix = normalize_ref_prefix(ref_prefix);
    if !prefix.starts_with("refs/") || !prefix.ends_with('/') || prefix.contains("..") {
        return Err("invalid_parked_ref_prefix".into());
    }
    Ok(format!(
        "{prefix}{}/{nonce}",
        sanitize_ref_segment(session_id)
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColdParkOutcome {
    pub session_id: String,
    pub slot_path: String,
    pub branch: String,
    pub head_sha: String,
    pub dirty: bool,
    pub snapshot_ref: String,
    pub staged_tree: String,
    pub worktree_tree: String,
    pub released_slot: bool,
}

impl ColdParkOutcome {
    pub fn to_json(&self) -> String {
        let j = json_escape;
        format!(
            "{{\"ok\":true,\"session_id\":\"{}\",\"slot_path\":\"{}\",\"branch\":\"{}\",\"head_sha\":\"{}\",\"dirty\":{},\"snapshot_ref\":\"{}\",\"staged_tree\":\"{}\",\"worktree_tree\":\"{}\",\"released_slot\":{}}}",
            j(&self.session_id), j(&self.slot_path), j(&self.branch), j(&self.head_sha),
            self.dirty, j(&self.snapshot_ref), j(&self.staged_tree), j(&self.worktree_tree),
            self.released_slot,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColdRestoreOutcome {
    pub session_id: String,
    pub slot_path: String,
    pub branch: String,
    pub head_sha: String,
    pub restored_dirty: bool,
    pub snapshot_ref: String,
    pub cross_slot: bool,
}

impl ColdRestoreOutcome {
    pub fn to_json(&self) -> String {
        let j = json_escape;
        format!(
            "{{\"ok\":true,\"session_id\":\"{}\",\"slot_path\":\"{}\",\"branch\":\"{}\",\"head_sha\":\"{}\",\"restored_dirty\":{},\"snapshot_ref\":\"{}\",\"cross_slot\":{}}}",
            j(&self.session_id), j(&self.slot_path), j(&self.branch), j(&self.head_sha),
            self.restored_dirty, j(&self.snapshot_ref), self.cross_slot,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyParkedMigrationEntry {
    pub record_path: String,
    pub session_id: String,
    pub action: String,
    pub snapshot_ref: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyParkedMigrationReport {
    pub dry_run: bool,
    pub scanned: usize,
    pub migrated: usize,
    pub skipped: usize,
    pub entries: Vec<LegacyParkedMigrationEntry>,
}

impl LegacyParkedMigrationReport {
    pub fn to_json(&self) -> String {
        let items: Vec<String> = self
            .entries
            .iter()
            .map(|e| {
                format!(
                    "{{\"record_path\":\"{}\",\"session_id\":\"{}\",\"action\":\"{}\",\"snapshot_ref\":\"{}\",\"reason\":\"{}\"}}",
                    json_escape(&e.record_path), json_escape(&e.session_id),
                    json_escape(&e.action), json_escape(&e.snapshot_ref), json_escape(&e.reason),
                )
            })
            .collect();
        format!(
            "{{\"ok\":true,\"dry_run\":{},\"scanned\":{},\"migrated\":{},\"skipped\":{},\"entries\":[{}]}}",
            self.dry_run, self.scanned, self.migrated, self.skipped, items.join(","),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SparseCheckoutProfileSpec {
    pub cone: bool,
    pub directories: Vec<String>,
}

impl SparseCheckoutProfileSpec {
    pub fn validate(&self) -> Result<(), String> {
        if !self.cone {
            return Err("sparse_checkout_requires_cone_mode".into());
        }
        if self.directories.is_empty() {
            return Err("sparse_checkout_directories_empty".into());
        }
        for dir in &self.directories {
            if dir.is_empty()
                || dir.contains('\\')
                || dir.starts_with('/')
                || dir.ends_with('/')
                || dir
                    .split('/')
                    .any(|seg| seg.is_empty() || seg == "." || seg == "..")
                || dir.chars().any(|c| c.is_control())
            {
                return Err(format!("invalid_sparse_directory:{dir}"));
            }
            let b = dir.as_bytes();
            if b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':' {
                return Err(format!("invalid_sparse_directory:{dir}"));
            }
        }
        Ok(())
    }

    pub fn to_json(&self) -> String {
        format!(
            "{{\"cone\":{},\"directories\":{}}}",
            self.cone,
            json_str_array(&self.directories)
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolCapacitySnapshot {
    pub linked_worktrees: usize,
    pub hard_limit: usize,
    pub warm_idle: usize,
    pub active: usize,
    pub warm_parked: usize,
    pub cold_parked: usize,
    pub infra: usize,
    pub exceeded: bool,
    pub error_code: Option<String>,
}

impl PoolCapacitySnapshot {
    pub fn to_json(&self) -> String {
        let err = self
            .error_code
            .as_deref()
            .map_or("null".into(), |c| format!("\"{}\"", json_escape(c)));
        format!(
            "{{\"ok\":{},\"linked_worktrees\":{},\"hard_limit\":{},\"warm_idle\":{},\"active\":{},\"warm_parked\":{},\"cold_parked\":{},\"infra\":{},\"exceeded\":{},\"error_code\":{err}}}",
            !self.exceeded, self.linked_worktrees, self.hard_limit, self.warm_idle,
            self.active, self.warm_parked, self.cold_parked, self.infra, self.exceeded,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_default_and_custom_parked_slot_schemas() {
        let sha = "a".repeat(40);
        let rec = ParkedSlotRecord {
            schema: "acme.parked_slot.v1".into(),
            session_id: "sess-42".into(),
            slot_path: "/pool/slot-1".into(),
            original_worktree: String::new(),
            branch: "wt/feature".into(),
            head_sha: sha.clone(),
            state: ParkedSlotState::ColdParked,
            parked_at_unix: 1_700_000_000,
            dirty_hint: true,
            snapshot_ref: "refs/wtforge-parked/sess-42/99".into(),
            staged_tree: sha.clone(),
            worktree_tree: sha,
            ..Default::default()
        };
        let kv = rec.to_kv_string();
        assert!(!kv.contains("owner_pid="));
        let parsed = ParkedSlotRecord::parse_kv(&kv, &[]).unwrap();
        assert_eq!(parsed.schema, "acme.parked_slot.v1");
        assert_eq!(parsed.original_worktree, "/pool/slot-1");
        assert!(parsed
            .validate_for_cold_restore(DEFAULT_PARKED_REF_PREFIX)
            .is_ok());
        assert!(!parsed.needs_cold_snapshot_migration());
        assert!(parsed.to_json().contains("\"state\":\"cold_parked\""));
    }

    #[test]
    fn rejects_duplicate_keys_and_detects_legacy_migration() {
        let dup = "schema=worktree_pool.parked_slot.v1\nsession_id=a\nsession_id=b\nstate=warm_parked\ndirty_hint=false\n";
        assert!(ParkedSlotRecord::parse_kv(dup, &[]).is_none());

        let legacy = "schema=worktree_pool.parked_slot.v1\nsession_id=a\nstate=warm_parked\ndirty_hint=false\nsnapshot_ref=\n";
        let rec = ParkedSlotRecord::parse_kv(legacy, &[DEFAULT_PARKED_RECORD_SCHEMA]).unwrap();
        assert!(rec.needs_cold_snapshot_migration());
        assert!(!rec.is_terminal_evicted());

        let evicted = "schema=worktree_pool.parked_slot.v1\nsession_id=a\nstate=evicted_clean\ndirty_hint=false\n";
        let ev = ParkedSlotRecord::parse_kv(evicted, &[]).unwrap();
        assert!(ev.is_terminal_evicted());
        assert!(!ev.needs_cold_snapshot_migration());
    }

    #[test]
    fn builds_parked_ref_and_validates_sparse_profile() {
        let r = build_parked_ref("refs/wtforge-parked", "user/session:1", 123).unwrap();
        assert_eq!(r, "refs/wtforge-parked/user_session_1/123");
        assert!(build_parked_ref("refs/../evil/", "s", 1).is_err());

        let ok = SparseCheckoutProfileSpec {
            cone: true,
            directories: vec!["crates/core".into(), "docs".into()],
        };
        assert!(ok.validate().is_ok());
        assert!(SparseCheckoutProfileSpec {
            cone: false,
            directories: vec!["docs".into()]
        }
        .validate()
        .is_err());
        assert!(SparseCheckoutProfileSpec {
            cone: true,
            directories: vec!["../escape".into()]
        }
        .validate()
        .is_err());
        assert!(SparseCheckoutProfileSpec {
            cone: true,
            directories: vec!["/abs".into()]
        }
        .validate()
        .is_err());
    }
}

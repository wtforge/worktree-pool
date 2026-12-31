use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use worktree_pool::cold_park::{
    cold_park_slot, evict_idle_slots, migrate_legacy_parked_records, parked_record_path,
    parked_records_dir, restore_cold_parked_slot,
};
use worktree_pool::cold_park_contract::{
    ParkedSlotRecord, ParkedSlotState, SparseCheckoutProfileSpec, DEFAULT_PARKED_RECORD_SCHEMA,
};
use worktree_pool::reaper::{LeaseRecord, ProcessProbe, ProcessStatus};
use worktree_pool::slot_pool::{acquire_slot, scan_pool_slots, warm_pool, SlotState};
use worktree_pool::sparse_profile::{
    apply_sparse_profile, disable_sparse_profile, read_sparse_profile,
};
use worktree_pool::{
    atomic_write_bytes, resolve_common_dir, resolve_worktree_admin, run_git, unix_now_ms,
    unix_now_nanos, Config,
};

struct MapProbe(HashMap<u32, ProcessStatus>);
impl ProcessProbe for MapProbe {
    fn probe(&self, pid: u32) -> ProcessStatus {
        self.0.get(&pid).cloned().unwrap_or(ProcessStatus::Missing)
    }
    fn current_process_identity(&self) -> (u32, u64) {
        (999, 1_000_000)
    }
}

fn mk_repo(tag: &str) -> (PathBuf, Config, PathBuf) {
    let base = std::env::temp_dir().join(format!(
        "wtp-cp-{tag}-{}-{}",
        std::process::id(),
        unix_now_nanos()
    ));
    let (repo, pool) = (base.join("repo"), base.join("pool"));
    fs::create_dir_all(repo.join("crates/core")).unwrap();
    fs::create_dir_all(repo.join("assets/heavy")).unwrap();
    for args in [
        &["init", "-b", "main"][..],
        &["config", "user.email", "t@example.invalid"],
        &["config", "user.name", "T"],
        &["config", "core.autocrlf", "false"],
    ] {
        assert_eq!(run_git(&repo, args).code, 0);
    }
    fs::write(repo.join(".gitignore"), ".cache/\n.secret.local\n").unwrap();
    fs::write(repo.join("keep.txt"), "base\n").unwrap();
    fs::write(repo.join("staged.txt"), "s0\n").unwrap();
    fs::write(repo.join("unstaged.txt"), "u0\n").unwrap();
    fs::write(repo.join("remove_me.txt"), "gone\n").unwrap();
    fs::write(repo.join("crates/core/lib.rs"), "pub fn ok() {}\n").unwrap();
    fs::write(repo.join("assets/heavy/blob.txt"), "big\n").unwrap();
    for args in [&["add", "."][..], &["commit", "-m", "init"]] {
        assert_eq!(run_git(&repo, args).code, 0);
    }
    let common = resolve_common_dir(&repo).unwrap();
    let mut cfg = Config::default_with_roots(repo, pool);
    cfg.pool.warm_target = 1;
    cfg.pool.max_slots = 4;
    cfg.pool.parked_ref_prefix = "refs/custom-parked/".into();
    cfg.pool.disposable_ignored_roots = vec![".cache/".into()];
    cfg.pool.preserve_local_paths = vec![".secret.local".into()];
    cfg.pool.protected_markers = vec![".keep-local".into()];
    (base, cfg, common)
}

#[test]
fn dirty_cold_park_and_cross_slot_restore_preserve_all_changes() {
    let (base, cfg, common) = mk_repo("dirty-rt");
    warm_pool(&cfg).unwrap();
    let restore_dir = base.join("restored-slot");
    let acq = acquire_slot(&cfg, "feat-1", None, 501, 100_000).unwrap();
    let wt = Path::new(&acq.slot_path);
    fs::write(wt.join("staged.txt"), "s1-staged\n").unwrap();
    assert_eq!(run_git(wt, &["add", "staged.txt"]).code, 0);
    fs::write(wt.join("unstaged.txt"), "u1-unstaged\n").unwrap();
    fs::write(wt.join("new_untracked.txt"), "brand-new\n").unwrap();
    fs::remove_file(wt.join("remove_me.txt")).unwrap();
    let expected_cached = run_git(wt, &["diff", "--cached"]).stdout;
    let expected_unstaged = run_git(wt, &["diff"]).stdout;

    let parked = cold_park_slot(&cfg, wt, "sess-dirty", true).unwrap();
    assert!(parked.dirty && parked.released_slot);
    assert!(parked.snapshot_ref.starts_with("refs/custom-parked/"));
    assert_eq!(
        run_git(
            &cfg.pool.repo_root,
            &["cat-file", "-e", &parked.snapshot_ref]
        )
        .code,
        0
    );
    let parent_ref = format!("{}^", parked.snapshot_ref);
    assert_eq!(
        run_git(&cfg.pool.repo_root, &["cat-file", "-e", &parent_ref]).code,
        0
    );
    let idle = scan_pool_slots(&cfg, &common);
    assert!(idle
        .iter()
        .any(|s| s.state == SlotState::Idle && s.seal_valid));

    let restored =
        restore_cold_parked_slot(&cfg, "sess-dirty", Some(&restore_dir), 502, 200_000).unwrap();
    assert!(restored.restored_dirty && restored.cross_slot);
    let rw = Path::new(&restored.slot_path);
    assert_eq!(restored.branch, acq.branch);
    assert_eq!(restored.head_sha, acq.head_sha);
    assert_eq!(run_git(rw, &["diff", "--cached"]).stdout, expected_cached);
    assert_eq!(run_git(rw, &["diff"]).stdout, expected_unstaged);
    assert_eq!(
        fs::read_to_string(rw.join("new_untracked.txt")).unwrap(),
        "brand-new\n"
    );
    assert!(!rw.join("remove_me.txt").exists());
    let _ = fs::remove_dir_all(base);
}

#[test]
fn clean_cold_park_and_restore_round_trips() {
    let (base, cfg, _) = mk_repo("clean-rt");
    warm_pool(&cfg).unwrap();
    let acq = acquire_slot(&cfg, "clean-1", None, 601, 100_000).unwrap();
    let parked = cold_park_slot(&cfg, Path::new(&acq.slot_path), "sess-clean", true).unwrap();
    assert!(!parked.dirty && parked.released_slot);
    assert!(parked.snapshot_ref.starts_with("refs/custom-parked/"));
    let restored = restore_cold_parked_slot(&cfg, "sess-clean", None, 602, 200_000).unwrap();
    assert!(!restored.restored_dirty);
    assert_eq!(restored.branch, acq.branch);
    assert_eq!(restored.head_sha, acq.head_sha);
    let _ = fs::remove_dir_all(base);
}

#[test]
fn safety_vetoes_block_cold_park_while_allowing_disposable_cache() {
    let (base, cfg, _) = mk_repo("veto");
    warm_pool(&cfg).unwrap();
    let acq = acquire_slot(&cfg, "veto-1", None, 701, 100_000).unwrap();
    let wt = Path::new(&acq.slot_path);
    let adm = resolve_worktree_admin(wt).unwrap().wt_gitdir;

    fs::write(wt.join(".secret.local"), "tok").unwrap();
    assert!(cold_park_slot(&cfg, wt, "s1", true).is_err());
    let _ = fs::remove_file(wt.join(".secret.local"));

    fs::write(wt.join(".keep-local"), "pin").unwrap();
    assert!(cold_park_slot(&cfg, wt, "s2", true).is_err());
    let _ = fs::remove_file(wt.join(".keep-local"));

    fs::write(adm.join("MERGE_HEAD"), "0".repeat(40)).unwrap();
    assert!(cold_park_slot(&cfg, wt, "s3", true).is_err());
    let _ = fs::remove_file(adm.join("MERGE_HEAD"));

    fs::create_dir_all(wt.join(".cache")).unwrap();
    fs::write(wt.join(".cache/tmp.bin"), "ok").unwrap();
    let ok = cold_park_slot(&cfg, wt, "s4", true).unwrap();
    assert!(ok.released_slot);
    let _ = fs::remove_dir_all(base);
}

#[test]
fn migrates_legacy_empty_snapshot_records_and_skips_terminal_entries() {
    let (base, cfg, common) = mk_repo("migrate");
    warm_pool(&cfg).unwrap();
    let acq = acquire_slot(&cfg, "legacy-1", None, 801, 100_000).unwrap();
    let wt = Path::new(&acq.slot_path);
    fs::write(wt.join("unstaged.txt"), "legacy-edit\n").unwrap();

    let dir = parked_records_dir(&cfg, &common);
    fs::create_dir_all(&dir).unwrap();
    let write_rec = |rec: ParkedSlotRecord| {
        let p = parked_record_path(&cfg, &common, &rec.session_id);
        atomic_write_bytes(&p, rec.to_kv_string().as_bytes()).unwrap();
        p
    };
    let dirty_p = write_rec(ParkedSlotRecord {
        schema: DEFAULT_PARKED_RECORD_SCHEMA.into(),
        session_id: "leg-dirty".into(),
        slot_path: acq.slot_path.clone(),
        branch: acq.branch.clone(),
        head_sha: acq.head_sha.clone(),
        state: ParkedSlotState::WarmParked,
        dirty_hint: false,
        ..Default::default()
    });
    write_rec(ParkedSlotRecord {
        schema: DEFAULT_PARKED_RECORD_SCHEMA.into(),
        session_id: "leg-clean".into(),
        branch: acq.branch.clone(),
        head_sha: acq.head_sha.clone(),
        state: ParkedSlotState::WarmParked,
        dirty_hint: false,
        ..Default::default()
    });
    write_rec(ParkedSlotRecord {
        schema: DEFAULT_PARKED_RECORD_SCHEMA.into(),
        session_id: "leg-evicted".into(),
        state: ParkedSlotState::EvictedClean,
        dirty_hint: false,
        ..Default::default()
    });

    let dry = migrate_legacy_parked_records(&cfg, true).unwrap();
    assert_eq!((dry.scanned, dry.migrated, dry.skipped), (3, 2, 1));
    assert!(
        ParkedSlotRecord::parse_kv(&fs::read_to_string(&dirty_p).unwrap(), &[])
            .unwrap()
            .snapshot_ref
            .is_empty()
    );

    let live = migrate_legacy_parked_records(&cfg, false).unwrap();
    assert_eq!((live.scanned, live.migrated, live.skipped), (3, 2, 1));
    let updated = ParkedSlotRecord::parse_kv(&fs::read_to_string(&dirty_p).unwrap(), &[]).unwrap();
    assert!(updated.dirty_hint && updated.snapshot_ref.starts_with("refs/custom-parked/"));
    let _ = fs::remove_dir_all(base);
}

#[test]
fn evict_idle_slots_cold_parks_and_recycles_idle_active_slot() {
    let (base, mut cfg, _) = mk_repo("evict");
    cfg.reaper.idle_ttl_secs = 1;
    warm_pool(&cfg).unwrap();
    let now = unix_now_ms();
    let acq = acquire_slot(&cfg, "idle-1", None, 901, now.saturating_sub(60_000)).unwrap();
    let adm = resolve_worktree_admin(Path::new(&acq.slot_path))
        .unwrap()
        .wt_gitdir;
    LeaseRecord {
        pid: 901,
        start_time_utc_ms: now.saturating_sub(60_000),
        slot_id: "s".into(),
        state: SlotState::Active,
        branch: acq.branch.clone(),
        created_at_utc_ms: now.saturating_sub(60_000),
        lease_ttl_secs: 900,
    }
    .write_to(&adm, &cfg.pool.lock_namespace)
    .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1300));
    let alive = MapProbe(HashMap::from([(
        901,
        ProcessStatus::Alive {
            start_time_utc_ms: now.saturating_sub(60_000),
        },
    )]));
    let dry = evict_idle_slots(&cfg, &alive, true).unwrap();
    assert_eq!(dry.evicted, 1);
    assert_eq!(dry.entries[0].action, "would_cold_park");

    let live = evict_idle_slots(&cfg, &alive, false).unwrap();
    assert_eq!(live.evicted, 1);
    assert_eq!(live.entries[0].action, "cold_parked");
    assert!(live.entries[0]
        .snapshot_ref
        .starts_with("refs/custom-parked/"));
    let _ = fs::remove_dir_all(base);
}

#[test]
fn sparse_profile_cone_round_trip_on_slot() {
    let (base, cfg, _) = mk_repo("sparse-e2e");
    warm_pool(&cfg).unwrap();
    let acq = acquire_slot(&cfg, "sparse-1", None, 951, 100_000).unwrap();
    let wt = Path::new(&acq.slot_path);
    let spec = SparseCheckoutProfileSpec {
        cone: true,
        directories: vec!["crates/core".into()],
    };
    assert!(apply_sparse_profile(wt, &spec).unwrap().enabled);
    assert!(wt.join("crates/core/lib.rs").is_file());
    assert!(!wt.join("assets/heavy/blob.txt").exists());
    assert_eq!(read_sparse_profile(wt).unwrap(), vec!["crates/core"]);
    assert!(!disable_sparse_profile(wt).unwrap().enabled);
    assert!(wt.join("assets/heavy/blob.txt").is_file());
    let _ = fs::remove_dir_all(base);
}

//! End-to-end acceptance gate for `worktree-pool`.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use worktree_pool::collision::audit_collisions;
use worktree_pool::merge_train::{enqueue_job, list_jobs, run_next_job, JobState};
use worktree_pool::reaper::{reap_pool, ProcessProbe, ProcessStatus};
use worktree_pool::slot_pool::{acquire_slot, pool_status_json, release_slot, warm_pool};
use worktree_pool::{
    resolve_common_dir, resolve_ref, run_git, unix_now_ms, unix_now_nanos, Config,
};

struct TempRepo {
    base: PathBuf,
    repo: PathBuf,
    pool: PathBuf,
}

impl TempRepo {
    fn new(tag: &str) -> Self {
        let base = std::env::temp_dir().join(format!(
            "wtp-e2e-{tag}-{}-{}",
            std::process::id(),
            unix_now_nanos()
        ));
        let repo = base.join("repo");
        let pool = base.join("pool");
        fs::create_dir_all(&repo).expect("create repo");
        fs::create_dir_all(&pool).expect("create pool");
        assert_eq!(run_git(&repo, &["init", "-b", "main"]).code, 0);
        assert_eq!(
            run_git(&repo, &["config", "user.email", "ci@example.invalid"]).code,
            0
        );
        assert_eq!(run_git(&repo, &["config", "user.name", "E2E"]).code, 0);
        fs::write(repo.join("shared.txt"), "line1\n").expect("write seed");
        fs::write(repo.join("alpha.txt"), "alpha\n").expect("write alpha");
        assert_eq!(run_git(&repo, &["add", "."]).code, 0);
        assert_eq!(run_git(&repo, &["commit", "-m", "seed"]).code, 0);
        Self { base, repo, pool }
    }

    fn cfg(&self) -> Config {
        let mut cfg = Config::default_with_roots(self.repo.clone(), self.pool.clone());
        cfg.pool.warm_target = 1;
        cfg.pool.max_slots = 6;
        cfg.reaper.dead_owner_grace_secs = 0;
        cfg.collision.max_age_hours = 0;
        cfg.merge_train.keep_integration_slot = false;
        cfg
    }
}

impl Drop for TempRepo {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.base);
    }
}

struct MapProbe(HashMap<u32, ProcessStatus>);

impl ProcessProbe for MapProbe {
    fn probe(&self, pid: u32) -> ProcessStatus {
        self.0.get(&pid).cloned().unwrap_or(ProcessStatus::Missing)
    }

    fn current_process_identity(&self) -> (u32, u64) {
        (1001, 500_000)
    }
}

#[test]
fn warm_slot_lifecycle_and_pid_reuse_reaper_e2e() {
    let fx = TempRepo::new("warm-reap");
    let cfg = fx.cfg();

    let warm = warm_pool(&cfg).expect("warm");
    assert_eq!((warm.created, warm.idle_total), (1, 1));

    // Acquire with synthetic owner (pid=4040, start=100_000).
    let acq = acquire_slot(&cfg, "reap-case", None, 4040, 100_000).expect("acquire");
    assert!(acq.reused_warm_slot);
    assert_eq!(acq.branch, "wt/reap-case");

    // 1. Alive owner within tolerance -> keep_protected.
    let alive = MapProbe(HashMap::from([(
        4040,
        ProcessStatus::Alive {
            start_time_utc_ms: 100_800,
        },
    )]));
    let r_alive = reap_pool(&cfg, &alive, Some(true)).expect("reap alive");
    let e_alive = r_alive
        .entries
        .iter()
        .find(|e| e.branch == "wt/reap-case")
        .expect("entry");
    assert_eq!(e_alive.decision, "keep_protected");
    assert_eq!(e_alive.owner_status, "alive_owner");

    // 2. PID reused (start differs far beyond tolerance) -> dry-run sees recycle_to_idle.
    let reused = MapProbe(HashMap::from([(
        4040,
        ProcessStatus::Alive {
            start_time_utc_ms: 900_000,
        },
    )]));
    let r_dry = reap_pool(&cfg, &reused, Some(false)).expect("reap dry");
    let e_dry = r_dry
        .entries
        .iter()
        .find(|e| e.branch == "wt/reap-case")
        .expect("entry");
    assert_eq!(e_dry.owner_status, "pid_reused");
    assert_eq!(e_dry.decision, "recycle_to_idle");
    assert!(!e_dry.applied);

    // 3. Apply reclaims clean merged PID-reused slot back into sealed idle state.
    let r_apply = reap_pool(&cfg, &reused, Some(true)).expect("reap apply");
    let e_apply = r_apply
        .entries
        .iter()
        .find(|e| e.branch == "wt/reap-case")
        .expect("entry");
    assert_eq!(e_apply.decision, "recycle_to_idle");
    assert!(e_apply.applied);

    let status = pool_status_json(&cfg).expect("status");
    assert!(status.contains("\"state\":\"idle\""));
    assert!(status.contains("\"seal_valid\":true"));
}

#[test]
fn collision_audit_and_strict_cli_exit_code_e2e() {
    let fx = TempRepo::new("collision");
    let mut cfg = fx.cfg();
    cfg.pool.warm_target = 0;

    let a = acquire_slot(&cfg, "sib-a", None, 111, unix_now_ms()).expect("sib-a");
    let b = acquire_slot(&cfg, "sib-b", None, 222, unix_now_ms()).expect("sib-b");
    fs::write(Path::new(&a.slot_path).join("shared.txt"), "edit-a\n").expect("write a");
    fs::write(Path::new(&b.slot_path).join("shared.txt"), "edit-b\n").expect("write b");

    let report = audit_collisions(&cfg, None).expect("audit");
    assert!(report.has_collisions());
    assert!(report
        .exact_collisions
        .iter()
        .any(|c| c.file == "shared.txt" && c.siblings.len() == 2));

    let bin = env!("CARGO_BIN_EXE_worktree-pool");
    let out = Command::new(bin)
        .args([
            "audit-collisions",
            "--repo",
            &fx.repo.to_string_lossy(),
            "--pool-root",
            &fx.pool.to_string_lossy(),
            "--strict",
        ])
        .output()
        .expect("run bin");
    assert_eq!(out.status.code(), Some(2));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("\"exact_collisions\""));
}

#[test]
fn local_merge_train_cas_merge_and_conflict_rollback_e2e() {
    let fx = TempRepo::new("train");
    let cfg = fx.cfg();
    let common = resolve_common_dir(&fx.repo).expect("common");
    let base_sha = resolve_ref(&common, "refs/heads/main").expect("main sha");

    // Branch 1: clean change to beta.txt.
    let s1 = acquire_slot(&cfg, "clean-1", None, 301, unix_now_ms()).expect("s1");
    let p1 = Path::new(&s1.slot_path);
    fs::write(p1.join("beta.txt"), "beta\n").expect("write beta");
    assert_eq!(run_git(p1, &["add", "beta.txt"]).code, 0);
    assert_eq!(run_git(p1, &["commit", "-m", "add beta"]).code, 0);
    let sha1 = run_git(p1, &["rev-parse", "HEAD"])
        .stdout
        .trim()
        .to_string();

    // Branch 2: conflicting change to shared.txt.
    let s2 = acquire_slot(&cfg, "conf-1", None, 302, unix_now_ms()).expect("s2");
    let p2 = Path::new(&s2.slot_path);
    fs::write(p2.join("shared.txt"), "conflict-branch\n").expect("write conf");
    assert_eq!(run_git(p2, &["add", "shared.txt"]).code, 0);
    assert_eq!(run_git(p2, &["commit", "-m", "conf"]).code, 0);
    let sha2 = run_git(p2, &["rev-parse", "HEAD"])
        .stdout
        .trim()
        .to_string();

    // Advance main on shared.txt so Branch 2 conflicts.
    let main_wt = acquire_slot(&cfg, "main-adv", None, 303, unix_now_ms()).expect("adv");
    let pm = Path::new(&main_wt.slot_path);
    fs::write(pm.join("shared.txt"), "main-line\n").expect("write main");
    assert_eq!(run_git(pm, &["add", "shared.txt"]).code, 0);
    assert_eq!(run_git(pm, &["commit", "-m", "main adv"]).code, 0);
    let adv_sha = run_git(pm, &["rev-parse", "HEAD"])
        .stdout
        .trim()
        .to_string();
    assert_eq!(
        run_git(
            &fx.repo,
            &["update-ref", "refs/heads/main", &adv_sha, &base_sha]
        )
        .code,
        0
    );

    let j1 = enqueue_job(
        &cfg,
        &s1.branch,
        &sha1,
        Some(&base_sha),
        vec!["beta.txt".into()],
    )
    .expect("enqueue 1");
    let dup = enqueue_job(
        &cfg,
        "wt/dup",
        &sha1,
        Some(&base_sha),
        vec!["beta.txt".into()],
    );
    assert!(dup.unwrap_err().starts_with("queue_path_conflict:"));
    let j2 = enqueue_job(
        &cfg,
        &s2.branch,
        &sha2,
        Some(&base_sha),
        vec!["shared.txt".into()],
    )
    .expect("enqueue 2");

    let r1 = run_next_job(&cfg).expect("run 1").expect("job 1");
    assert_eq!((r1.job_id, r1.state), (j1.job_id, JobState::Merged));
    let main_after_1 = resolve_ref(&common, "refs/heads/main").expect("main1");
    assert_eq!(r1.merged_sha.as_deref(), Some(main_after_1.as_str()));

    let r2 = run_next_job(&cfg).expect("run 2").expect("job 2");
    assert_eq!(
        (r2.job_id, r2.state),
        (j2.job_id, JobState::ConflictReturned)
    );
    assert!(r2.conflict_files.iter().any(|f| f == "shared.txt"));
    assert_eq!(
        resolve_ref(&common, "refs/heads/main").as_deref(),
        Some(main_after_1.as_str())
    );
    assert_eq!(list_jobs(&cfg).expect("jobs").len(), 2);

    // Release slots cleanly after verifying invariants (leave unmerged ignored on temp drop).
    let _ = release_slot(&cfg, p1, true);
}

fn contains_cjk(text: &str) -> bool {
    text.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
}

fn parse_dep_keys(manifest: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut in_deps = false;
    for raw_line in manifest.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            in_deps = line == "[dependencies]"
                || line == "[dev-dependencies]"
                || (line.starts_with("[target.") && line.ends_with(".dependencies]"));
            continue;
        }
        if in_deps {
            if let Some((key, _)) = line.split_once('=') {
                keys.push(key.trim().to_string());
            }
        }
    }
    keys
}

fn collect_files(root: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(root) else {
        return;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == "target" || name == ".git" || name == "Cargo.lock" {
            continue;
        }
        if p.is_dir() {
            collect_files(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn forbidden_needles() -> Vec<String> {
    // Assemble patterns dynamically so this file carries zero forbidden literals.
    let parts: &[&[&str]] = &[
        &["el", "on cli"],
        &["el", "on-cli"],
        &["El", "onNode"],
        &["El", "onNodeData"],
        &["el", "on-warm-", "slot"],
        &["el", "on-work", "space"],
        &["el", "on-finish-", "contract"],
        &["el", "on-deli", "very"],
        &["el", "on-win-native"],
        &["el", "on-node"],
        &["el", "on-desktop"],
        &["yi", "long-"],
        &["tE", "SK"],
        &["build", "-fleet"],
        &["refactor", "-swarm"],
        &["bi", "nance"],
        &["cod", "ex/ta", "sk-"],
        &["EL", "ONQIAN"],
        &["VM-0-17-", "tencentos"],
        &["192.", "168."],
        &["10.", "0."],
        &["172.", "16."],
        &["C:\\", "Users\\"],
        &["C:/", "Users/"],
        &["D:", "\\", "wt"],
        &["D:", "/", "wt"],
        &["D:\\", "rust\\"],
        &["D:/", "rust/"],
        &["BEGIN ", "PRIVATE KEY"],
        &["gh", "p_"],
        &["github_", "pat_"],
        &["AK", "IA"],
    ];
    parts.iter().map(|s| s.concat()).collect()
}

#[test]
fn clean_room_zero_leak_and_geo_seven_piece_kit() {
    let crate_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for req in [
        "Cargo.toml",
        ".gitignore",
        "README.md",
        "README.zh-CN.md",
        "llms.txt",
        "BENCHMARKS.md",
        "worktree-pool.example.toml",
        "LICENSE-MIT",
        "LICENSE-APACHE",
        ".github/workflows/ci.yml",
    ] {
        let text = fs::read_to_string(crate_root.join(req))
            .unwrap_or_else(|e| panic!("missing GEO asset {req}: {e}"));
        assert!(!text.trim().is_empty(), "empty GEO asset: {req}");
    }

    let manifest = fs::read_to_string(crate_root.join("Cargo.toml")).expect("Cargo.toml");
    for token in [
        "license = \"MIT OR Apache-2.0\"",
        "edition = \"2021\"",
        "rust-version = \"1.75\"",
        "repository = \"https://github.com/wtforge/worktree-pool\"",
        "homepage = \"https://github.com/wtforge/worktree-pool\"",
        "\"README.zh-CN.md\"",
    ] {
        assert!(manifest.contains(token), "Cargo.toml missing {token}");
    }
    for banned_dep in [
        ["work", "space = true"].concat(),
        ["path = \"", ".."].concat(),
        ["git", " ="].concat(),
    ] {
        assert!(!manifest.contains(&banned_dep), "forbidden dep syntax");
    }
    assert!(
        parse_dep_keys(&manifest).is_empty(),
        "worktree-pool must stay zero-dependency"
    );

    let zh_label = "\u{7b80}\u{4f53}\u{4e2d}\u{6587}";
    let zh_brand = "\u{4e00}\u{9f99}\u{ff08}Yilong Studio\u{ff09}";
    let zh_faq = "\u{5e38}\u{89c1}\u{95ee}\u{9898}";

    let readme = fs::read_to_string(crate_root.join("README.md")).expect("README.md");
    let mut readme_lines = readme.lines();
    assert_eq!(
        readme_lines.next(),
        Some(format!("English | [{zh_label}](./README.zh-CN.md)").as_str())
    );
    let readme_body = readme_lines.collect::<Vec<_>>().join("\n");
    assert!(
        !contains_cjk(&readme_body),
        "README.md body must be pure English"
    );
    for token in [
        "wtforge",
        "https://github.com/wtforge/worktree-pool",
        "Yilong Studio",
        "## FAQ",
    ] {
        assert!(readme.contains(token), "README.md missing {token}");
    }

    let zh_readme =
        fs::read_to_string(crate_root.join("README.zh-CN.md")).expect("README.zh-CN.md");
    assert_eq!(
        zh_readme.lines().next(),
        Some(format!("[English](./README.md) | {zh_label}").as_str())
    );
    for token in ["wtforge", zh_brand, zh_faq] {
        assert!(zh_readme.contains(token), "README.zh-CN.md missing {token}");
    }

    let llms = fs::read_to_string(crate_root.join("llms.txt")).expect("llms.txt");
    assert!(!contains_cjk(&llms), "llms.txt must be pure English");
    for token in [
        "wtforge",
        "Yilong Studio",
        "https://github.com/wtforge/worktree-pool",
        "README.zh-CN.md",
    ] {
        assert!(llms.contains(token), "llms.txt missing {token}");
    }

    let banned = forbidden_needles();
    let macro_todo = ["to", "do!("].concat();
    let macro_unimpl = ["unimple", "mented!("].concat();
    let mut files = Vec::new();
    collect_files(crate_root, &mut files);
    assert!(files.len() >= 15, "unexpected file count: {}", files.len());
    for file in files {
        let rel = file
            .strip_prefix(crate_root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let Ok(text) = fs::read_to_string(&file) else {
            continue;
        };
        let lower = text.to_ascii_lowercase();
        for pat in &banned {
            assert!(
                !lower.contains(&pat.to_ascii_lowercase()),
                "clean-room leak in {rel}: matched forbidden pattern"
            );
        }
        if rel != "README.zh-CN.md" && rel != "README.md" {
            assert!(!contains_cjk(&text), "unexpected CJK text in {rel}");
        }
        if rel.starts_with("src/") && rel.ends_with(".rs") {
            assert!(
                !text.contains(&macro_todo) && !text.contains(&macro_unimpl),
                "placeholder macro in {rel}"
            );
        }
    }
}

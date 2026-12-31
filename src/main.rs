//! CLI entrypoint for `worktree-pool`.

use std::path::PathBuf;
use std::process::ExitCode;
use worktree_pool::cold_park::{
    cold_park_slot, evict_idle_slots, migrate_legacy_parked_records, restore_cold_parked_slot,
};
use worktree_pool::cold_park_contract::SparseCheckoutProfileSpec;
use worktree_pool::collision::audit_collisions;
use worktree_pool::merge_train::{enqueue_job, queue_json, run_next_job};
use worktree_pool::reaper::{reap_pool, OsProcessProbe, ProcessProbe};
use worktree_pool::slot_pool::{
    acquire_slot, check_global_capacity, heartbeat_slot, pool_status_json, release_slot, warm_pool,
};
use worktree_pool::sparse_profile::{
    apply_sparse_profile, disable_sparse_profile, read_sparse_profile,
};
use worktree_pool::{json_escape, json_str_array, resolve_common_dir, Config};

struct CliArgs {
    command: String,
    config_path: Option<PathBuf>,
    repo_root: Option<PathBuf>,
    pool_root: Option<PathBuf>,
    branch: Option<String>,
    slot_path: Option<PathBuf>,
    dest_path: Option<PathBuf>,
    exclude_path: Option<PathBuf>,
    session_id: Option<String>,
    sha: Option<String>,
    base_sha: Option<String>,
    pid: Option<u32>,
    start_ms: Option<u64>,
    lease_ttl_secs: Option<u64>,
    max_linked: Option<usize>,
    paths: Vec<String>,
    dirs: Vec<String>,
    apply_reap: Option<bool>,
    no_recycle: bool,
    keep_slot: bool,
    strict: bool,
}

fn print_help() {
    println!(
        "worktree-pool {}\n\
Usage: worktree-pool <command> [options]\n\n\
Commands:\n\
  config-check          Validate resolved TOML/CLI configuration and print JSON\n\
  warm                  Pre-warm detached clean sealed slots up to warm_target\n\
  acquire               Claim a warm slot onto a configured branch prefix\n\
  release               Verify clean/merged invariants and recycle or remove a slot\n\
  heartbeat             Renew an active slot lease for matching (pid, start_time_utc_ms)\n\
  park                  Cold-park a slot under parked_ref_prefix (atomic double-tree)\n\
  restore               Restore a cold-parked session into a target or idle warm slot\n\
  evict-idle            Cold-park and release active slots exceeding idle_ttl_secs\n\
  capacity-check        Report global linked worktree counts against hard limit\n\
  migrate-legacy-parked Anchor legacy empty snapshot_ref .v1 records under parked_ref_prefix\n\
  sparse-apply          Enable cone-mode git sparse-checkout for selected directories\n\
  sparse-status         Print active git sparse-checkout directories for a slot\n\
  sparse-disable        Disable git sparse-checkout on a slot\n\
  status                List registered pool slots and seal state as JSON\n\
  reap                  Evaluate stale locks with (pid, start_time_utc_ms)\n\
  audit-collisions      Scan active sibling worktrees for file and area overlaps\n\
  train-enqueue         Add a candidate branch/SHA to the local FIFO merge queue\n\
  train-status          Print local merge-train queue state as JSON\n\
  train-run             Integrate the next queued job with CAS git update-ref\n\n\
Options:\n\
  --config <path>       Load settings from a TOML file\n\
  --repo <path>         Override pool.repo_root\n\
  --pool-root <path>    Override pool.pool_root\n\
  --branch <name>       Branch suffix (acquire) or branch name (train-enqueue)\n\
  --slot <path>         Slot path for release, heartbeat, park, or sparse commands\n\
  --dest <path>         Optional destination path for acquire or restore\n\
  --session <id>        Session identifier for park or restore\n\
  --pid <u32>           Explicit owner PID for acquire, restore, or heartbeat\n\
  --start-ms <u64>      Explicit owner start_time_utc_ms for acquire, restore, or heartbeat\n\
  --lease-ttl <secs>    Optional new lease TTL seconds for heartbeat\n\
  --max-linked <n>      Override pool.global_max_linked_worktrees\n\
  --exclude <path>      Exclude a worktree path during audit-collisions\n\
  --sha <40-hex>        Candidate commit SHA for train-enqueue\n\
  --base <40-hex>       Expected base commit SHA for train-enqueue\n\
  --paths <a,b,c>       Comma-separated exclusive paths for train-enqueue\n\
  --dirs <a,b>          Comma-separated repo-relative directories for sparse-apply\n\
  --keep-slot           Keep slot directory parked in place instead of recycling\n\
  --strict              Exit with code 2 on collisions or exceeded capacity\n\
  --apply               Execute eligible reap, evict-idle, or migration writes\n\
  --dry-run             Force read-only evaluation\n\
  --no-recycle          Remove slot instead of recycling to idle on release\n\
  --help, -h            Show this help\n\
  --version, -V         Show version",
        env!("CARGO_PKG_VERSION")
    );
}

fn next_val(raw: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    raw.next()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn parse_csv(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn parse_num<T: std::str::FromStr>(raw: &str, flag: &str) -> Result<T, String> {
    raw.trim()
        .parse::<T>()
        .map_err(|_| format!("invalid numeric value for {flag}: {raw}"))
}

fn parse_args() -> Result<Option<CliArgs>, String> {
    let mut raw = std::env::args().skip(1);
    let Some(first) = raw.next() else {
        print_help();
        return Ok(None);
    };
    if matches!(first.as_str(), "--help" | "-h") {
        print_help();
        return Ok(None);
    }
    if matches!(first.as_str(), "--version" | "-V") {
        println!("worktree-pool {}", env!("CARGO_PKG_VERSION"));
        return Ok(None);
    }

    let mut args = CliArgs {
        command: first,
        config_path: None,
        repo_root: None,
        pool_root: None,
        branch: None,
        slot_path: None,
        dest_path: None,
        exclude_path: None,
        session_id: None,
        sha: None,
        base_sha: None,
        pid: None,
        start_ms: None,
        lease_ttl_secs: None,
        max_linked: None,
        paths: Vec::new(),
        dirs: Vec::new(),
        apply_reap: None,
        no_recycle: false,
        keep_slot: false,
        strict: false,
    };

    while let Some(arg) = raw.next() {
        match arg.as_str() {
            "--config" => args.config_path = Some(PathBuf::from(next_val(&mut raw, "--config")?)),
            "--repo" => args.repo_root = Some(PathBuf::from(next_val(&mut raw, "--repo")?)),
            "--pool-root" => {
                args.pool_root = Some(PathBuf::from(next_val(&mut raw, "--pool-root")?))
            }
            "--branch" => args.branch = Some(next_val(&mut raw, "--branch")?),
            "--slot" => args.slot_path = Some(PathBuf::from(next_val(&mut raw, "--slot")?)),
            "--dest" => args.dest_path = Some(PathBuf::from(next_val(&mut raw, "--dest")?)),
            "--session" => args.session_id = Some(next_val(&mut raw, "--session")?),
            "--exclude" => {
                args.exclude_path = Some(PathBuf::from(next_val(&mut raw, "--exclude")?))
            }
            "--sha" => args.sha = Some(next_val(&mut raw, "--sha")?),
            "--base" => args.base_sha = Some(next_val(&mut raw, "--base")?),
            "--pid" => args.pid = Some(parse_num(&next_val(&mut raw, "--pid")?, "--pid")?),
            "--start-ms" => {
                args.start_ms = Some(parse_num(&next_val(&mut raw, "--start-ms")?, "--start-ms")?)
            }
            "--lease-ttl" => {
                args.lease_ttl_secs = Some(parse_num(
                    &next_val(&mut raw, "--lease-ttl")?,
                    "--lease-ttl",
                )?)
            }
            "--max-linked" => {
                args.max_linked = Some(parse_num(
                    &next_val(&mut raw, "--max-linked")?,
                    "--max-linked",
                )?)
            }
            "--paths" => args.paths = parse_csv(&next_val(&mut raw, "--paths")?),
            "--dirs" => args.dirs = parse_csv(&next_val(&mut raw, "--dirs")?),
            "--apply" => args.apply_reap = Some(true),
            "--dry-run" => args.apply_reap = Some(false),
            "--no-recycle" => args.no_recycle = true,
            "--keep-slot" => args.keep_slot = true,
            "--strict" => args.strict = true,
            "--help" | "-h" => {
                print_help();
                return Ok(None);
            }
            other => return Err(format!("unknown option: {other}")),
        }
    }
    Ok(Some(args))
}

fn load_config(args: &CliArgs) -> Result<Config, String> {
    let mut cfg = match &args.config_path {
        Some(p) => Config::load_from_file(p)?,
        None => Config::default_with_roots(PathBuf::new(), PathBuf::new()),
    };
    if let Some(ref repo) = args.repo_root {
        cfg.pool.repo_root = repo.clone();
    }
    if let Some(ref pool) = args.pool_root {
        cfg.pool.pool_root = pool.clone();
    }
    if let Some(limit) = args.max_linked {
        cfg.pool.global_max_linked_worktrees = limit;
    }
    cfg.validate()?;
    Ok(cfg)
}

fn resolve_owner(args: &CliArgs, probe: &dyn ProcessProbe) -> (u32, u64) {
    let (cur_pid, cur_start) = probe.current_process_identity();
    (
        args.pid.unwrap_or(cur_pid),
        args.start_ms.unwrap_or(cur_start),
    )
}

fn run() -> Result<u8, String> {
    let Some(args) = parse_args()? else {
        return Ok(0);
    };
    let cfg = load_config(&args)?;
    let probe = OsProcessProbe;

    match args.command.as_str() {
        "config-check" => {
            println!("{{\"ok\":true,\"config\":{}}}", cfg.to_json());
        }
        "warm" => {
            println!("{}", warm_pool(&cfg)?.to_json());
        }
        "acquire" => {
            let suffix = args
                .branch
                .as_deref()
                .ok_or("acquire requires --branch <suffix>")?;
            let (pid, start_ms) = resolve_owner(&args, &probe);
            let report = acquire_slot(&cfg, suffix, args.dest_path.as_deref(), pid, start_ms)?;
            println!("{}", report.to_json());
        }
        "release" => {
            let slot = args
                .slot_path
                .as_deref()
                .ok_or("release requires --slot <path>")?;
            println!("{}", release_slot(&cfg, slot, !args.no_recycle)?.to_json());
        }
        "heartbeat" => {
            let slot = args
                .slot_path
                .as_deref()
                .ok_or("heartbeat requires --slot <path>")?;
            let (pid, start_ms) = resolve_owner(&args, &probe);
            let rec = heartbeat_slot(&cfg, slot, pid, start_ms, args.lease_ttl_secs)?;
            println!(
                "{{\"ok\":true,\"slot_id\":\"{}\",\"pid\":{},\"start_time_utc_ms\":{},\"lease_ttl_secs\":{},\"created_at_utc_ms\":{}}}",
                json_escape(&rec.slot_id),
                rec.pid,
                rec.start_time_utc_ms,
                rec.lease_ttl_secs,
                rec.created_at_utc_ms
            );
        }
        "park" => {
            let slot = args
                .slot_path
                .as_deref()
                .ok_or("park requires --slot <path>")?;
            let sid = args
                .session_id
                .as_deref()
                .ok_or("park requires --session <id>")?;
            println!(
                "{}",
                cold_park_slot(&cfg, slot, sid, !args.keep_slot)?.to_json()
            );
        }
        "restore" => {
            let sid = args
                .session_id
                .as_deref()
                .ok_or("restore requires --session <id>")?;
            let (pid, start_ms) = resolve_owner(&args, &probe);
            let out =
                restore_cold_parked_slot(&cfg, sid, args.dest_path.as_deref(), pid, start_ms)?;
            println!("{}", out.to_json());
        }
        "evict-idle" => {
            let dry = match args.apply_reap {
                Some(true) => false,
                Some(false) => true,
                None => cfg.reaper.dry_run_default,
            };
            println!("{}", evict_idle_slots(&cfg, &probe, dry)?.to_json());
        }
        "capacity-check" => {
            let common = resolve_common_dir(&cfg.pool.repo_root)?;
            let snap = check_global_capacity(&cfg, &common);
            println!("{}", snap.to_json());
            if args.strict && snap.exceeded {
                return Ok(2);
            }
        }
        "migrate-legacy-parked" => {
            let dry = !matches!(args.apply_reap, Some(true));
            println!("{}", migrate_legacy_parked_records(&cfg, dry)?.to_json());
        }
        "sparse-apply" => {
            let slot = args
                .slot_path
                .as_deref()
                .ok_or("sparse-apply requires --slot <path>")?;
            let spec = SparseCheckoutProfileSpec {
                cone: true,
                directories: args.dirs.clone(),
            };
            println!("{}", apply_sparse_profile(slot, &spec)?.to_json());
        }
        "sparse-status" => {
            let slot = args
                .slot_path
                .as_deref()
                .ok_or("sparse-status requires --slot <path>")?;
            let dirs = match read_sparse_profile(slot) {
                Ok(d) => d,
                Err(e) if e.to_ascii_lowercase().contains("not sparse") => Vec::new(),
                Err(e) => return Err(e),
            };
            println!(
                "{{\"ok\":true,\"enabled\":{},\"directories\":{}}}",
                !dirs.is_empty(),
                json_str_array(&dirs)
            );
        }
        "sparse-disable" => {
            let slot = args
                .slot_path
                .as_deref()
                .ok_or("sparse-disable requires --slot <path>")?;
            println!("{}", disable_sparse_profile(slot)?.to_json());
        }
        "status" => {
            println!("{}", pool_status_json(&cfg)?);
        }
        "reap" => {
            println!("{}", reap_pool(&cfg, &probe, args.apply_reap)?.to_json());
        }
        "audit-collisions" => {
            let report = audit_collisions(&cfg, args.exclude_path.as_deref())?;
            println!("{}", report.to_json());
            if args.strict && report.has_collisions() {
                return Ok(2);
            }
        }
        "train-enqueue" => {
            let branch = args
                .branch
                .as_deref()
                .ok_or("train-enqueue requires --branch <name>")?;
            let sha = args
                .sha
                .as_deref()
                .ok_or("train-enqueue requires --sha <40-hex>")?;
            let job = enqueue_job(&cfg, branch, sha, args.base_sha.as_deref(), args.paths)?;
            println!("{{\"ok\":true,\"job\":{}}}", job.to_json());
        }
        "train-status" => {
            println!("{}", queue_json(&cfg)?);
        }
        "train-run" => match run_next_job(&cfg)? {
            Some(job) => println!("{{\"ok\":true,\"job\":{}}}", job.to_json()),
            None => println!("{{\"ok\":true,\"job\":null}}"),
        },
        other => return Err(format!("unknown command: {other}")),
    }
    Ok(0)
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code),
        Err(err) => {
            eprintln!("{{\"ok\":false,\"error\":\"{}\"}}", json_escape(&err));
            ExitCode::FAILURE
        }
    }
}

//! CLI entrypoint for `worktree-pool`.

use std::path::PathBuf;
use std::process::ExitCode;
use worktree_pool::collision::audit_collisions;
use worktree_pool::merge_train::{enqueue_job, queue_json, run_next_job};
use worktree_pool::reaper::{reap_pool, OsProcessProbe, ProcessProbe};
use worktree_pool::slot_pool::{acquire_slot, pool_status_json, release_slot, warm_pool};
use worktree_pool::Config;

struct CliArgs {
    command: String,
    config_path: Option<PathBuf>,
    repo_root: Option<PathBuf>,
    pool_root: Option<PathBuf>,
    branch: Option<String>,
    slot_path: Option<PathBuf>,
    dest_path: Option<PathBuf>,
    exclude_path: Option<PathBuf>,
    sha: Option<String>,
    base_sha: Option<String>,
    paths: Vec<String>,
    apply_reap: Option<bool>,
    no_recycle: bool,
    strict: bool,
}

fn print_help() {
    println!(
        "worktree-pool {}\n\
Usage: worktree-pool <command> [options]\n\n\
Commands:\n\
  config-check      Validate resolved TOML/CLI configuration and print JSON\n\
  warm              Pre-warm detached clean sealed slots up to warm_target\n\
  acquire           Claim a warm slot onto a configured branch prefix\n\
  release           Verify clean/merged invariants and recycle or remove a slot\n\
  status            List registered pool slots and seal state as JSON\n\
  reap              Evaluate stale locks with (pid, start_time_utc_ms)\n\
  audit-collisions  Scan active sibling worktrees for file and area overlaps\n\
  train-enqueue     Add a candidate branch/SHA to the local FIFO merge queue\n\
  train-status      Print local merge-train queue state as JSON\n\
  train-run         Integrate the next queued job with CAS git update-ref\n\n\
Options:\n\
  --config <path>      Load settings from a TOML file\n\
  --repo <path>        Override pool.repo_root\n\
  --pool-root <path>   Override pool.pool_root\n\
  --branch <name>      Branch suffix (acquire) or branch name (train-enqueue)\n\
  --slot <path>        Slot path for release\n\
  --dest <path>        Optional destination path when acquiring a warm slot\n\
  --exclude <path>     Exclude a worktree path during audit-collisions\n\
  --sha <40-hex>       Candidate commit SHA for train-enqueue\n\
  --base <40-hex>      Expected base commit SHA for train-enqueue\n\
  --paths <a,b,c>      Comma-separated exclusive paths for train-enqueue\n\
  --strict             Exit with code 2 when audit-collisions finds overlaps\n\
  --apply              Execute eligible reap actions (overrides dry_run_default)\n\
  --dry-run            Force read-only reap evaluation\n\
  --no-recycle         Remove slot instead of recycling to idle on release\n\
  --help, -h           Show this help\n\
  --version, -V        Show version",
        env!("CARGO_PKG_VERSION")
    );
}

fn next_val(raw: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    raw.next()
        .ok_or_else(|| format!("missing value for {flag}"))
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
        sha: None,
        base_sha: None,
        paths: Vec::new(),
        apply_reap: None,
        no_recycle: false,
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
            "--exclude" => {
                args.exclude_path = Some(PathBuf::from(next_val(&mut raw, "--exclude")?))
            }
            "--sha" => args.sha = Some(next_val(&mut raw, "--sha")?),
            "--base" => args.base_sha = Some(next_val(&mut raw, "--base")?),
            "--paths" => {
                let raw_list = next_val(&mut raw, "--paths")?;
                args.paths = raw_list
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .collect();
            }
            "--apply" => args.apply_reap = Some(true),
            "--dry-run" => args.apply_reap = Some(false),
            "--no-recycle" => args.no_recycle = true,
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
    cfg.validate()?;
    Ok(cfg)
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
            let (pid, start_ms) = probe.current_process_identity();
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
            eprintln!(
                "{{\"ok\":false,\"error\":\"{}\"}}",
                worktree_pool::json_escape(&err)
            );
            ExitCode::FAILURE
        }
    }
}

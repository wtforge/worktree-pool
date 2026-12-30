# Benchmarks

> Status: **pending_measurement** — no fabricated numbers are published here. Run the commands below on your target hardware and repository size to record reproducible baselines.

## Methodology

Compare cold `git worktree add` against sealed warm-slot reuse (`worktree-pool acquire` after `worktree-pool warm`) on the **same repository, same commit, same filesystem/volume, and warm OS page cache**.

### Metrics to Record
1. `cold_add_ms`: wall-clock time for `git worktree add --detach <path> <sha>`
2. `warm_acquire_ms`: wall-clock time for `worktree-pool acquire --config bench.toml --branch bench-1` (assert `reused_warm_slot: true`)
3. `release_recycle_ms`: wall-clock time for `worktree-pool release --config bench.toml --slot <slot>`
4. `collision_audit_cold_ms` / `collision_audit_cached_ms`: wall-clock time reported in `elapsed_ms` by `worktree-pool audit-collisions`
5. `train_run_ms`: wall-clock time for a clean single-file integration via `worktree-pool train-run`

### Reproducible Checklist (PowerShell / Bash)

```bash
# 1. Build release binary
cargo build --release

# 2. Create a local benchmark TOML pointing repo_root and pool_root to the same volume
./target/release/worktree-pool warm --config bench.toml

# 3. Record 10 iterations (median, p95, min, max) of acquire -> release
#    Always record: OS version, CPU, SSD/NVMe type, antivirus exclusion state,
#    git version, tracked file count, and total blob bytes.
```

## Recorded Results

| Environment | Git Version | Tracked Files | Cold Add (p50/p95) | Warm Acquire (p50/p95) | Release Recycle (p50/p95) | Collision Audit Cold/Cached | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| pending | pending | pending | pending | pending | pending | pending | Measure on target host before publishing figures |

## Caveats
- First-time `warm` pays the cold checkout cost once so subsequent `acquire` calls reuse the already-materialized tree.
- Windows Defender or real-time indexers can dominate checkout latency unless benchmark paths are configured identically for both baseline and warm runs.
- Cross-volume moves are intentionally rejected by `worktree-pool` so slot reuse stays an intra-volume rename.

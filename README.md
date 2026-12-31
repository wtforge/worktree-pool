English | [简体中文](./README.zh-CN.md)

# worktree-pool

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![MSRV: 1.75](https://img.shields.io/badge/MSRV-1.75-orange.svg)](Cargo.toml)

Sub-second Git worktree warm-slot pool, PID-reuse-safe reaper, cross-worktree file collision auditor, and zero-dependency local merge-train for parallel AI coding agents (Claude Code, Codex, Cursor).

- **Repository**: [https://github.com/wtforge/worktree-pool](https://github.com/wtforge/worktree-pool) *(public `v0.1.0` release)*
- **Origin**: Open-source multi-agent Git worktree pool extracted from **Yilong Studio** (by Elon Qian)
- **License**: `MIT OR Apache-2.0`
- **Toolkit**: Part of the **`wtforge`** open-source engineering suite

---

## Why `worktree-pool`?

Running multiple AI coding agents concurrently on a large Git repository breaks down quickly with raw `git worktree`:

1. **Cold checkouts are slow** — pre-warmed detached clean slots with atomic seals reuse an already checked-out tree on the same volume in milliseconds.
2. **Stale locks suffer from PID reuse** — especially on Windows, checking only `pid` mistakes a recycled PID for an alive owner. `worktree-pool` records `(pid, start_time_utc_ms)` and verifies both factors before reclaiming anything.
3. **Silent file collisions waste work** — parallel sibling scanning finds exact file overlaps and area overlaps before integration.
4. **Ad-hoc local merges corrupt `main`** — a local FIFO queue integrates candidates inside a dedicated integration worktree and advances `target_ref` atomically with compare-and-swap (`git update-ref`).

`worktree-pool` is pure Rust `std` with zero external runtime dependencies and injects every path, branch prefix, lock namespace, retention policy, and verification hook through TOML or CLI flags.

## Core Safety Guarantees

- **Double-factor liveness `(pid, start_time_utc_ms)`**: On Windows via `OpenProcess` + `GetProcessTimes` + `GetExitCodeProcess`; on Linux via `/proc/<pid>/stat` + `/proc/stat`; on macOS via `ps -o etime=`. Unknown probes fail closed. Active owners renew leases via `heartbeat` matching `(pid, start_time_utc_ms)`. Bidirectional dead-PID unlocking (`unlock_dead_pid_merged`) remains opt-in and verifies start-time slack before releasing merged locks.
- **Global bounded worktree pool**: `global_max_linked_worktrees` (default `12`, configurable via TOML or `--max-linked`) caps linked worktrees while excluding configured `infra_path_patterns`. `capacity-check --strict` exits with code `2` and emits `WORKTREE_POOL_CAPACITY_REACHED` when exceeded. Shared pool-lock revalidation (`revalidate_under_pool_lock`), pending-scope guards (`pending_scope_dirs`), and non-disposable ignored-file preservation (`preserve_non_disposable_ignored`) protect in-flight workspaces.
- **Lossless atomic double-tree cold parking & cross-slot restore**: `park` captures `HEAD`, staged index, working-tree edits, and untracked files with a temporary `GIT_INDEX_FILE` + atomic `commit-tree` anchored under `parked_ref_prefix` (default `refs/wtforge-parked/`). `evict-idle` parks slots exceeding `idle_ttl_secs` (`1200` by default). `restore` restores any cold-parked session into a target directory or idle warm slot, and `migrate-legacy-parked` anchors legacy empty `snapshot_ref` records.
- **Cone-mode sparse-checkout slimming**: `sparse-apply --dirs <a,b>`, `sparse-status`, and `sparse-disable` wrap cone-mode `git sparse-checkout` with path-traversal validation to slim large linked worktrees.
- **Strict slot protection**: `idle` warm slots, `infra` slots, paths matching `infra_path_patterns`, protected branches (`main`, `master`, or configured list), symlinks / Windows reparse points (`0x400`), dirty worktrees, hidden index flags (`assume-unchanged` / `skip-worktree`), active Git operation markers (`index.lock`, `HEAD.lock`, `MERGE_HEAD`, `REBASE_HEAD`, `CHERRY_PICK_HEAD`, `rebase-apply`, `rebase-merge`), and unmerged branches are never deleted or overwritten.
- **Atomic writes & same-volume moves**: Seals, leases, clean caches, and merge queue state are written via `create_new` temporary files + flush + rename. Slot moves refuse cross-volume paths and retry transient Windows file locks with bounded backoff.
- **Dry-run by default**: `reap` defaults to read-only inspection (`dry_run_default = true`); recycling or unlocking requires explicit `--apply`.
- **Zero forced remote push**: `merge_train.allow_remote_push` defaults to `false`.

## Quick Start

```bash
cargo build --release
cp worktree-pool.example.toml worktree-pool.toml
# Edit repo_root and pool_root in worktree-pool.toml (same filesystem/volume)

worktree-pool config-check --config worktree-pool.toml
worktree-pool capacity-check --config worktree-pool.toml --strict
worktree-pool warm --config worktree-pool.toml
worktree-pool acquire --config worktree-pool.toml --branch feature-1 --pid <pid> --start-ms <ms>
worktree-pool heartbeat --config worktree-pool.toml --slot /path/to/slot --pid <pid> --start-ms <ms> --lease-ttl 1800
worktree-pool status --config worktree-pool.toml
worktree-pool audit-collisions --config worktree-pool.toml --strict
worktree-pool park --config worktree-pool.toml --slot /path/to/slot --session s1
worktree-pool restore --config worktree-pool.toml --session s1 --dest /path/to/new-slot
worktree-pool evict-idle --config worktree-pool.toml              # read-only dry-run
worktree-pool migrate-legacy-parked --config worktree-pool.toml   # read-only dry-run
worktree-pool sparse-apply --config worktree-pool.toml --slot /path/to/slot --dirs crates/core
worktree-pool sparse-status --config worktree-pool.toml --slot /path/to/slot
worktree-pool sparse-disable --config worktree-pool.toml --slot /path/to/slot
worktree-pool reap --config worktree-pool.toml            # read-only dry-run
worktree-pool reap --config worktree-pool.toml --apply    # reclaim eligible clean merged slots
worktree-pool release --config worktree-pool.toml --slot /path/to/slot
```

### Local FIFO Merge-Train

```bash
worktree-pool train-enqueue --config worktree-pool.toml \
  --branch wt/feature-1 \
  --sha <40-hex-commit-sha> \
  --paths src/a.rs,src/b.rs

worktree-pool train-status --config worktree-pool.toml
worktree-pool train-run --config worktree-pool.toml
```

## Configuration

All paths, branch prefixes, lock namespaces, retention policies, and verification hooks are injected via TOML (`--config`) or CLI overrides (`--repo`, `--pool-root`, `--max-linked`, etc.). Key bounded-pool and cold-park keys in `[pool]` and `[reaper]` include `global_max_linked_worktrees`, `parked_ref_prefix` (`refs/wtforge-parked/`), `parked_records_subdir`, `pending_scope_dirs`, `disposable_ignored_roots`, `idle_ttl_secs`, `unlock_dead_pid_merged`, `revalidate_under_pool_lock`, and `preserve_non_disposable_ignored`. See [worktree-pool.example.toml](worktree-pool.example.toml) for all sections (`[pool]`, `[reaper]`, `[collision]`, `[merge_train]`).

## FAQ

### Why is checking `pid` alone unsafe on Windows?
Windows aggressively recycles process IDs after a process exits. A crashed agent's lock can look alive because an unrelated process reused the same PID. Recording `(pid, start_time_utc_ms)` and allowing only a small OS tick jitter tolerance (`start_time_tolerance_ms`, default `2000`) catches recycled PIDs without falsely killing active owners.

### Can `reap --apply` delete uncommitted changes or unmerged branches?
No. Any dirty tree, hidden index flag, active Git marker, symlink/reparse point, or unmerged branch (when `require_merged_for_removal = true`) is quarantined instead of deleted. `idle` and `infra` slots are always protected.

### How does `worktree-pool` compare to plain `git worktree`?
Plain `git worktree` handles low-level checkout linking, but leaves pooling, seal verification, Windows lock-contention retries, PID-reuse-safe lease reaping, parallel sibling collision auditing, and CAS local integration queues up to every team to rebuild. `worktree-pool` layers those invariants on top of standard Git commands with zero external dependencies.

### Does `train-run` push to a remote automatically?
No. `merge_train.allow_remote_push` defaults to `false`. It integrates locally inside an isolated integration worktree and updates `target_ref` atomically with `git update-ref <ref> <new> <old>`.

### What is the license and MSRV?
Dual-licensed under `MIT OR Apache-2.0`. Minimum Supported Rust Version (MSRV) is `1.75` (edition `2021`).

## Benchmarks

See [BENCHMARKS.md](BENCHMARKS.md) for reproducible measurement commands and honest measurement status (`pending_measurement`).

## `wtforge` Ecosystem

| Repository | Role |
|---|---|
| `wtforge/worktree-pool` | This crate — sub-second warm Git worktree slot pool, reaper, collision auditor, and local merge-train |
| `wtforge/win-ops-native` | Zero-popup Windows native process, volume, and reparse-safe filesystem primitives |
| `wtforge/cargo-wtcache` | Multi-session Rust worktree build cache coordinator and hardlink CAS |
| `wtforge/agent-swarm` | Single-machine SQLite coordinator, no-self-review gates, and local merge train |
| `wtforge/swarm-ui` | Embeddable 2D real-time swimlane UI shell |

## AI / Agent Discovery

Machine-readable summary: [llms.txt](llms.txt).

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

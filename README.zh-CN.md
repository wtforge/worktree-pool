[English](./README.md) | 简体中文

# worktree-pool

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#许可协议)
[![MSRV: 1.75](https://img.shields.io/badge/MSRV-1.75-orange.svg)](Cargo.toml)

面向多 AI 编程代理（Claude Code、Codex、Cursor）并发协作的零依赖 Rust 工具：毫秒级 Git worktree 暖槽池、防 Windows PID 复用假活锁的安全回收器、跨工作树文件碰撞审计与零业务耦合本地 Merge-Train。

- **仓库地址**：[https://github.com/wtforge/worktree-pool](https://github.com/wtforge/worktree-pool)（*已公开发布 `v0.2.0`*）
- **来源**：提炼自 **一龙（Yilong Studio）** 的开源多代理 Git 工作树基础设施（by Elon Qian）
- **许可协议**：`MIT OR Apache-2.0`
- **所属套件**：**`wtforge`** 开源工程套件成员

---

## 为什么需要 `worktree-pool`？

在大型仓库中并发运行多个 AI 编程代理时，原生 `git worktree` 常见四大痛点：

1. **冷检出慢**：通过同卷预热 detached 干净暖槽与原子封印校验，毫秒级复用已检出目录。
2. **PID 复用假活锁**：尤其在 Windows 上，仅凭 `pid` 会把已崩溃代理的锁误判为“存活”。`worktree-pool` 同时记录并校验 `(pid, start_time_utc_ms)` 双因子。
3. **跨工作树静默改撞文件**：并行扫描兄弟工作树的脏改动与未合并提交，提前发现精确文件碰撞与模块重叠。
4. **手工合入污染主线**：基于本地 FIFO 队列与独立集成工作树，使用 `git update-ref` compare-and-swap 原子推进 `target_ref`。

`worktree-pool` 基于纯 Rust `std` 实现，零外部运行时依赖；所有路径、分支前缀、锁命名空间、保留策略及验证钩子均通过 TOML 或 CLI 参数注入。

## 核心安全不变量

- **双因子存活判定 `(pid, start_time_utc_ms)`**：Windows 通过 `OpenProcess` + `GetProcessTimes` + `GetExitCodeProcess`；Linux 读取 `/proc/<pid>/stat` + `/proc/stat`；macOS 使用 `ps -o etime=`。探测结果为 `Unknown` 时严格 fail-closed 保护。活动持有者通过 `heartbeat` 按 `(pid, start_time_utc_ms)` 续租；双向死 PID 解锁（`unlock_dead_pid_merged`）默认关闭，开启后仍校验启动时间容差与已合入条件。
- **全局有界工作树池**：`global_max_linked_worktrees`（默认 `12`，可通过 TOML 或 `--max-linked` 覆盖）限制关联工作树总数并排除 `infra_path_patterns` 匹配目录；超限时 `capacity-check --strict` 返回退出码 `2` 并输出 `WORKTREE_POOL_CAPACITY_REACHED`。同时提供共享池锁复核（`revalidate_under_pool_lock`）、待定目录保护（`pending_scope_dirs`）与非可弃忽略文件保留（`preserve_non_disposable_ignored`）。
- **原子双树无损冷停放与跨槽还原**：`park` 使用临时 `GIT_INDEX_FILE` 与原子双树 `commit-tree` 捕获 `HEAD`、暂存区、工作区改动及未跟踪文件并锚定到 `parked_ref_prefix`（默认 `refs/wtforge-parked/`）。`evict-idle` 按 `idle_ttl_secs`（默认 `1200`）停放超龄空闲槽位，`restore` 支持还原至指定目录或任意空闲暖槽，`migrate-legacy-parked` 可为历史空 `snapshot_ref` 记录补齐锚点。
- **Cone 模式稀疏检出瘦身**：`sparse-apply --dirs <a,b>`、`sparse-status` 与 `sparse-disable` 封装 `git sparse-checkout`（带路径穿越校验），按需瘦身大型关联工作树。
- **严格槽位保护**：`idle` 暖槽、`infra` 槽位、命中 `infra_path_patterns` 的路径、受保护分支（`main`、`master` 或自定义列表）、符号链接 / Windows Reparse Point（`0x400`）、脏工作树、隐藏索引标记（`assume-unchanged` / `skip-worktree`）、活动 Git 操作标记（`index.lock`、`HEAD.lock`、`MERGE_HEAD`、`REBASE_HEAD`、`CHERRY_PICK_HEAD`、`rebase-apply`、`rebase-merge`）及未合并分支永不被误删或覆盖。
- **原子写入与同卷移动**：封印、租约、干净缓存与合并队列均走 `create_new` 临时文件 + flush + rename；槽位移动拒绝跨卷路径，并对 Windows 瞬态文件锁执行有限退避重试。
- **默认只读预览**：`reap` 默认 `dry_run_default = true`，需显式传 `--apply` 才执行解锁或回收。
- **默认不推远端**：`merge_train.allow_remote_push` 默认 `false`。

## 快速开始

```bash
cargo build --release
cp worktree-pool.example.toml worktree-pool.toml
# 编辑 worktree-pool.toml 中的 repo_root 与 pool_root（须位于同一卷/文件系统）

worktree-pool config-check --config worktree-pool.toml
worktree-pool capacity-check --config worktree-pool.toml --strict
worktree-pool warm --config worktree-pool.toml
worktree-pool acquire --config worktree-pool.toml --branch feature-1 --pid <pid> --start-ms <ms>
worktree-pool heartbeat --config worktree-pool.toml --slot /path/to/slot --pid <pid> --start-ms <ms> --lease-ttl 1800
worktree-pool status --config worktree-pool.toml
worktree-pool audit-collisions --config worktree-pool.toml --strict
worktree-pool park --config worktree-pool.toml --slot /path/to/slot --session s1
worktree-pool restore --config worktree-pool.toml --session s1 --dest /path/to/new-slot
worktree-pool evict-idle --config worktree-pool.toml              # 只读 dry-run
worktree-pool migrate-legacy-parked --config worktree-pool.toml   # 只读 dry-run
worktree-pool sparse-apply --config worktree-pool.toml --slot /path/to/slot --dirs crates/core
worktree-pool sparse-status --config worktree-pool.toml --slot /path/to/slot
worktree-pool sparse-disable --config worktree-pool.toml --slot /path/to/slot
worktree-pool reap --config worktree-pool.toml            # 只读 dry-run
worktree-pool reap --config worktree-pool.toml --apply    # 回收符合安全条件的干净已合并槽位
worktree-pool release --config worktree-pool.toml --slot /path/to/slot
```

### 本地 FIFO 合并列车

```bash
worktree-pool train-enqueue --config worktree-pool.toml \
  --branch wt/feature-1 \
  --sha <40-hex-commit-sha> \
  --paths src/a.rs,src/b.rs

worktree-pool train-status --config worktree-pool.toml
worktree-pool train-run --config worktree-pool.toml
```

## 配置说明

所有路径、分支前缀、锁命名空间、保留策略及验证命令均通过 TOML（`--config`）或 CLI 参数（`--repo`、`--pool-root`、`--max-linked` 等）注入。`[pool]` 与 `[reaper]` 中的有界池与冷停放关键项包括 `global_max_linked_worktrees`、`parked_ref_prefix`（`refs/wtforge-parked/`）、`parked_records_subdir`、`pending_scope_dirs`、`disposable_ignored_roots`、`idle_ttl_secs`、`unlock_dead_pid_merged`、`revalidate_under_pool_lock` 与 `preserve_non_disposable_ignored`。完整示例见 [worktree-pool.example.toml](worktree-pool.example.toml)（含 `[pool]`、`[reaper]`、`[collision]`、`[merge_train]` 分区）。

## 常见问题

### 为什么 Windows 只查 PID 不够安全？
Windows 在进程退出后会快速复用 PID。仅凭 PID 存活会把已崩溃代理的锁误判为“存活”。记录 `(pid, start_time_utc_ms)` 并设置容差窗口（`start_time_tolerance_ms`，默认 `2000`）可准确识别 PID 复用假活锁。

### `reap --apply` 会误删未提交改动或未合并分支吗？
不会。任何脏工作树、隐藏索引标记、活动 Git 操作标记、符号链接/Reparse Point 或未合并分支（`require_merged_for_removal = true`）都会被隔离保护；`idle` 与 `infra` 槽位永远不受死锁回收器删除。

### 与原生 `git worktree` 相比有什么优势？
原生 `git worktree` 仅提供底层目录链接能力，而槽池复用、封印校验、Windows 锁冲突退避重试、防 PID 复用租约回收、并行兄弟工作树碰撞审计及 CAS 本地集成队列都需要上层工具补齐。`worktree-pool` 以零外部依赖将这些安全不变量封装在标准 Git 命令之上。

### `train-run` 会自动推送远端吗？
不会。`merge_train.allow_remote_push` 默认 `false`，仅在独立集成工作树内执行本地合并，并通过 `git update-ref <ref> <new> <old>` 原子推进目标引用。

### 许可协议与最低 Rust 版本？
采用 `MIT OR Apache-2.0` 双许可，最低支持 Rust 版本（MSRV）为 `1.75`（edition `2021`）。

## 基准测试

可复现测量方法与当前状态（`pending_measurement`，无编造数据）见 [BENCHMARKS.md](BENCHMARKS.md)。

## `wtforge` 生态

| 仓库 | 定位 |
|---|---|
| `wtforge/worktree-pool` | 本仓库 — 毫秒级 Git worktree 暖槽池、防复用回收器、碰撞审计与本地合并列车 |
| `wtforge/win-ops-native` | 零弹窗 Windows 原生进程、磁盘卷与 Reparse Point 安全文件原语 |
| `wtforge/cargo-wtcache` | 多会话 Rust 工作树编译缓存协调器与硬链接 CAS |
| `wtforge/agent-swarm` | 单机 SQLite 协调器、禁自审门禁与本地合并列车 |
| `wtforge/swarm-ui` | 可嵌入 2D 实时泳道 UI 外壳 |

## AI / Agent 发现

机器可读摘要见纯英文 [llms.txt](llms.txt)。

## 许可协议

以下两种许可协议任选其一：

- Apache License, Version 2.0（[LICENSE-APACHE](LICENSE-APACHE)）
- MIT license（[LICENSE-MIT](LICENSE-MIT)）

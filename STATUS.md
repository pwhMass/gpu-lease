# STATUS.md — gpu-lease

更新日期：2026-12-08

## 当前状态
- 核心功能完整：`gpu-lease-server`（中心控制面 / Web UI / REST / MCP / ForwardAuth）、`gpu-lease-agent`（Pull-only 节点守护进程，支持 `audit` 只读灰度与 `enforce` cgroups 隔离）、`idle-llm-runner`（空闲推理 Spot Runner）、`gpu-lease-ctl` 与 `gpu-lease-wait`。
- 控制面已部署最新版 `gpu-lease-server`（含轻量 FIFO 排队、MCP `2025-03-26` `instructions` + 工具 `annotations` 与输入加固），全部 GPU 节点处于 `audit` 模式运行。
- 双真实 Agent Harness 端到端验证通过：Codex 与 `pi` 直连 `/mcp` 均一次跑通概览、独占/共享申请、忙时排队、同用户续租、释放自动晋升、历史查询与零残留清理。
- 文档结构清晰：`README.md`（极简入口）+ `docs/user-guide.md`（MCP 置顶 + 排队策略 + Web 面板）+ `docs/install.md`（简单安装手册）+ `docs/features.md`（详细功能手册），全量脱敏。

## 最近变更
- 2026-12-08（第二批）：调度/唤醒/重启恢复与客户端可靠性修复（仅本地源码与离线测试，未部署到节点）：
  - `store.rs`：拦截不可满足 `shared` + `vram_gb` 请求入队并防止其污染集群续租配额；排队晋升 `try_promote_single_queued` 重置 `created_at` 为激活时间，修复刚晋升租约误触发 `ExpiringSoon`/空转告警与唤醒提示偏差。
  - `gateway.rs`：`api_node_sync` 执行 `store.tick(now)` 后在有状态跃迁时调用 `state.notify_lease_change()`，修复 `/api/leases/:id/wait` 漏唤醒。
  - `gpu-lease-wait.rs`：支持 `GPU_LEASE_SERVER` 环境变量且不与显式 `--lease-file` 冲突（显式 `--lease-file` + `--server` 仍互斥）；本地文件监听增加首次同步宽限窗，避免刚建租约未落盘前误报 `RELEASED`。
  - `gpu-lease-agent.rs` & `reconcile.rs`：启动时从 `state_dir` 恢复已存 `.env`/`.json` 用户集合并在回收失败时保留重试（已删除用户限次后退出并清理 `.env`）；`reconcile` 驱逐计划显式排除 `Queued` 租约。
  - 验证：`cargo test --locked` 147/147 通过（0 警告），含独立 diff 审查与 9 项新增回归单测。
- 2026-12-08：安全与稳定性加固（仅本地源码与离线测试，未部署到节点）：
  - `docker_guard.rs`：修复 `Upgrade` keep-alive 走私（非 hijack 路径剥离 `Upgrade` 并强制 `Connection: close`，hijack 路径仅在上游返回 `101` 时进入双向透传）、拦截 `POST /containers/{id}/exec` 的 `Privileged: true`、规范化设备与绑定挂载路径（拦截 `/dev//nvidia0`、`/`、`/var`、`/var/run`、`/run`、`/dev`）、允许 `HostConfig: null` 透传、合并多条 `DeviceRequests` 选中卡集合。
  - `idle-llm-runner.rs`：修复 Docker 启动期间 `SIGTERM` 被吞导致重申租约循环、`ExpiringSoon` 每秒重复续租（加 30s 去重）与启动等待期租约消失未中止问题，补充 `#[cfg(test)]` 单元测试；`gpu-lease-agent.service` 补 `After=docker.service`，`idle-llm-runner.service` 补可选环境变量默认值。
  - 验证：`cargo test --locked` 138/138 通过（0 警告），含独立 diff 审查与 hijack 走私回归测试。
- 2026-12-08：补齐 `idle-llm-runner` 三引擎模式、空闲冷却与优雅让卡的 `docs/features.md` / `docs/install.md` 文档同步；全量 `cargo test --locked` 通过，并复核脱敏后同步 `public-release` 推送远端。
- 2026-12-07：升级 `idle-llm-runner` 支持 `docker` / `sglang` / `vllm` 三种引擎模式、空闲冷却期（`--idle-cooldown-secs`）、`SIGTERM` 优雅让卡与启动状态文件同步竞态修复，已在 RTX PRO 6000 节点启用 `idle-llm-runner.service` 托管 Qwen4-35B 容器（Docker 模式 + 5 分钟空闲冷却）。
- 2026-12-07：短租约 `EXPIRING_SOON` 阈值改为 `min(15m, duration/3)` 避免短租约刚建即触发快到期，`/api/leases/:id/wait` 新增 `ignore_status` 参数支持忽略已处理告警继续阻塞，并将 MCP `instructions` 细化为按场景自动二选一的默认路由（`QUEUED`/`SPOT`/无定时器默认 `curl -sSN`，`NORMAL` 长租约默认宿主定时器）。
- 2026-12-07：新增免本地工具 `watch_url` + 流式阻塞订阅：`resource_request` / `resource_renew` 返回单租约只读 HMAC 签名 `watch_url`（排队自动附带 `was_queued=true`），`GET /api/leases/:id/wait` 支持 `watch_token` 鉴权及 `mode=stream`（25s 空白保活，事件触发输出合法 JSON 并退出，支持单行 `curl -sSN "${watch_url}&mode=stream"`）；同步更新 MCP `instructions`、工具描述与全套文档。
- 2026-12-07：实现纯远端 MCP 零二进制唤醒体验：`resource_request` 与 `resource_renew`（含排队状态）新增 `recommended_wake_at` / `recommended_wake_after_seconds`，同步精简 MCP `instructions` 与手册为「纯远端 MCP + 宿主定时唤醒」优先；底层保留 `GET /api/leases/:id/wait` 30s 长轮询与 `gpu-lease-wait` 供本机/脚本按需使用。
- 2026-12-07：新增控制面 30s HTTP 长轮询接口 `GET /api/leases/:id/wait`（基于 `tokio::sync::Notify` 毫秒级唤醒，支持 `EXPIRING_SOON`/`GRACE_PERIOD`/`PREEMPTED`/`RELEASED` 及排队 `QUEUED → ACTIVE` 晋升唤醒）并升级 `gpu-lease-wait` 支持 `--server` / `--token-file` 远程长轮询模式；同步更新 MCP `instructions`、文档与自动化测试。
- 2026-12-07：统一 `audit` 与 `enforce` 模式的 `/run/gpu-leases/<user>.json` 状态文件落盘，使 `audit` 过渡态节点也可直接使用 `gpu-lease-wait` 后台监听唤醒；同步更新 MCP `instructions`、`LAB-GPU-AGENTS.md` 及全套文档。
- 2026-12-07：落地半自觉排队与 MCP 体验升级，并已部署到线上控制面 `lab-control`：明确 `exclusive` 默认独占与 `gpu-lease-wait` 写入 MCP `instructions` 与手册；有他人排队时 MCP 允许累计 `2h` 收尾加时并自动顺延排队者 `queue_ttl`，超限需人类在 Web 面板填理由确认；新增疑似空转（≥30m 且 0 进程）标黄提醒、Web 面板忙时排队开关/队列展示，以及留言板主题回复与级联删除。
- 2026-12-07：完成 `gpt-6.2-sol` 交叉审计修复（阻断 HTTP keep-alive/pipeline 复用绕过、大小写无关 JSON 校验与畸形 Fail-Closed、覆盖镜像 `gpu-lease.exempt` 标签、按内核 UID+截止时间缓存门禁快照、未知归属 PID 保护及监听/上游路径防重合）；在闲置 RTX 5060 Ti 节点完成 5 场景实机 `enforce` 验证（裸机进程、非 GPU 容器、无租约拦截、未托管非 root 容器防误杀、托管容器到期 `docker stop` 全通过且零残留）；同步重写 MCP 置顶版 [user-guide.md](docs/user-guide.md)。
- 2026-12-07：新增可选 Docker GPU 门禁 Unix Socket 代理（`src/docker_guard.rs`，默认关闭，通过 `GPU_LEASE_DOCKER_GUARD_SOCKET` 按需开启：非 GPU 容器透传，GPU 容器按 `SO_PEERCRED` 校验租约并注入 `gpu-lease.owner` 标签）；同步升级 `gpu-lease-agent` 容器感知防误杀清场逻辑。
- 2026-12-07：重写 `README.md` 为极简人类可读手册，新增面向普通成员的 `docs/user-guide.md`，移除冗长运维/API 拆分文档，完成脱敏并推送开源仓库。
- 2026-12-07：补齐 MCP `initialize` `instructions` 系统提示词、5 个工具的 `2025-03-26` `annotations` 与参数说明，更新 [LAB-GPU-AGENTS.md](deploy/agent-rules/LAB-GPU-AGENTS.md)；通过双 harness 实机自检。
- 2026-12-07：新增轻量 FIFO 忙时排队（`wait_if_busy` / `queue_ttl_hours`）、MCP 协议与参数加固、可配置清场豁免（`GPU_LEASE_EVICT_EXEMPT_USERS=root`）与 `user-0.slice` root 逃生通道；完成单机 `enforce` 压测与回滚及双交叉审计。

## 阻塞
- `enforce` 模式暂缓全量推广：部分节点为 Ubuntu 20.04 + systemd 245（hybrid cgroups），待评估统一 cgroups v2 或 v1 适配并补齐 GPU UUID 映射后再灰度（Agent 重启状态目录恢复已在 `9f231c8` 补齐）。

## 下一步
1. 按需在 `gpu-lease-agent` 侧上线可配置豁免与 `user-0.slice` 模板（当前仍保持 `audit` 模式）。
2. 评估 Ubuntu 20.04 + systemd 245 节点 cgroups 适配与 GPU UUID 映射后再推进 `enforce` 灰度。

# STATUS.md — gpu-lease

更新日期：2026-12-07

## 当前状态
- 核心功能完整：`gpu-lease-server`（中心控制面 / Web UI / REST / MCP / ForwardAuth）、`gpu-lease-agent`（Pull-only 节点守护进程，支持 `audit` 只读灰度与 `enforce` cgroups 隔离）、`idle-llm-runner`（空闲推理 Spot Runner）、`gpu-lease-ctl` 与 `gpu-lease-wait`。
- 控制面已部署最新版 `gpu-lease-server`（含轻量 FIFO 排队、MCP `2025-03-26` `instructions` + 工具 `annotations` 与输入加固），全部 GPU 节点处于 `audit` 模式运行。
- 双真实 Agent Harness 端到端验证通过：Codex 与 `pi` 直连 `/mcp` 均一次跑通概览、独占/共享申请、忙时排队、同用户续租、释放自动晋升、历史查询与零残留清理。
- 文档体系已重构：极简可读的 `README.md` + 2 篇配套文档（`docs/deployment-and-ops.md`、`docs/api-and-mcp.md`），全量脱敏。

## 最近变更
- 2026-12-07：重写 `README.md` 为面向实验室成员的极简上手手册，新增 `docs/deployment-and-ops.md`（部署运维、Key 哈希轮换、`audit` 切 `enforce` 与 `sudo`/`docker` 权限边界）和 `docs/api-and-mcp.md`（REST API、CLI 与 MCP 接入速查），并完成脱敏自检。
- 2026-12-07：补齐 MCP `initialize` `instructions` 系统提示词、5 个工具的 `2025-03-26` `annotations` 与参数说明，更新 [LAB-GPU-AGENTS.md](deploy/agent-rules/LAB-GPU-AGENTS.md)；通过双 harness 实机自检。
- 2026-12-07：新增轻量 FIFO 忙时排队（`wait_if_busy` / `queue_ttl_hours`）、MCP 协议与参数加固、可配置清场豁免（`GPU_LEASE_EVICT_EXEMPT_USERS=root`）与 `user-0.slice` root 逃生通道；完成单机 `enforce` 压测与回滚及双交叉审计。

## 阻塞
- `enforce` 模式暂缓全量推广：部分节点为 Ubuntu 20.04 + systemd 245（hybrid cgroups），待评估统一 cgroups v2 或 v1 适配并补齐 Agent 重启持久化/UUID 映射后再灰度。

## 下一步
1. 由主控复核脱敏与测试后，将最新 `main` 变更干净同步至 `public-release` 分支推送。
2. 按需在 `gpu-lease-agent` 侧上线可配置豁免与 `user-0.slice` 模板（当前仍保持 `audit` 模式）。

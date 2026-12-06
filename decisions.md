# 架构决策记录（decisions.md）

## 2026-12-05 — 彻底解耦 LLM 网关，补齐 Pull-only 节点 Agent 与独立 Spot Runner
- **控制面与 LLM 代理彻底解耦**：从 `gpu-lease-server` 剥离 `/v1/*` 反向代理与 `llm_backends` 表，只保留通用资源调度、MCP (`/mcp`)、节点同步 (`/api/node/sync`) 与 ForwardAuth 鉴权复用 (`/api/auth/verify`)；LLM 流量由外部独立网关承载。
- **节点分布式通信（Pull-only）**：`gpu-lease-agent` 仅单向出站拉取中心期望状态，节点零监听端口、断网 Fail-Open；配合 `nvidia-smi` 拓扑聚类与 `SIGUSR1 → SIGTERM → SIGKILL` 按卡精准清场。
- **空闲推理完全解耦**：以独立二进制 `idle-llm-runner` 运行在 `idle-llm` 特殊用户下，通过标准 Spot 租约接口 + 本机状态文件联动 SGLang `sleep/wake_up` 及外部网关上线/摘流钩子。

## 2026-12-05 — 初始网关框架与通用资源抽象定型
- **网关框架**：采用 `axum` + `tower-http` 单二进制，内置极简 MCP JSON-RPC 2.0 实现。
- **持久化策略**：单文件 SQLite（WAL）持久化 `users`（SHA-256 Token 哈希）、`user_node_bindings`、`resources`、`leases`；GPU 节点保持无状态。
- **通用资源扩展**：`Resource` + `ResourceDriver` trait，当前实现 `GpuSystemdDriver`。

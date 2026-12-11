# 架构决策记录（decisions.md）

## 2026-12-08 — 部署踩坑实录：开发机默认 glibc 编译产物推到旧版 Ubuntu 节点导致 Agent 离线
- **现象**：在 Ubuntu 24.04（`GLIBC 2.39`）开发机上直接执行 `cargo build --release --bin gpu-lease-agent` 并部署到 Ubuntu 20.04（`GLIBC 2.31`）GPU 节点后，`gpu-lease-agent.service` 卡在 `activating (auto-restart)`，日志报错 `libc.so.6: version 'GLIBC_2.32/2.33/2.34/2.39' not found`，节点因心跳中断显示离线。
- **根因**：默认 `x86_64-unknown-linux-gnu` target 会动态链接编译机本机的高版本 glibc 符号，无法向低版本 glibc 宿主机兼容。
- **修复与止血**：先回滚节点备份二进制恢复上线，随后改用 `cargo build --release --target x86_64-unknown-linux-musl --bin gpu-lease-agent` 构建 `static-pie` 完全静态链接二进制，经 `file`/`ldd` 确认零 glibc 依赖后灰度并全量滚动部署，全部节点恢复 `active`。
- **长期规范**：面向多版本 Linux 节点分发的二进制一律默认走 `x86_64-unknown-linux-musl` 静态编译；滚动部署前先保留备份并在首台旧系统节点等待确认 `systemctl is-active` 为 `active` 再继续其余节点。

## 2026-12-05 — 彻底解耦 LLM 网关，补齐 Pull-only 节点 Agent 与独立 Spot Runner
- **控制面与 LLM 代理彻底解耦**：从 `gpu-lease-server` 剥离 `/v1/*` 反向代理与 `llm_backends` 表，只保留通用资源调度、MCP (`/mcp`)、节点同步 (`/api/node/sync`) 与 ForwardAuth 鉴权复用 (`/api/auth/verify`)；LLM 流量由外部独立网关承载。
- **节点分布式通信（Pull-only）**：`gpu-lease-agent` 仅单向出站拉取中心期望状态，节点零监听端口、断网 Fail-Open；配合 `nvidia-smi` 拓扑聚类与 `SIGUSR1 → SIGTERM → SIGKILL` 按卡精准清场。
- **空闲推理完全解耦**：以独立二进制 `idle-llm-runner` 运行在 `idle-llm` 特殊用户下，通过标准 Spot 租约接口 + 本机状态文件联动 SGLang `sleep/wake_up` 及外部网关上线/摘流钩子。

## 2026-12-05 — 初始网关框架与通用资源抽象定型
- **网关框架**：采用 `axum` + `tower-http` 单二进制，内置极简 MCP JSON-RPC 2.0 实现。
- **持久化策略**：单文件 SQLite（WAL）持久化 `users`（SHA-256 Token 哈希）、`user_node_bindings`、`resources`、`leases`；GPU 节点保持无状态。
- **通用资源扩展**：`Resource` + `ResourceDriver` trait，当前实现 `GpuSystemdDriver`。

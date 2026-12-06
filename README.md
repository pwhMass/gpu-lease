# gpu-lease

轻量级实验室通用资源 / GPU 租约调度与无感隔离平台（Rust 实现，与空闲 LLM 推理完全解耦）。

## 5 个极简解耦二进制
1. **`gpu-lease-server`**（中心控制面，纯资源调度）：
   - 单文件 SQLite（WAL）持久化 `users`（Token SHA-256 哈希）、`user_node_bindings`、`resources`、`leases`。
   - 提供 REST API、标准 MCP Streamable HTTP（`/mcp`）、供外部 LLM 网关复用的 `GET /api/auth/verify`（ForwardAuth）以及节点 Pull-only 同步接口 `POST /api/node/sync`。
2. **`gpu-lease-agent`**（各 GPU 机器守护进程）：
   - 每 5 秒采集 `nvidia-smi` 卡信息/拓扑（`PIX`/`NV*`/`PHB`）并向中心拉取本机期望状态（节点零监听端口、断网 Fail-Open）。
   - 动态调谐本机 `user-<UID>.slice`（cgroups v2），原子写入 `/run/gpu-leases/<user>.json`，并对过期/未租用 GPU 的残留 PID 执行 `SIGUSR1 → SIGTERM → SIGKILL` 精准清场。
3. **`idle-llm-runner`**（完全独立的空闲推理 Spot Runner）：
   - 以 `idle-llm` 特殊用户身份抢占 `priority=spot` 租约；拿到卡后调 SGLang/vLLM `/wake_up` 并触发外部网关上线钩子；收到抢占事件时先摘除外部网关流量 → 调 `/sleep?level=1` 释放显存 → 交卡。
4. **`gpu-lease-ctl`**：本地管理/初始化 CLI。
5. **`gpu-lease-wait`**：供 AI Agent 后台挂起的零开销事件唤醒 CLI。

## 构建与验证
```bash
cargo test
cargo build --release
```

## 真机部署模板（`deploy/`）
- `deploy/systemd/user-.slice.d/gpu-lockdown.conf`：默认锁卡模板（建议先以 `--mode audit` 灰度验证数日后再启用）。
- `deploy/systemd/gpu-lease-server.service`、`gpu-lease-agent.service`、`idle-llm-runner.service`：三套解耦 `systemd` 服务单元。
- `deploy/env/*.env.example`：环境变量模板（不含真实凭据，含 `lab-llm.env.example`）。
- `deploy/scripts/lab-llm-ctl.py`：GPU 节点本地一键启停推理容器脚本（配合 `gpu-lease` Spot/Normal 租约与 `GATEWAY_ON_UP_CMD`/`GATEWAY_ON_DOWN_CMD` 外部网关钩子，支持 `start`/`stop`/`status`/`renew`/`yield-check`/`logs`）。
- `deploy/profile.d/gpu-lease-env.sh`：自动同步 `/run/gpu-leases/$USER.env` 中的 `CUDA_VISIBLE_DEVICES`。
- `deploy/agent-rules/LAB-GPU-AGENTS.md`：给实验室 AI Agent 共享的 15 行租约协作规范。

## 实机联调最小流程（Tailscale 内网）
```bash
# 1. 中心节点初始化管理员、普通用户与空闲推理特殊用户
gpu-lease-ctl --db /var/lib/gpu-lease/state.db add-user node-admin --token sk-node-secret --admin
gpu-lease-ctl --db /var/lib/gpu-lease/state.db add-user zhangsan --token sk-lab-zs
gpu-lease-ctl --db /var/lib/gpu-lease/state.db add-user idle-llm --token sk-lab-spot

# 2. 中心节点启动控制面（绑定在 Tailscale 内网 IP）
gpu-lease-server --db /var/lib/gpu-lease/state.db --listen 100.x.x.x:8787

# 3. GPU 节点启动 Agent（先用 --mode audit 灰度观测，确认无误再切 --mode enforce）
sudo gpu-lease-agent \
  --server http://100.x.x.x:8787 \
  --token sk-node-secret \
  --node node-a \
  --mode audit

# 4. GPU 节点以 idle-llm 账号运行独立 Spot Runner（联动 SGLang + 任意外部网关）
idle-llm-runner \
  --lease-server http://100.x.x.x:8787 \
  --lease-token sk-lab-spot \
  --node node-a \
  --gpu-count 1 \
  --engine-url http://127.0.0.1:30000 \
  --gateway-on-up-cmd "echo online \$GPU_LEASE_NODE:\$GPU_LEASE_IDS" \
  --gateway-on-down-cmd "echo offline \$GPU_LEASE_NODE:\$GPU_LEASE_IDS"
```

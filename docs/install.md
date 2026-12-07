# 简单安装手册（10 分钟跑起来）

`gpu-lease` 是零外部中间件的 Rust 单二进制架构（内置 SQLite），只需一台中心机器跑控制面，各 GPU 节点跑轻量只读/隔离 Agent（Pull-only，GPU 节点无需开任何入站端口）。

---

## 1. 编译二进制

```bash
# 在开发机或控制面编译（需要 Rust 1.75+）
cargo build --release

# 若需跨不同 Ubuntu 版本（如 20.04 / 22.04 / 24.04）免 glibc 兼容问题，可编静态 musl 版：
# rustup target add x86_64-unknown-linux-musl
# CC_x86_64_unknown_linux_musl=musl-gcc cargo build --release --target x86_64-unknown-linux-musl
```

产物位于 `target/release/`（或 `target/x86_64-unknown-linux-musl/release/`）：
- 控制面需要：`gpu-lease-server`、`gpu-lease-ctl`
- GPU 节点需要：`gpu-lease-agent`（可选：`gpu-lease-wait`、`idle-llm-runner`）

---

## 2. 部署中心控制面（1 台机器）

建议只监听在内网 / Tailscale 地址，不要直接暴露公网。

```bash
# 1. 复制二进制与目录
sudo install -m 0755 gpu-lease-server gpu-lease-ctl /usr/local/bin/
sudo mkdir -p /etc/gpu-lease /var/lib/gpu-lease

# 2. 写入环境变量（参考 deploy/env/server.env.example）
sudo tee /etc/gpu-lease/server.env >/dev/null <<'EOF'
GPU_LEASE_DB=/var/lib/gpu-lease/state.db
GPU_LEASE_LISTEN=<control-plane-ip>:8787
EOF
sudo chmod 600 /etc/gpu-lease/server.env

# 3. 创建节点同步管理员 Key + 实验室成员 Key（库内只存 SHA-256 哈希，不存明文）
sudo /usr/local/bin/gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
  add-user node-admin --token "sk-node-admin-demo" --admin --max-concurrent 16
sudo /usr/local/bin/gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
  add-user alice --token "sk-alice-demo"

# 4. 安装并启动 systemd 服务
sudo cp deploy/systemd/gpu-lease-server.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now gpu-lease-server.service
```

验证控制面：
```bash
curl -s http://<control-plane-ip>:8787/api/overview -H "Authorization: Bearer sk-alice-demo"
```

---

## 3. 部署 GPU 节点 Agent（每台 GPU 机）

首次上线**务必使用 `audit` 模式**（只采集 `nvidia-smi` 上报面板，不改权限、不杀进程）：

```bash
# 1. 复制二进制
sudo install -m 0755 gpu-lease-agent /usr/local/bin/
sudo mkdir -p /etc/gpu-lease

# 2. 写入节点配置（参考 deploy/env/agent.env.example）
sudo tee /etc/gpu-lease/agent.env >/dev/null <<'EOF'
GPU_LEASE_SERVER=http://<control-plane-ip>:8787
GPU_LEASE_NODE_TOKEN=sk-node-admin-demo
GPU_LEASE_NODE_NAME=gpu-node-1
GPU_LEASE_MODE=audit
GPU_LEASE_EVICT_EXEMPT_USERS=root
# 如需启用可选 Docker GPU 门禁，取消下面两行注释：
# GPU_LEASE_DOCKER_GUARD_SOCKET=/run/gpu-lease-docker.sock
# GPU_LEASE_DOCKER_UPSTREAM_SOCKET=/var/run/docker.sock
EOF
sudo chmod 600 /etc/gpu-lease/agent.env

# 3. 安装并启动 systemd 服务
sudo cp deploy/systemd/gpu-lease-agent.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now gpu-lease-agent.service
```

5 秒后打开浏览器访问 `http://<control-plane-ip>:8787`，即可看到该节点的 GPU 型号、显存与利用率。

---

## 4. 常用运维速查

- **新增或重置用户 Key**（忘 Key 无法反查，直接覆盖即可）：
  ```bash
  sudo /usr/local/bin/gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
    add-user bob --token "sk-bob-$(openssl rand -hex 20)"
  ```
- **跨机用户名不同时绑定映射**：
  ```bash
  sudo /usr/local/bin/gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
    bind bob gpu-node-1 bob_linux
  ```
- **查看服务日志**：
  ```bash
  sudo journalctl -u gpu-lease-server -n 50 --no-pager
  sudo journalctl -u gpu-lease-agent -n 50 --no-pager
  ```
- **按需启用强隔离（`enforce`）与可选 Docker GPU 门禁**：
  1. 先安装 `root` 逃生通道 `deploy/systemd/user-0.slice.d/gpu-allow-root.conf`，再按需安装 `deploy/systemd/user-.slice.d/gpu-lockdown.conf` 并 `systemctl daemon-reload`。
  2. 将 `/etc/gpu-lease/agent.env` 中 `GPU_LEASE_MODE` 改为 `enforce` 并重启 `gpu-lease-agent`。
  3. 若同时启用 Docker GPU 门禁，配置 `GPU_LEASE_DOCKER_GUARD_SOCKET=/run/gpu-lease-docker.sock` 并将用户环境指向 `export DOCKER_HOST=unix:///run/gpu-lease-docker.sock`。
  4. **紧急回滚**：把 `GPU_LEASE_MODE` 改回 `audit`、删除 `/etc/systemd/system/user-.slice.d/gpu-lockdown.conf`、`systemctl daemon-reload && systemctl restart gpu-lease-agent`。
- **按需启用空闲推理 Spot Runner（`idle-llm-runner`）**：
  1. 复制 `idle-llm-runner` 到 `/usr/local/bin/`，参考 `deploy/env/idle-llm.env.example` 创建 `/etc/gpu-lease/idle-llm.env`（配置 `IDLE_LLM_ENGINE_MODE=docker|sglang|vllm`、`IDLE_LLM_DOCKER_CONTAINER`、`IDLE_LLM_COOLDOWN_SECS`、`IDLE_LLM_READY_TIMEOUT_SECS` 及网关钩子）。
  2. 安装并启用 `deploy/systemd/idle-llm-runner.service`（`docker` 模式需要 `SupplementaryGroups=docker`）。

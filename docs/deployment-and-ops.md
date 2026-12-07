# 部署与运维手册

本文档面向管理员，覆盖 `gpu-lease` 控制面与 GPU 节点的 `systemd` 部署、Key 存储与轮换、`audit` 到 `enforce` 的平滑切换、隔离边界及常用排障命令。

---

## 1. 组件一览

`cargo build --release` 会产出 5 个独立二进制（默认安装到 `/usr/local/bin/`）：

| 二进制 | 运行位置 | 职责 |
| :--- | :--- | :--- |
| `gpu-lease-server` | 中心控制面 | 单文件 SQLite（WAL）持久化、Web UI、REST API、MCP（`/mcp`）、ForwardAuth（`/api/auth/verify`）、节点同步（`/api/node/sync`） |
| `gpu-lease-agent` | 各 GPU 节点 | Pull-only 守护进程（零入站监听端口、断网 Fail-Open）：采集 `nvidia-smi` 状态与拓扑、拉取本机租约、按模式调谐 `user-<UID>.slice` 与精准清场 |
| `gpu-lease-ctl` | 控制面本机 | 本地管理 CLI（用户/Key 管理、节点用户名绑定、查询/手动干预租约） |
| `gpu-lease-wait` | GPU 节点 | 供 AI Agent 后台挂起监听 `/run/gpu-leases/<user>.json`，在到期预警/宽限期/释放时打印 JSON 并退出 |
| `idle-llm-runner` | GPU 节点（可选） | 独立空闲推理 Spot Runner，以 `idle-llm` 账号申请 `priority=spot` 租约并联动推理引擎与外部网关 |

---

## 2. 控制面部署（`gpu-lease-server`）

```bash
# 1. 编译并安装二进制
cargo test
cargo build --release
sudo install -m 0755 target/release/gpu-lease-server target/release/gpu-lease-ctl /usr/local/bin/

# 2. 准备环境文件与数据目录
sudo mkdir -p /etc/gpu-lease /var/lib/gpu-lease
sudo cp deploy/env/server.env.example /etc/gpu-lease/server.env
sudo chmod 0600 /etc/gpu-lease/server.env
```

编辑 `/etc/gpu-lease/server.env`（建议绑定在内网或 VPN 网卡地址，不直接暴露公网）：

```ini
GPU_LEASE_DB=/var/lib/gpu-lease/state.db
GPU_LEASE_LISTEN=<control-plane-ip>:8787
```

安装并启动 `systemd` 服务：

```bash
sudo cp deploy/systemd/gpu-lease-server.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now gpu-lease-server

# 健康检查
curl -s http://<control-plane>:8787/health
# 期望输出: {"status":"ok"}
```

---

## 3. 用户 Key 存储与轮换机制

- **存储方式**：SQLite 表 `users` 仅存储 `token_hash`（SHA-256 十六进制摘要，带 `UNIQUE` 约束），**不存明文 Token**。服务端鉴权时对请求头中的 Bearer Token 计算 SHA-256 再查库。
- **新增 / 轮换 / 忘记 Key**：执行 `add-user` 对同一 `platform_user` 执行 `UPSERT`，直接覆盖为新 Token 的哈希，旧 Token 立即失效。
- **跨机 Linux 用户名映射**：若平台用户名与某台 GPU 节点上的 Linux 用户名不一致，需执行 `bind`；未绑定时默认二者同名。

```bash
# 创建节点同步用管理员账号（is_admin=true）
sudo gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
  add-user node-admin --token sk-node-admin-demo --admin --max-concurrent 16

# 创建普通用户或重置 Key（默认 max-concurrent=4）
sudo gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
  add-user alice --token sk-alice-new

# 绑定平台用户到指定节点的 Linux 用户名
sudo gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
  bind alice gpu-node-1 alice_linux
```

> 也可通过管理员 API（`POST /api/admin/users`、`POST /api/admin/bindings`）远程管理，无需登录控制面终端。

---

## 4. GPU 节点部署（`gpu-lease-agent`）

节点 Agent 采用 **Pull-only** 模式：只向控制面发起出站 HTTP 请求，节点本身不监听任何端口；控制面不可达或返回异常时自动 **Fail-Open**（保持现有本机状态不变）。

```bash
# 1. 安装二进制
sudo install -m 0755 target/release/gpu-lease-agent target/release/gpu-lease-wait /usr/local/bin/

# 2. 配置环境变量（通过 env 传递 Token，避免暴露在 /proc/cmdline）
sudo mkdir -p /etc/gpu-lease
sudo cp deploy/env/agent.env.example /etc/gpu-lease/agent.env
sudo chmod 0600 /etc/gpu-lease/agent.env
```

编辑 `/etc/gpu-lease/agent.env`（首次上线务必保持 `GPU_LEASE_MODE=audit`）：

```ini
GPU_LEASE_SERVER=http://<control-plane>:8787
GPU_LEASE_NODE_TOKEN=sk-node-admin-demo
GPU_LEASE_NODE_NAME=gpu-node-1
GPU_LEASE_MODE=audit
GPU_LEASE_EVICT_EXEMPT_USERS=root
```

安装并启动服务（可选安装 `gpu-lease-env.sh` 用于 `enforce` 模式下自动同步 `CUDA_VISIBLE_DEVICES`）：

```bash
sudo cp deploy/systemd/gpu-lease-agent.service /etc/systemd/system/
sudo cp deploy/profile.d/gpu-lease-env.sh /etc/profile.d/
sudo systemctl daemon-reload
sudo systemctl enable --now gpu-lease-agent
```

---

## 5. 从 `audit` 平滑切换到 `enforce`

### 切换前检查
1. 先以 `GPU_LEASE_MODE=audit` 稳定运行数天，通过 `journalctl -u gpu-lease-agent` 确认：
   - 控制面心跳正常，Web 面板能准确显示所有 GPU 型号、显存、利用率与未登记进程；
   - 所有跨机 Linux 用户名不一致的成员均已完成 `bind`；
   - 系统环境支持 `systemd` 设备策略（推荐使用原生 **cgroups v2**；老旧发行版的 hybrid cgroups 需先在单机实测验证）。

### 单机灰度切换步骤
1. **先安装 `root` 逃生口**，再安装默认锁卡模板（顺序不可颠倒）：
   ```bash
   sudo mkdir -p /etc/systemd/system/user-0.slice.d /etc/systemd/system/user-.slice.d
   sudo cp deploy/systemd/user-0.slice.d/gpu-allow-root.conf /etc/systemd/system/user-0.slice.d/
   sudo cp deploy/systemd/user-.slice.d/gpu-lockdown.conf /etc/systemd/system/user-.slice.d/
   sudo systemctl daemon-reload
   ```
   - `user-.slice.d/gpu-lockdown.conf` 必须挂在模板单元 `user-.slice`（带短横线），不能挂在父级 `user.slice`，否则 cgroups v2 层级约束会阻止后续对单个 `user-<UID>.slice` 动态放行 GPU。
   - `user-0.slice.d/gpu-allow-root.conf` 先用空 `DeviceAllow=` 清空继承列表，再设 `DevicePolicy=auto`，确保 `root` 交互式会话永远不被锁死。
2. 确认 `/etc/gpu-lease/agent.env` 中的清场豁免名单 `GPU_LEASE_EVICT_EXEMPT_USERS` 包含 `root`（及任何需常驻 GPU 的基础系统账号，逗号分隔，支持用户名或数字 UID）。
3. 将 `/etc/gpu-lease/agent.env` 中的 `GPU_LEASE_MODE=audit` 改为 `enforce` 并重启：
   ```bash
   sudo systemctl restart gpu-lease-agent
   ```
4. 验证：普通用户在无租约时运行 `nvidia-smi` 或 CUDA 程序应被拒绝；申请租约 5 秒内自动放行对应 `/dev/nvidia<id>`，且 `/run/gpu-leases/<user>.env` 与 `.json` 自动更新；租约释放并过宽限期后，残留进程按 `SIGUSR1 → SIGTERM → SIGKILL` 清理。

### 权限边界（`sudo` / `docker` 组说明）
- `enforce` 通过 `systemctl set-property --runtime user-<UID>.slice` 限制普通用户的登录会话与子进程。
- **拥有 `sudo` 权限的用户**可提权为 `root`（位于 `user-0.slice` 且默认在驱逐豁免名单中），从而绕过隔离。
- **位于 `docker` 用户组的用户**通过 `dockerd` 启动的容器运行在 `system.slice` / `docker.service` 下的独立 cgroup 中，不受 `user-<UID>.slice` 约束，也会绕过设备白名单。
- 结论：若需严格隔离，请仅对管理员保留 `sudo` 与 `docker` 组权限；若实验室以信任协作为主，保持 `audit` 模式即可提供完整的全局透明视图。

### 紧急回滚到 `audit`
```bash
sudo sed -i 's/^GPU_LEASE_MODE=enforce/GPU_LEASE_MODE=audit/' /etc/gpu-lease/agent.env
sudo rm -f /etc/systemd/system/user-.slice.d/gpu-lockdown.conf
sudo systemctl daemon-reload
sudo systemctl restart gpu-lease-agent
# 若需立即恢复某在线用户的设备访问，可对对应 UID 执行：
# sudo systemctl set-property --runtime user-<UID>.slice DeviceAllow= DevicePolicy=auto
```

---

## 6. 常用排障命令

```bash
# 查看控制面与节点 Agent 运行状态及最近日志
sudo systemctl status gpu-lease-server --no-pager
sudo journalctl -u gpu-lease-server -n 50 --no-pager

sudo systemctl status gpu-lease-agent --no-pager
sudo journalctl -u gpu-lease-agent -n 50 --no-pager

# 检查控制面连通性与节点上报是否生效
curl -s http://<control-plane>:8787/health
curl -s http://<control-plane>:8787/api/overview?kind=gpu \
  -H "Authorization: Bearer sk-node-admin-demo"

# 在 GPU 节点检查某用户当前的 systemd slice 设备策略与状态文件
systemctl show user-<UID>.slice -p DevicePolicy -p DeviceAllow
cat /run/gpu-leases/<linux_user>.env
cat /run/gpu-leases/<linux_user>.json

# SQLite 在线热备份（WAL 模式安全）
sqlite3 /var/lib/gpu-lease/state.db ".backup '/var/lib/gpu-lease/state.db.bak'"
```

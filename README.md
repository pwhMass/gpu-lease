# gpu-lease

轻量级实验室 GPU 租约登记与调度平台（Rust 单二进制，无 Docker / K8s 依赖）。  
帮实验室成员一眼看清**哪张卡空着、谁在用、何时到期**，用卡前在线登记、到期自动提醒或按需隔离，减少撞卡与口头协调成本。

---

## 普通用户 3 步上手

### 第 1 步：拿到 Key 并登录面板
1. 向管理员领取你的个人 API Key（例如 `sk-alice-demo`）。
2. 浏览器打开实验室控制台地址 `http://<control-plane>:8787`。
3. 在右上角输入框粘贴 Key，点击 **连接**（浏览器会自动记住，下次打开免输）。

### 第 2 步：选卡并提交申请
- **直接点卡填表**：在「GPU 资源总览」中查看各节点的型号、显存占用和状态，**点击任意在线 GPU 卡片**即可自动选中该节点与卡号。
- **按型号自动分配**：也可不选节点，直接在「申请租约」表单中选择具体 **GPU 型号**、**数量**、**时长**（支持 `1h / 2h / 4h / 8h / 24h` 快捷按钮）和模式：
  - **独占（`exclusive`）**：整卡专用，适合正式训练与压测。
  - **共享（`shared`）**：按预计显存预算（GB）拼卡，适合轻量调试或小模型推理。
- 填一个简短任务名（如 `finetune-qwen`），点击 **提交申请**。

### 第 3 步：使用中调整与用完释放
- 在「活跃租约」列表可实时查看**剩余时间倒计时**与到期时间。
- 需要延长时间点 **`+1h`**，提前收尾可点 **`-1h`** 缩短租期；实验结束后请立即点 **释放**，把卡让给下一位同学。
- 遇到问题或有功能建议，直接在页面中的 **留言板 · 优化建议** 发布即可（自己可删自己的留言）。
- 页面底部提供折叠式 **开发者工具 · MCP 调试台**，方便开发者或 AI Agent 测试 `/mcp` 接口。

### 最小命令行 / API 示例（可选）
如果你习惯在终端操作，用同一把 Key 即可直接调 REST API：

```bash
export LEASE_URL="http://<control-plane>:8787"
export LEASE_KEY="sk-alice-demo"

# 1. 查看集群 GPU 与当前租约
curl -s "$LEASE_URL/api/overview?kind=gpu" -H "Authorization: Bearer $LEASE_KEY"

# 2. 按型号申请 1 张卡（2 小时）
curl -s -X POST "$LEASE_URL/api/leases/request" \
  -H "Authorization: Bearer $LEASE_KEY" -H "Content-Type: application/json" \
  -d '{"kind":"gpu","count":1,"hours":2,"label_selector":{"model":"NVIDIA RTX PRO 6000 Blackwell"},"task_name":"train-exp"}'

# 3. 调整时长（正数续期，负数缩短）或释放
curl -s -X POST "$LEASE_URL/api/leases/<lease_id>/renew" \
  -H "Authorization: Bearer $LEASE_KEY" -H "Content-Type: application/json" \
  -d '{"add_hours":1}'
curl -s -X POST "$LEASE_URL/api/leases/<lease_id>/release" \
  -H "Authorization: Bearer $LEASE_KEY"
```

---

## 管理员速查

### 添加 / 重置用户 Key
控制面 SQLite（`users.token_hash`）**只保存 Token 的 SHA-256 哈希，不保存明文**。  
如果成员忘记 Key，无法反查，直接重新执行 `add-user` 用新 Key 覆盖即可（旧 Key 立即失效）：

```bash
# 添加节点同步/管理员账号
gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
  add-user node-admin --token sk-node-admin-demo --admin

# 添加或重置普通成员账号
gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
  add-user alice --token sk-alice-demo

# 若成员在某台机器上的 Linux 用户名与平台用户名不同，补一条绑定即可
gpu-lease-ctl --db /var/lib/gpu-lease/state.db \
  bind alice gpu-node-1 alice_linux
```

### 构建与最小启动要点
```bash
# 编译发布版二进制（产出位于 target/release/）
cargo build --release

# 1. 控制面（建议绑定在内网 / VPN 地址，如 127.0.0.1:8787 或内网 IP）
gpu-lease-server --db /var/lib/gpu-lease/state.db --listen <control-plane-ip>:8787

# 2. 各 GPU 节点（Pull-only，节点无需开放入站端口；首次务必用 audit 模式）
export GPU_LEASE_NODE_TOKEN="sk-node-admin-demo"
sudo -E gpu-lease-agent \
  --server http://<control-plane>:8787 \
  --node gpu-node-1 \
  --mode audit
```

生产环境推荐使用 `deploy/systemd/*.service` 与 `deploy/env/*.env.example` 托管，详见运维手册。

---

## 权限管控边界（大白话说明）

`gpu-lease-agent` 在 GPU 节点上有两种运行模式，按实验室管理需要切换：

| 模式 | 会做什么 | 不会做什么 | 适用阶段 |
| :--- | :--- | :--- | :--- |
| **`audit`（默认）** | 每 5 秒采集 `nvidia-smi` 显存/利用率/进程并上报控制面；在面板上标出未登记的「实机占用」 | **不修改** `systemd` 设备权限，**不写入**环境文件，**不杀**任何进程 | 刚上线、以透明登记与口头协作为主 |
| **`enforce`** | 按租约动态放行/收回 `user-<UID>.slice` 下的 `/dev/nvidia*` 设备，写入 `/run/gpu-leases/<user>.{env,json}`；到期过宽限期后按 `SIGUSR1 → SIGTERM → SIGKILL` 清理未获批 GPU 进程 | 不动豁免名单（默认 `root`，可通过 `GPU_LEASE_EVICT_EXEMPT_USERS` 配置）；控制面断网时保持现状（Fail-Open） | 规则稳定后启用强管控 |

> **重要安全提醒（`enforce` 隔离边界）**  
> `enforce` 依赖 Linux `systemd` 的 `user-<UID>.slice`（cgroups 设备白名单）约束普通用户的 SSH / 终端会话。  
> **如果普通用户拥有 `sudo` 权限，或在 `docker` 用户组中**，他们可以通过 `sudo`（切到 `root`）或启动特权/挂载 GPU 的 Docker 容器（由 `dockerd` 进程创建，不在 `user-<UID>.slice` 内）**直接绕过隔离**。如需严格管控，请仅对管理员保留 `sudo` / `docker` 组权限。

---

## 详细文档导航

- [部署与运维手册](docs/deployment-and-ops.md)：控制面与 GPU 节点 `systemd` 部署、Key 哈希与轮换、从 `audit` 平滑切 `enforce`（含 `root` 逃生口与权限边界）、常用排障命令
- [REST API、CLI 与 MCP 接入指南](docs/api-and-mcp.md)：完整 REST 接口（含按型号调度、正/负 `add_hours`、留言板、排队）、`gpu-lease-ctl` / `gpu-lease-wait` 用法、AI Agent MCP 接入
- [实验室 AI Agent 协作规范](deploy/agent-rules/LAB-GPU-AGENTS.md)：可直接放入共享目录的 12 行 Agent 用卡规范
- [架构决策记录](decisions.md)：核心解耦与设计取舍说明

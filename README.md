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

### 第 3 步：排队策略、使用中调整与用完释放
- **全忙时排队（FIFO）**：没空闲卡时可勾选 **全忙时排队等待**（MCP 传 `wait_if_busy=true`，默认排队 TTL 24h，上限 168h / 7 天），前序持卡人释放后系统按先来后到自动晋升为 `ACTIVE`。
- **有人排队时的「半自觉加时」**：
  - 无人排队：可自由点 **`+1h`** 或通过 MCP `resource_renew` 续租。
  - 有人排队时：MCP/Agent 最多允许累计 **`max(2h, 原租期 × 25%)` 收尾加时**（最低保底 2 小时，自动顺延排队者 TTL）；超额需保存 checkpoint 释放，或由人类在 Web 面板**填写理由确认加时**（公开可见）。
- **缩短与释放**：提前收尾可点 **`-1h`**，跑完请立即点 **释放**；活跃租约若持续 ≥ 30 分钟且 0 计算进程、显存 < 512 MiB，面板会标黄提示 **疑似空转**。
- **L2 半硬预约与 `HIGH` 优先插队**：可在「未来预约排期」区域（或 MCP `resource_reserve`）预约未来时间窗，新申请与续期会自动柔性避让，到点自动转正或转 `HIGH` 队首（不强杀拖堂任务，空转超 30 分钟自动防爽约回收）；紧急实验可自助选 `HIGH` 优先插队（必填理由并在面板高亮公示）。
- **留言板与 MCP**：支持在 **留言板** 发建议与主题回复；底部提供折叠式 **MCP 调试台**。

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

生产环境推荐使用 `deploy/systemd/*.service` 与 `deploy/env/*.env.example` 托管。

---

## 权限管控边界（大白话说明）

`gpu-lease-agent` 在 GPU 节点上有两种运行模式，按实验室管理需要切换：

| 模式 | 会做什么 | 不会做什么 | 适用阶段 |
| :--- | :--- | :--- | :--- |
| **`audit`（默认）** | 每 5 秒采集 `nvidia-smi` 显存/利用率/进程并上报控制面，在面板标出「实机占用」；同步写入 `/run/gpu-leases/<user>.json` 供本机 `gpu-lease-wait` 监听唤醒 | **不修改** `systemd` 设备权限，**不写入** `.env` 环境变量文件，**不杀**任何进程 | 刚上线、以透明登记与口头协作为主 |
| **`enforce`** | 在 `audit` 基础上，按租约动态放行/收回 `user-<UID>.slice` 下的 `/dev/nvidia*` 设备、写入 `/run/gpu-leases/<user>.env`；到期过宽限期后按 `SIGUSR1 → SIGTERM → SIGKILL` 清理未获批 GPU 进程 | 不动豁免名单（默认 `root`，可通过 `GPU_LEASE_EVICT_EXEMPT_USERS` 配置）；控制面断网时保持现状（Fail-Open） | 规则稳定后启用强管控 |

> **重要安全提醒（`enforce` 隔离边界与可选 Docker GPU 门禁）**  
> `enforce` 依赖 Linux `systemd` 的 `user-<UID>.slice`（cgroups 设备白名单）约束普通用户的 SSH / 终端会话；拥有 `sudo` 或 `docker` 组权限的用户可绕过该限制。  
> - **防误杀保障**：清场逻辑默认识别 Docker 容器——未经门禁托管的存量/管理员容器（无论容器内是否为 root）均自动豁免，不会被误杀。  
> - **可选 Docker GPU 门禁**：在 `agent.env` 中配置 `GPU_LEASE_DOCKER_GUARD_SOCKET=/run/gpu-lease-docker.sock`（并将用户 `DOCKER_HOST` 指向该 socket）即可按需启用：非 GPU 容器原样透传，带 `--gpus` / `/dev/nvidia*` 的容器自动校验租约、收紧 `DeviceIDs` 并注入不可伪造的 `gpu-lease.owner` 标签（租约过期后走优雅 `docker stop`）。

---

## 文档

- **[用户手册](docs/user-guide.md)**：面向实验室成员（AI Agent MCP 接入置顶 + 排队策略 + Web 面板，可直接转发群里）
- **[简单安装手册](docs/install.md)**：10 分钟部署控制面、GPU 节点、用户 Key 与可选 Docker 门禁
- **[详细功能手册](docs/features.md)**：全功能说明（独占/共享调度、半自觉排队、疑似空转、MCP/REST/CLI、权限隔离与已知边界）
- [实验室 AI Agent 协作规范](deploy/agent-rules/LAB-GPU-AGENTS.md)：可直接放入项目 `AGENTS.md` 的 12 行用卡规则
- [架构决策记录](decisions.md)：核心设计取舍

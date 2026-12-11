# 实验室 GPU 调度平台 · 用户手册

本平台**主要面向 AI Coding Agent**，通过标准 **MCP（Model Context Protocol）** 让你的 Agent 自动查卡、申请租约、排队、续期与释放，避免多任务撞卡；同时也提供人类可直观看卡与手动操作的 **Web 面板**。

---

## 一、AI Agent MCP 接入（推荐，1 分钟配好）

### 1. 准备工作
1. 向管理员领取你的个人 **API Key**（格式类似 `sk-你的名字-xxxx`，下文示例统一用 `sk-alice-demo` 代替）。
   - 不要分享自己的 Key；租约按个人账号计入并发上限（默认最多同时持有 4 条活跃租约）。
2. 确认本机已连通**实验室网络 / Tailscale**，可访问控制面地址 `http://<控制面地址>:8787`。

### 2. MCP 接入信息
- **服务地址（URL）**：`http://<控制面地址>:8787/mcp`
- **传输协议**：`Streamable HTTP`（JSON-RPC 2.0）
- **鉴权请求头**：`Authorization: Bearer <你的API_Key>`

### 3. 主流客户端配置（直接复制并替换地址与 Key）

#### Codex（`~/.codex/config.toml`）
```toml
[mcp_servers.gpu-lease]
url = "http://<控制面地址>:8787/mcp"
http_headers = { Authorization = "Bearer sk-alice-demo" }
```

#### Claude Code（CLI 一行添加，或写进项目 `.mcp.json`）
```bash
claude mcp add --transport http gpu-lease http://<控制面地址>:8787/mcp \
  --header "Authorization: Bearer sk-alice-demo"
```
或写入 `.mcp.json`：
```json
{
  "mcpServers": {
    "gpu-lease": {
      "type": "http",
      "url": "http://<控制面地址>:8787/mcp",
      "headers": {
        "Authorization": "Bearer sk-alice-demo"
      }
    }
  }
}
```

#### 通用 MCP JSON 配置（Cursor / Antigravity / Windsurf 等）
适用于支持 `mcpServers` + `url` + `headers` 的客户端：
```json
{
  "mcpServers": {
    "gpu-lease": {
      "url": "http://<控制面地址>:8787/mcp",
      "headers": {
        "Authorization": "Bearer sk-alice-demo"
      }
    }
  }
}
```

### 4. 平台提供的 7 个 MCP 工具

接入后 Agent 会自动获取工具定义与使用指引，共包含 7 个工具：

| 工具名 | 作用 | 常用参数 |
|---|---|---|
| `resource_overview` | 查看所有节点 GPU 型号、显存、利用率、`UNREGISTERED_BUSY` 告警、当前活跃租约、排队队列与未来预约排期 | `kind`（如 `"gpu"`） |
| `resource_request` | 申请 GPU 租约（**默认整卡独占 `exclusive`**；可选 `shared` 拼卡、按型号过滤、指定节点/卡号、全忙时自动排队、自助 `high` 插队） | `count`、`hours`、`priority`（`normal`/`spot`/`high`）、`reason`（自助 `high` 必填）、`share_mode`、`vram_gb`、`label_selector`、`preferred_node`、`resource_ids`、`task_name`、`wait_if_busy`、`queue_ttl_hours` |
| `resource_renew` | 为当前活跃租约延长时长（无人排队自由续租；有他人排队时允许最多累计 `max(2h, 原租期 × 25%)` 收尾加时并自动顺延排队者 TTL，遇他人预约自动截断至预约起点） | `lease_id`、`add_hours`（默认 `1.0`）、`reason`（可选简短原因） |
| `resource_release` | 释放已持有的租约，或取消排队中的请求（释放后按优先级+FIFO 自动晋升下一位排队者） | `lease_id` |
| `resource_history` | 查询历史租约记录（含活跃、排队、已释放），按时间倒序返回 | `user`、`node`、`kind`、`limit` |
| `resource_reserve` | 创建 L2 半硬预约（提前预约指定节点与卡号的未来时间窗，自动柔性避让、到点转正或转 `HIGH` 队首、不强杀拖堂任务） | `node`、`resource_ids`、`start_at`、`end_at` 或 `hours`、`task_name`、`reason` |
| `resource_cancel_reservation` | 取消尚未开始的 `SCHEDULED` 预约（本人或管理员） | `reservation_id` |

### 5. 到期提醒、定时唤醒与零安装阻塞订阅（纯远端 MCP）

不需要在自己电脑上安装任何额外二进制工具，`resource_request` 与 `resource_renew` 响应自带两套开箱即用的唤醒信息：
- **定时唤醒（长租约首选）**：返回中的 `recommended_wake_at`（活跃租约为到期前 10 分钟；排队请求为下次复查点）与 `recommended_wake_after_seconds`，直接交给 Agent 宿主的定时唤醒工具（如 `schedule_task`、`schedule`）定一次性闹钟，**零轮询、零 Token 浪费、零断连风险**。
- **单行 `curl` 事件阻塞订阅（排队 / `spot` / 无定时器默认首选）**：返回中同时附带一个单租约只读签名地址 `watch_url`（无需额外 `Authorization` 头，不可用于续租/释放/查其他租约）。在等待排队晋升（`QUEUED → ACTIVE`）、监听 `spot` 防抢占或无宿主定时器时，直接用每台机器自带的 `curl` 一行阻塞等待：
  ```bash
  curl -sSN "${watch_url}&mode=stream"
  ```
  控制面每 25 秒发送 1 字节空白保活，一旦触发到期提醒、抢占、释放或排队晋升，立刻输出完整 JSON 事件并正常退出（exit 0）；其中排队晋升（`QUEUED → ACTIVE`）事件会一并返回新租约的 `expires_at`、`recommended_wake_at`、`recommended_wake_after_seconds` 与刷新后的 `watch_url`（不再带 `was_queued=true`）。若收到 `EXPIRING_SOON` 后希望继续等待真正到期或抢占，附加 `&ignore_status=EXPIRING_SOON` 即可无缝续挂；若客户端强制要求 `--max-time` 且 `curl` 因超时以退出码 `28` 结束，同一签名 `watch_url` 在令牌过期前持续有效，直接重跑即可续连（或调 `resource_overview` 复核）；网络易抖动时也可省略 `&mode=stream` 使用 30 秒长轮询（无事件返回 `204`，有事件返回 `200` + JSON）。
- **可选（GPU 节点本机脚本）**：如果在 GPU 节点本机跑自动化脚本，也可使用节点已安装的 `gpu-lease-wait --lease-file "/run/gpu-leases/${USER}.json" --lease-id "<lease_id>"`。

### 6. 推荐：把用卡规范贴进 `AGENTS.md` / `CLAUDE.md`

为确保 Agent 每次跑实验都自觉遵守**“先查卡再申请、默认独占不撞车、用完立刻释放”**，建议把仓库内 `deploy/agent-rules/LAB-GPU-AGENTS.md` 中的规则（精简版如下）粘进你项目的 `AGENTS.md` 或 `CLAUDE.md`：

```markdown
## 实验室 GPU 使用规范（gpu-lease MCP）
1. 先看全局再申请：跑任何 GPU 任务前，先调用 `resource_overview(kind="gpu")` 查看各节点显卡型号、显存占用与 `UNREGISTERED_BUSY` 告警，避免撞上未登记进程。
2. 先申请再用卡：调用 `resource_request` 登记租约（默认 `share_mode="exclusive"` 整卡独占，直接省略即可；仅在明确需要多人拼卡时可选 `share_mode="shared"` 并填 `vram_gb`；全忙时可设 `wait_if_busy=true` 排队）。
3. 唤醒与订阅（无需本地工具）：拿到长租约后，优先按返回中的 `recommended_wake_at` 用宿主定时器（如 `schedule_task` / `schedule`）定一次闹钟；若需实时等待排队晋升或 `spot` 抢占事件，直接用返回中的 `watch_url` 执行 `curl -sSN "${watch_url}&mode=stream"` 阻塞监听，唤醒后再查 `resource_overview` 决定续租或释放。
4. 跑完即释放：实验结束、失败退出或放弃排队时，第一时间调用 `resource_release(lease_id)`；超时前可调 `resource_renew` 续租（有人排队时最多累计收尾加时 `max(2h, 原租期 × 25%)`，可填 `reason`；超限请保存 checkpoint 释放，或由人类去 Web 面板填理由协调）。
```

### 7. 配好后怎么指挥 Agent 用卡？（对话示例）
- **默认独占按型号申请**：`先用 gpu-lease 看看哪张 RTX PRO 6000 空着，帮我申请 1 张用 4 小时，任务名写 eval-sft，拿到卡号后再启动评测脚本。`
- **忙时自动排队**：`帮我申请 1 张卡跑 2 小时实验；如果现在全忙就开启 wait_if_busy 排队，拿到卡告诉我。`
- **可选共享拼卡**：`我只跑一个 8GB 的小模型推理，用 shared 模式（vram_gb=10）帮我申请 1 小时，跑完立刻调用 resource_release 释放。`

---

## 二、排队与用卡策略（半自觉 FIFO 机制）

为了让显卡周转顺畅、又不至于粗暴打断正在收尾的实验，平台采用 **「FIFO 排队 + 半自觉收尾加时」** 策略：

1. **全忙时排队（FIFO）**：
   - 目标卡全忙时，Web 面板可勾选 **全忙时排队等待**，MCP / REST 传 `wait_if_busy=true`（默认排队有效期 `queue_ttl_hours=24`，上限 168 小时 / 7 天）。
   - 排队请求计入个人并发上限（默认最多同时持有 4 条活跃+排队租约）；不想等了随时点 **取消排队** 或调 `resource_release(lease_id)`。
2. **释放自动晋升**：
   - 前序持卡人主动释放或到期释放后，系统按先来后到（FIFO）自动把空闲卡晋升给队首同学（状态自动变为 `ACTIVE`）。
3. **有人排队时的加时规则**：
   - **无人排队**：可随时通过面板 `+1h` 或 MCP `resource_renew` 自由续租。
   - **有人排队等待时**：
     - **AI Agent（MCP）**：最多允许累计 **`max(2h, 原租期 × 25%)` 收尾加时**（最低保底 2 小时，可附 `reason` 说明），并**自动顺延排队者的 `queue_ttl`**；超额后 MCP 续租会被拒绝，防止 Agent 无限续租霸卡。
     - **人类（Web 面板）**：若确实处于关键收尾阶段且超过自动收尾额度，可在 Web 面板**填写理由并确认加时**，理由会对全员公开显示，透明协商。
4. **疑似空转提醒与无人排队软超期**：
   - 如果一条活跃租约持续 **≥ 30 分钟**，且实机上报 **0 个计算进程、显存 < 512 MiB**，面板会自动标黄提示 **疑似空转**，提醒持卡人及时释放。
   - 当控制面开启 `--soft-overrun-when-uncontested=true`（默认开启）时，非 `spot` 活跃租约到期后若无人排队、无即将触发的他人预约且非空转，暂不强停；一旦有人申卡或排队立刻启动 10 分钟宽限期收尾。
5. **L2 半硬预约与 `HIGH` 优先插队**：
   - 在 Web 面板「未来预约排期」或通过 MCP `resource_reserve` 可预约未来时间窗；新申请与续租会自动柔性避让，到点直接激活（抢占 `spot`）或转 `HIGH` 队首排队（绝不强杀正在跑的 `normal` 任务）；预约激活后若空转超 30 分钟自动回收。
   - 遇紧急实验时，普通用户可自助选择 `priority="high"`（需填写理由并在面板高亮公示，默认每 7 天限 2 次、单次 ≤ 6h，只插队首不强杀运行中的 `normal`；管理员不受限）。

---

## 三、Web 面板速查（人类查看与手动操作）

浏览器打开 `http://<控制面地址>:8787`，随时可视化看卡或手动登记：

1. **登录**：在页面右上角粘贴个人 API Key，点击 **连接**（浏览器会自动记住，下次免输入）。
2. **看懂 4 种状态**（页面顶部 **GPU 资源总览**）：

| 状态 | 含义 | 能不能申请 |
|---|---|---|
| **空闲** | 没人在用，也没有租约 | 可以直接申请 |
| **已租用 / 共享中** | 已被登记使用（卡片显示租用人与到期时间） | 独占卡需等释放或开启排队；共享卡剩余显存够可拼卡 |
| **实机占用** | 机器上正在跑进程，但未在平台登记 | 先看显存占用或在群里确认，避免撞车 |
| **离线** | 节点暂时失联 | 暂不可申请 |

3. **申请用卡（两种方式）**：
   - **点卡直选**：直接点击某张空闲 GPU 卡片，表单自动填好节点、型号与卡号，选好时长（`1h / 2h / 4h / 8h / 24h`）和任务名提交即可。
   - **按型号自动挑卡**：在「申请租约」的 **类型** 下拉框选 GPU 型号、填卡数/时长/任务名、留空指定节点，系统自动分配空闲同型号卡；若全忙可勾选 **全忙时排队等待**。
   - **独占 vs 共享**：正式训练/大模型/压测选 **独占（默认）**；轻量调试或小模型推理选 **共享** 并填预计显存（GB）拼卡。
4. **管理活跃租约与排队队列**：在 **活跃租约** 区域可看实时倒计时与 **疑似空转** 提醒，支持 **`+1h`** 延长（有人排队超过自动收尾额度时需填理由确认）、**`-1h`** 缩短，跑完务必第一时间点 **释放**；**排队队列** 可查看等待顺序或随时取消排队。
5. **留言板与主题回复**：页面底部有 **留言板 · 优化建议**，支持发帖、在主题下追加回复，以及删除自己的留言。

---

## 四、常见问题（FAQ）

1. **忘记 API Key 怎么办？**
   控制面只保存 Key 的加密哈希，无法找回原 Key。直接找管理员重置一把新 Key 覆盖即可（旧 Key 会立即失效）。
2. **租约到期了但任务还没停，会直接杀我进程吗？**
   当前实验室处于**登记观察模式（`audit`）**，到期不会强杀进程，但面板会标红提醒；请尽量主动续租（MCP `resource_renew` 或面板 `+1h`）或跑完及时释放，一起维护用卡秩序。
3. **申请完租约后怎么指定只用那张卡？**
   登录对应节点跑任务时，请显式限定申请到的卡号（例如设置 `CUDA_VISIBLE_DEVICES=0`），不要误占同机其他未申请的卡。
4. **不想配 MCP / 面板，能在终端直接 `curl` 查卡吗？**
   可以，用同一把 API Key 调 REST 接口即可：
   ```bash
   export LEASE_URL="http://<控制面地址>:8787"
   export LEASE_KEY="sk-alice-demo"

   # 查看所有 GPU 状态与活跃/排队租约
   curl -s "$LEASE_URL/api/overview?kind=gpu" -H "Authorization: Bearer $LEASE_KEY"
   ```

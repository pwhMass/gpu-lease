# REST API、CLI 与 MCP 接入指南

本文档面向脚本集成、管理员自动化以及 AI Agent（MCP 客户端）接入。

---

## 1. 鉴权与通用限制

- 除 `/`（Web 面板）、`/health` 与 `GET /mcp`（元信息）外，所有接口均要求请求头：
  ```text
  Authorization: Bearer <your-token>
  ```
- 核心参数上限（服务端强制校验）：
  - 单次申请时长 `hours`：`(0, 168]`（最长 7 天）；续租后总剩余时长上限 `336` 小时（14 天）。
  - 排队等待上限 `queue_ttl_hours`：默认 `6` 小时，最大 `24` 小时。
  - 任务名 `task_name`：最多 `128` 字符。
  - 共享模式单卡默认最多 `4` 个并发槽位，且受总显存预算约束。

---

## 2. REST API 速查

| 方法与路径 | 权限 | 说明 |
| :--- | :--- | :--- |
| `GET /health` | 公开 | 健康检查，返回 `{"status":"ok"}` |
| `GET /api/me` | 登录用户 | 返回当前用户信息（`platform_user`、`is_admin`、`max_concurrent`） |
| `GET /api/auth/verify` | 登录用户 | 供外部网关 / Caddy `forward_auth` 复用鉴权，返回响应头 `X-Lab-User` |
| `GET /api/overview?kind=gpu` | 登录用户 | 全集群节点状态、GPU 型号/显存/利用率、`UNREGISTERED_BUSY`、`active_leases`、`queued_leases` |
| `POST /api/leases/request` | 登录用户 | 申请租约（支持按型号筛选、指定节点/卡号、共享模式、忙时 FIFO 排队） |
| `POST /api/leases/:id/renew` | 持有人 / 管理员 | 调整租期：`add_hours > 0` 续期，`add_hours < 0` 缩短租期 |
| `POST /api/leases/:id/release` | 持有人 / 管理员 | 释放活跃租约或取消排队，并自动晋升下一条匹配的排队请求 |
| `GET /api/leases/history` | 登录用户 | 查询历史记录（支持 `?user=&node=&kind=&limit=50`） |
| `GET /api/feedback?limit=50` | 登录用户 | 获取留言板列表（按时间倒序） |
| `POST /api/feedback` | 登录用户 | 发布留言（`category`: `suggestion` / `feature` / `bug`，`content` 必填） |
| `DELETE /api/feedback/:id` | 作者 / 管理员 | 删除指定留言 |
| `POST /api/admin/users` | 管理员 | 创建或覆盖用户与 Token（`platform_user`, `token`, `is_admin`, `max_concurrent`） |
| `POST /api/admin/bindings` | 管理员 | 绑定平台用户到节点 Linux 用户名（`platform_user`, `node`, `linux_username`） |
| `POST /api/node/sync` | 管理员 | `gpu-lease-agent` 节点心跳、资源/遥测上报与本机活跃租约拉取 |

### 关键请求示例

#### 按 GPU 型号申请 + 忙时排队
```bash
curl -s -X POST "http://<control-plane>:8787/api/leases/request" \
  -H "Authorization: Bearer sk-alice-demo" \
  -H "Content-Type: application/json" \
  -d '{
    "kind": "gpu",
    "count": 1,
    "hours": 4,
    "priority": "normal",
    "share_mode": "exclusive",
    "label_selector": {"model": "NVIDIA RTX PRO 6000 Blackwell"},
    "task_name": "sft-run-1",
    "idempotency_key": "alice-sft-run-1",
    "wait_if_busy": true,
    "queue_ttl_hours": 6
  }'
```
- 立即拿到卡时返回 `granted: true`；若进入排队，返回 `granted: false, queued: true` 且 `lease.status == "QUEUED"`。
- 精确选卡可传 `"preferred_node": "gpu-node-1", "resource_ids": ["0"]`；共享拼卡可设 `"share_mode": "shared", "vram_gb": 8`。

#### 续期（正数）与缩短租期（负数）
```bash
# 延长 1 小时（若已有其他用户排队，续期会被拒绝）
curl -s -X POST "http://<control-plane>:8787/api/leases/<lease_id>/renew" \
  -H "Authorization: Bearer sk-alice-demo" \
  -H "Content-Type: application/json" \
  -d '{"add_hours": 1.0}'

# 缩短 1 小时（负数仅 REST 接口支持，与 Web 面板 -1h 按钮一致）
curl -s -X POST "http://<control-plane>:8787/api/leases/<lease_id>/renew" \
  -H "Authorization: Bearer sk-alice-demo" \
  -H "Content-Type: application/json" \
  -d '{"add_hours": -1.0}'
```

#### 留言板
```bash
# 发布建议
curl -s -X POST "http://<control-plane>:8787/api/feedback" \
  -H "Authorization: Bearer sk-alice-demo" \
  -H "Content-Type: application/json" \
  -d '{"category": "suggestion", "content": "希望能按显存大小排序显示卡片"}'

# 查看与删除
curl -s "http://<control-plane>:8787/api/feedback?limit=20" -H "Authorization: Bearer sk-alice-demo"
curl -s -X DELETE "http://<control-plane>:8787/api/feedback/1" -H "Authorization: Bearer sk-alice-demo"
```

---

## 3. CLI 速查（`gpu-lease-ctl` & `gpu-lease-wait`）

### `gpu-lease-ctl`（控制面本地直连 SQLite）
所有子命令均通过 `--db /var/lib/gpu-lease/state.db` 指定数据库路径：

```bash
DB=/var/lib/gpu-lease/state.db

# 用户与跨机 Linux 账号绑定
gpu-lease-ctl --db $DB add-user alice --token sk-alice-demo --max-concurrent 4
gpu-lease-ctl --db $DB bind alice gpu-node-1 alice_linux

# 查看集群总览与历史
gpu-lease-ctl --db $DB overview --kind gpu
gpu-lease-ctl --db $DB history --user alice --limit 20

# 本地直接申请 / 续约 / 释放
gpu-lease-ctl --db $DB request --user alice --count 1 --hours 2 \
  --model "NVIDIA GeForce RTX 5060 Ti" --share-mode shared --vram-gb 8 --task debug
gpu-lease-ctl --db $DB renew <lease_id> --add-hours 1
gpu-lease-ctl --db $DB release <lease_id>

# 手动推进一次状态机（正常由 server 后台每 5 秒自动推进）
gpu-lease-ctl --db $DB tick

# 本地测试用：写入演示拓扑（单机 4 卡 / 多机 6 节点）
gpu-lease-ctl --db /tmp/demo.db seed-demo
gpu-lease-ctl --db /tmp/demo.db seed-lab
```

### `gpu-lease-wait`（节点侧零开销事件监听）
在 `enforce` 模式下，Agent 会原子更新 `/run/gpu-leases/<linux_user>.json`。AI Agent 或长训练脚本可在后台挂起监听，无需轮询控制面：

```bash
gpu-lease-wait --lease-file "/run/gpu-leases/${USER}.json" --lease-id "<lease_id>" --poll-secs 2
```
当租约进入即将到期预警、宽限期、被抢占或已释放时，进程打印包含 `event` 与 `next_actions` 的 JSON 并自动退出。

---

## 4. MCP 接入（Streamable HTTP `POST /mcp`）

`gpu-lease-server` 原生实现 MCP Streamable HTTP（JSON-RPC 2.0，协议版本 `2025-03-26`），在 `initialize` 中内置工作流 `instructions`，每个工具均带标准 `annotations`。

### 可用工具列表

| 工具名 | 作用 | 关键参数 |
| :--- | :--- | :--- |
| `resource_overview` | 查看节点、GPU 型号、显存/利用率、活跃与排队租约 | `kind`（可选，如 `"gpu"`） |
| `resource_request` | 申请租约或进入 FIFO 排队 | `kind`, `count`, `hours`, `priority`(`normal`/`spot`), `share_mode`(`exclusive`/`shared`), `vram_gb`, `label_selector`, `preferred_node`, `resource_ids`, `task_name`, `idempotency_key`, `wait_if_busy`, `queue_ttl_hours` |
| `resource_history` | 查询历史租约（最新优先） | `user`, `node`, `kind`, `limit`（默认 20，最大 500） |
| `resource_renew` | 延长活跃租约（他人排队时拒续） | `lease_id`（必填）, `add_hours`（必填范围 `(0, 168]`，默认 `1.0`） |
| `resource_release` | 释放租约或取消排队并自动晋升队列 | `lease_id`（必填） |

### MCP 客户端配置示例
适用于支持 Streamable HTTP 的 MCP 客户端（如 Codex / Claude Code / 兼容客户端）：

```json
{
  "mcpServers": {
    "gpu-lease": {
      "url": "http://<control-plane>:8787/mcp",
      "headers": {
        "Authorization": "Bearer sk-alice-demo"
      }
    }
  }
}
```

### 直接用 `curl` 调试 MCP
```bash
# 1. 初始化并查看 instructions
curl -s -X POST "http://<control-plane>:8787/mcp" \
  -H "Authorization: Bearer sk-alice-demo" -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}'

# 2. 调用 resource_overview
curl -s -X POST "http://<control-plane>:8787/mcp" \
  -H "Authorization: Bearer sk-alice-demo" -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"resource_overview","arguments":{"kind":"gpu"}}}'
```

AI Agent 日常协作规范可直接复用 [deploy/agent-rules/LAB-GPU-AGENTS.md](../deploy/agent-rules/LAB-GPU-AGENTS.md)。

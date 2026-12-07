# 实验室 GPU 租约协作规范（可放到共享目录 AGENTS.md / Agent 提示词中）

1. **先看全局再申请**：运行任何需要 GPU 的训练/评测前，先调用 MCP 工具 `resource_overview(kind="gpu")` 查看各节点 GPU 型号（`labels.model`）、显存占用、是否标记 `UNREGISTERED_BUSY` 以及当前 `active_leases` / `queued_leases`，避免误撞未登记进程。
2. **用卡前先申请（默认独占，支持共享与排队）**：调用 `resource_request(kind="gpu", count=<卡数>, hours=<时长>, label_selector=<可选型号过滤>, task_name=<任务名>, idempotency_key=<唯一键>)`（默认 `share_mode="exclusive"` 整卡独占，省略即可；仅在明确需要多人拼卡时可选 `share_mode="shared"` 并填 `vram_gb`；若当前全忙，可设 `wait_if_busy=true`、`queue_ttl_hours=<默认6h>` 进入轻量 FIFO 排队，持卡人释放后自动晋升，放弃排队直接调 `resource_release(lease_id)`）。
3. **可选后台监听（本机文件 / 远程长轮询通用）**：拿到 `lease_id`（活跃或排队中均可）后，可用后台 Shell 命令运行：
   ```bash
   # GPU 节点本机（audit / enforce 通用）
   gpu-lease-wait --lease-file "/run/gpu-leases/${USER}.json" --lease-id "<lease_id>"
   # 远程主机（30s HTTP 长轮询，支持 GPU_LEASE_SERVER / GPU_LEASE_TOKEN 环境变量或 --token-file）
   gpu-lease-wait --server "<SERVER_URL>" --token-file "<TOKEN_FILE>" --lease-id "<lease_id>"
   ```
   无需手动轮询。当该后台命令退出并打印决策 JSON 时：
   - 若 `can_renew == true` 且训练未结束：调用 `resource_renew` 续租（无人排队自由续租；有人排队时最多累计收尾加时 2 小时，可附可选 `reason`，并自动顺延排队者 `queue_ttl`；超限后需保存 checkpoint 释放或由人类在 Web 面板填理由确认），然后重新挂一次 `gpu-lease-wait`。
   - 若 `can_renew == false` 或进入 `GRACE_PERIOD`：立即向训练进程发 `SIGUSR1` 保存 checkpoint，确认落盘后调用 `resource_release`。
4. **用完即释放**：实验提前完成后，立刻调用 `resource_release(lease_id)`，让空闲卡立即晋升给排队同学或回流推理服务。

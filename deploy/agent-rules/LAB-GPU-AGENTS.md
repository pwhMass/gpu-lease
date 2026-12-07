# 实验室 GPU 租约协作规范（可放到共享目录 AGENTS.md / Agent 提示词中）

1. **先看全局再申请**：运行任何需要 GPU 的训练/评测前，先调用 MCP 工具 `resource_overview(kind="gpu")` 查看各节点 GPU 型号（`labels.model`）、显存占用、是否标记 `UNREGISTERED_BUSY` 以及当前 `active_leases` / `queued_leases`，避免误撞未登记进程。
2. **用卡前先申请（默认独占，支持共享与排队）**：调用 `resource_request(kind="gpu", count=<卡数>, hours=<时长>, label_selector=<可选型号过滤>, task_name=<任务名>, idempotency_key=<唯一键>)`（默认 `share_mode="exclusive"` 整卡独占，省略即可；仅在明确需要多人拼卡时可选 `share_mode="shared"` 并填 `vram_gb`；若当前全忙，可设 `wait_if_busy=true`、`queue_ttl_hours=<默认6h>` 进入轻量 FIFO 排队，持卡人释放后自动晋升，放弃排队直接调 `resource_release(lease_id)`）。
3. **到期/排队定时唤醒（纯远端 MCP，零本地工具）**：`resource_request` 和 `resource_renew` 均会返回 `recommended_wake_at`（活跃租约为到期前 10 分钟，排队请求为下次复查点）与 `recommended_wake_after_seconds`。长任务或排队等待时，优先用宿主自带定时唤醒工具（如 `schedule_task` / `schedule`）在 `recommended_wake_at` 触发一次唤醒，避免循环轮询；唤醒后再调 `resource_overview` 决定续租或停服释放。（若直接运行在 GPU 节点本机，也可选用 `gpu-lease-wait --lease-file "/run/gpu-leases/${USER}.json" --lease-id "<lease_id>"`。）
4. **用完即释放**：实验提前完成后，立刻调用 `resource_release(lease_id)`，让空闲卡立即晋升给排队同学或回流推理服务。

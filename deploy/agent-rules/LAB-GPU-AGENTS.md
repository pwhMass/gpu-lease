# 实验室 GPU 租约协作规范（可放到共享目录 AGENTS.md / Agent 提示词中）

1. **先看全局再申请**：运行任何需要 GPU 的训练/评测前，先调用 MCP 工具 `resource_overview(kind="gpu")` 查看各节点 GPU 型号（`labels.model`）、显存占用、是否标记 `UNREGISTERED_BUSY` 以及当前 `active_leases` / `queued_leases`，避免误撞未登记进程。
2. **用卡前先申请（支持排队与型号筛选）**：调用 `resource_request(kind="gpu", count=<卡数>, hours=<时长>, share_mode="exclusive"|"shared", vram_gb=<共享显存GB>, label_selector=<可选型号过滤>, task_name=<任务名>, idempotency_key=<唯一键>)`（轻量调试/小模型推理推荐 `share_mode="shared"` 按需拼卡，重型训练/压测用 `exclusive` 独占；若当前全忙，可设 `wait_if_busy=true`、`queue_ttl_hours=<默认6h>` 进入轻量 FIFO 排队，持卡人释放后自动晋升，放弃排队直接调 `resource_release(lease_id)`）。
3. **启动后台监听**：拿到 `lease_id` 并启动长训练后，立刻用后台 Shell 命令运行：
   ```bash
   gpu-lease-wait --lease-file "/run/gpu-leases/${USER}.json" --lease-id "<lease_id>"
   ```
   无需手动轮询。当该后台命令退出并打印决策 JSON 时：
   - 若 `can_renew == true` 且训练未结束：调用 `resource_renew` 续租（若已有他人排队续租会被拒绝），然后重新挂一次 `gpu-lease-wait`。
   - 若 `can_renew == false` 或进入 `GRACE_PERIOD`：立即向训练进程发 `SIGUSR1` 保存 checkpoint，确认落盘后调用 `resource_release`。
4. **用完即释放**：实验提前完成后，立刻调用 `resource_release(lease_id)`，让空闲卡立即晋升给排队同学或回流推理服务。

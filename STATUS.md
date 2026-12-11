# STATUS.md — gpu-lease

更新日期：2026-12-11

## 当前状态
- 核心功能完整：`gpu-lease-server`（中心控制面 / Web UI / Admin 利用率看板 / REST / MCP / ForwardAuth）、`gpu-lease-agent`（Pull-only 节点守护进程，`audit` 只读灰度与 `enforce` cgroups + 可选 Docker GPU 门禁）、`idle-llm-runner`（空闲推理 Spot Runner）、`gpu-lease-ctl` 与 `gpu-lease-wait`。
- 调度与治理能力齐备：独占/共享拼卡、轻量 FIFO 排队（`HIGH > NORMAL > SPOT`）、L2 半硬预约、可配置无人排队软超期、TOML 三层模板化策略引擎（含热重载与临时单人特批）、60s 滑窗 GPU/显存遥测与 Admin GPU 利用效率看板。
- 文档结构清晰：`README.md`（极简入口）+ `docs/user-guide.md`（MCP 置顶 + 排队与预约策略 + Web 面板）+ `docs/install.md`（安装手册）+ `docs/features.md`（详细功能手册）+ `config/policies.example.toml`（策略示例），全量脱敏。

## 最近变更
- 2026-12-11：**调度与门禁边界加固**
  - Docker GPU 门禁加固：规范化请求路径（防 absolute-form/`%XX`/`.`/`..`/NUL 绕过）、十进制 major 号校验 NVIDIA cgroup 规则、词法 + `canonicalize` 真实路径拦截危险绑定与符号链接设备挂载、拦截大小写变体冲突 `Labels` 键与 `Env: null` 绕过；软超期合法持有人在 `docker-guard` 快照中使用 `grace_ends_at` 避免误拒。
  - 调度与预约边界：排队晋升严格避让/截断临近 L2 预约并校验多卡单节点容量；软超期宽限期触发按候选资源精准收敛并在 `wait_if_busy=false` 时同样唤醒长连接；`create_reservation` 强制 `start_at >= now + 10m` 且覆盖 `QUEUED`/`ACTIVATED` 防重叠；幂等重放豁免重复扣减自助 `HIGH` 配额；拒绝 0 秒续租调整。
  - `idle-llm-runner`：状态文件丢失或连续不可读超过 `SYNC_GRACE` 时主动摘流、停机并释放 Spot 租约，防租约泄漏与无租约挂起。
- 2026-12-09：**TOML 策略引擎、滑窗遥测与异步安全清场**
  - 新增 `src/policy.rs` 与 `config/policies.example.toml`，支持 `[defaults]` / `[templates.*]`（含 `extends`） / `[users.*]` / `[users.*.temp]` 三层策略与 5s 自动热重载、无竞争滑动窗口续租上限及可选有竞争空转续租拦截。
  - `gpu-lease-agent` 新增 `--docker-stop-timeout-secs`（默认 30s 异步去重停机，不阻塞 5s 心跳）与 `--telemetry-window-secs`（默认 60s 滑窗聚合，含 `utilization.memory`），新租约前 60s 隔离旧滑窗峰值。
- 2026-12-08：**L2 半硬预约、Admin GPU 利用率看板与体验增强**
  - 新增 L2 半硬预约（REST `/api/reservations` + MCP `resource_reserve` / `resource_cancel_reservation`）、可配置软超期、自助 `HIGH` 配额与多 `HIGH` 冲突提醒、连续 `idle_since` 空转检测。
  - 新增独立模块 `src/analytics.rs` 与 Admin 专属 `/admin/analytics` 看板（区分已租显存空占与 Spot/无租约常驻显存，支持单段租期点击展开时间折线图）。
  - 放宽排队 TTL 至默认 24h / 上限 168h，有竞争 MCP 自动加时改为 `max(2h, 原租期 × 25%)`；默认并发上限改为 `0`（不限）并增强门禁 403 排查提示。

## 下一步
1. 持续完善策略模板与多卡节点隔离体验，按需补充 GPU UUID 映射与 Webhook 主动通知能力。

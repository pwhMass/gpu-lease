# GPU 调度策略模板与排队规则设计讨论稿（RFC）

- **状态**：讨论与调研中（策略引擎代码已合入主干，**尚未在生产环境启用配置文件或调整默认参数**，待团队负载调研后再拍板上线）
- **更新日期**：2026-12-09
- **关联实现**：`src/policy.rs`、`src/store.rs`、`src/gateway.rs`、`config/policies.example.toml`、`tests/policy_tests.rs`

---

## 1. 当前现状

### 1.1 已落地的代码能力（主干已合入，测试 189/189 通过）
1. **TOML 策略引擎（`src/policy.rs`）**：
   - 支持三层继承 + 临时单人特批：`程序内置默认值` < `[defaults]` < `[templates.<name>]`（支持 `extends` 继承）< `[users.<name>]`（永久配置）< `[users.<name>.temp]`（临时特批，带 `until` 截止时间与 `reason`）。
   - 支持 `--policy-file` / `GPU_LEASE_POLICY_FILE`，后台每 5 秒 tick 自动检测文件变化热重载；提供 Admin API `GET /api/admin/policy`、`POST /api/admin/policy/reload`，以及在 `GET /api/me` 返回 `effective_policy`。
   - 严格校验（循环继承、未知模板、非法时间/数值）；重载失败时记录警告并保留上一份有效配置，绝不中断运行中租约。
2. **续租与防刷能力（`src/store.rs`）**：
   - **无竞争滑动窗口续租上限**：当 `max_lease_hours > 0` 时，无竞争续租后的 `new_expires_at` 不超过 `now + max_lease_hours`（防刚申完卡连点续租刷出多天，同时绝不缩短已有存量长租约）。
   - **可选有竞争空转拦截续租**：`contested_renew_block_idle_secs`（内置默认 `0` 关闭），仅在有人排队且卡已连续空转满阈值时拦截自动续租，不中断运行中任务，Web 面板填理由突破口子保留。
3. **Admin GPU 利用效率看板（`/admin/analytics`）**：
   - 已区分「正式租约显存空占」与「Spot / 无租约常驻显存」，支持每段租期点击展开按时间折线图，为制定参数提供实测数据支撑。

### 1.2 生产环境当前行为（未改动）
- 控制面暂未启用 `--policy-file`，100% 沿用程序内置默认行为：
  - 不额外限制 `max_lease_hours`（仅受全局硬上限 168h 约束）；
  - 无人排队软超期仍为开启（连续空转 30 分钟回收）；
  - L2 预约防爽约 30 分钟；
  - 同优先级排队为纯 FIFO（`HIGH > NORMAL > SPOT`，同档先来先得）。

---

## 2. 核心不变量（已达成共识的底层原则）

1. **保持 3 档优先级，语义 100% 一致**：
   - **`SPOT`**：捡漏档，5 秒宽限随时可被 `NORMAL` / `HIGH` 抢占。
   - **`NORMAL`**：正式档，**原定租期内绝不被任何其他用户抢占**（不引入“高优抢占普通”的破窗特例，保证人与 AI Agent 预期一致）。
   - **`HIGH`**：高优插队档，**只决定排队排在所有 `NORMAL` 最前面**，绝不强杀正在正常租期内的 `NORMAL`。
2. **不拿空转检测当主杀手**：
   - 正常租期内绝不因空转自动杀进程；空转检测只用于 Admin 看板观测与提醒，防忘释放靠「明确到期时间 + 显式续租」。

---

## 3. 目标策略配置体系（TOML 三层 + 临时特批）

### 3.1 继承与覆盖顺序
```text
程序内置默认值 < [defaults]（主模板）< [templates.<角色>]（含 extends）< [users.<人>]（永久）< [users.<人>.temp]（临时）
```

### 3.2 临时特批（`[users.<name>.temp]`）的过期语义
- `until = "YYYY-MM-DD"` 按北京时间当天 `23:59:59+08:00` 失效（也支持完整 RFC3339 精确到秒）。
- **过期后自动收回**：仅 `.temp` 失效，无缝回退到该用户的永久 `[users.<name>]` 配置（或 `default_template`），**无需人工记着回来删配置**。
- **存量租约绝不受影响**：如果用户在截止日当天拿到了 72 小时租约，过了截止日零点后：
  - 已在跑的 72 小时租约照常运行至原定 `expires_at`，绝不被强杀或截断；
  - 截止日之后的新申请、续租、新预约立刻按回退后的永久配置校验。

### 3.3 推荐默认参考配置（可直接作为 `/etc/gpu-lease/policies.toml` 起点）

> 以下为结合前文讨论整理的**完整默认参考配置**（以推理/评测 + AI Agent 日常迭代为主、兼顾 deadline 快速通道与跨天实验特批；带 `← 待调研微调` 注释的数值在收集完群问卷后按需微调即可直接上线）。

```toml
# 实验室 GPU 策略模板参考配置（草稿，待问卷确认后启用）
default_template = "normal"

# =========================================================
# 1. 全局主模板（兜底基线）
# =========================================================
[defaults]
allowed_priorities = ["spot", "normal", "high"]
max_lease_hours = 4.0                  # ← 待调研微调：4.0（推荐，流转快）或 6.0（照顾过夜）
max_contested_renew_hours = 2.0        # ← 待调研微调：2.0（照顾实验时长难估）或 1.0
contested_renew_ratio = 0.25           # 与保底 2.0h 取较大值（4h*0.25=1h < 2h，实际生效 2h）
grace_period_secs = 600                # NORMAL / HIGH 到期宽限 10 分钟
spot_grace_period_secs = 5             # SPOT 抢占/到期宽限 5 秒
allow_soft_overrun = false             # 关闭模糊软超期，改用明确到期 + 显式滑动续租
soft_overrun_idle_secs = 900           # 若个别模板开启软超期，默认连续空转 15 分钟回收
reservation_noshow_secs = 900          # ← 待调研微调：预约防爽约 15 分钟（现行 1800s）
allow_reserve = true
max_reserve_hours = 6.0                # 普通用户单次最多预约 6 小时
high_weekly_quota = 2                  # 非管理员每 7 天自助 HIGH 最多 2 次
high_max_hours = 6.0                   # 非管理员单次自助 HIGH 最长 6 小时
max_concurrent = 0                     # 0 = 不限制并发租约数
max_queue_ttl_hours = 168.0            # 排队最长有效期 7 天
contested_renew_block_idle_secs = 0    # 0 = 关闭，尊重主动续租（按需可设 900 防死循环脚本）

# =========================================================
# 2. 四个预设角色模板
# =========================================================

# 捡漏 / 空闲推理模板：仅允许 SPOT，5 秒让位
[templates.spot]
allowed_priorities = ["spot"]
max_lease_hours = 24.0
max_contested_renew_hours = 0.0
contested_renew_ratio = 0.0
spot_grace_period_secs = 5
allow_soft_overrun = false
allow_reserve = false

# 默认科研用户模板：短租期 + 滑动窗口无限续租 + 有竞争 2h 收尾
[templates.normal]
allowed_priorities = ["spot", "normal", "high"]
max_lease_hours = 4.0                  # ← 待调研微调：3.0 / 4.0 / 6.0
max_contested_renew_hours = 2.0        # ← 待调研微调：1.0 / 2.0
allow_soft_overrun = false
allow_reserve = true
max_reserve_hours = 6.0
high_weekly_quota = 2
high_max_hours = 6.0

# 赶论文 deadline 快速通道（适合间歇跑批，仍不抢占运行中的 NORMAL）
[templates.deadline]
extends = "normal"
max_lease_hours = 8.0                  # 单次可申 8h，仍鼓励用完释放
max_contested_renew_hours = 2.0
max_reserve_hours = 24.0               # 可提前预约更长黄金时段
high_weekly_quota = 20                 # 放宽自助 HIGH 队首优先配额
high_max_hours = 8.0

# 跨天不可中断实验特批模板（如 5GC / 连续大训，通常配合 .temp + until 临时授予）
[templates.long_run]
extends = "normal"
max_lease_hours = 168.0                # 单次最长 7 天
max_contested_renew_hours = 4.0
max_reserve_hours = 72.0
grace_period_secs = 900                # 大任务写盘慢，宽限给到 15 分钟

# 管理员模板（未在 [users] 显式指定的管理员自动匹配）
[templates.admin]
allowed_priorities = ["spot", "normal", "high"]
max_lease_hours = 0.0                  # 0 = 不额外限制
max_reserve_hours = 0.0
max_concurrent = 0
allow_reserve = true
allow_soft_overrun = true

# =========================================================
# 3. 单人永久配置与临时特批示例（占位名，上线时替换为真实账号）
# =========================================================
[users.idle_llm]
template = "spot"

[users.alice]
template = "normal"
max_concurrent = 2

[users.alice.temp]
template = "long_run"
max_lease_hours = 72.0
until = "2026-12-28"
reason = "论文 deadline 跨天实验"

[users.bob.temp]
template = "deadline"
until = "2026-12-20"
reason = "投稿前批量评测快速通道"
```

---

## 4. 续租、时分复用与回收机制（拟采用）

1. **关闭模糊的软超期（`allow_soft_overrun = false`）**：
   - `expires_at` 即真实到期时间；跑完忘释放不再续租，到点自动进宽限期（默认 10 分钟）回收，彻底消除对“软超期空转判定”的依赖。
2. **无人排队：滑动窗口无限续租**：
   - 真在用卡的用户 / AI Agent 可无限次顺滑往后延；
   - 受滑动上限约束 `new_expires_at <= now + max_lease_hours`，防刚申完卡连点续租刷出 7 天（且绝不缩短已有存量长租约）。
3. **有人排队：保留收尾加时（照顾科研实验时长难估）**：
   - 有人排队时，原持有人仍享有收尾加时额度（拟 `1h` 或 `2h`），到期后 10 分钟宽限优雅交棒，自动实现公平时分复用；
   - 尊重“主动续租 = 有真实需求”，`contested_renew_block_idle_secs` 默认保持 `0`（关闭），仅作为未来防无人值守死循环续租脚本的可选开关；
   - Web 面板保留人工填理由突破的极端兜底。

---

## 5. 预设 4 个角色模板（草案）

| 模板 | 定位 | 关键特征 |
| :--- | :--- | :--- |
| **`spot`** | 空闲推理 / 可断点续训后台批量 | 仅 `SPOT`，禁预约/软超期，宽限 `5s`，单次上限 `24h` |
| **`normal`**（默认） | 日常实验 / 推理评测 / AI Agent | 短租期（待调研定 `3h`/`4h`/`6h`）+ 滑动无限续租 + 有竞争收尾加时 + 周 2 次自助 `HIGH` + L2 预约 |
| **`deadline`** | 赶论文 deadline（间歇跑批快速通道） | 继承 `normal`，放宽单次租期（如 `6h–8h`）、**免配额 `HIGH` 队首优先** + 更长 L2 预约（如 `24h`），同样不抢占 `NORMAL` |
| **`long_run`** | 跨天不可中断实验（如长周期系统联调/大训） | 继承 `normal`，放宽单次租期至 `72h–168h`，通过 `[users.xxx.temp]` + `until` 临时授予、到期自动收回 |

---

## 6. 备用演进方案（按需启用，现阶段暂不引入复杂度）

### 6.1 备用方案 A：明牌多因子排队分（Fairshare + 短请求优先 + Age 防饿死）

> **为什么现阶段先保留 FIFO、把此方案作备用**：在 6–10 人的熟人小实验室里，透明易懂的 FIFO 理解成本最低；当前多数卡并不拥挤，单靠「短租期 + 滑动续租 + 有竞争收尾加时」即可实现公平轮转。**当未来长期出现多人同时排同一张紧俏卡、且出现大户反复抢先排队垄断时**，再启用本方案。

- **严格前置不变量**：依然保证 `HIGH` 永远排在所有 `NORMAL` 前面；多因子打分**仅在同优先级档位内部**排序。
- **明牌公式（可心算、在 Web 队列每行公开拆解）**：

$$\text{同档排队分} = -\underbrace{\text{近7天非SPOT卡·时} \times w_{\text{usage}}}_{\text{Fairshare：用得越多分越低}} - \underbrace{\text{本次申请小时数} \times w_{\text{dur}}}_{\text{短调试优先：申得越短分越高}} + \underbrace{\text{已排队小时数} \times w_{\text{wait}}}_{\text{Age 补偿：等得越久分越高，防饿死}}$$

- **关键配套规则**：
  1. **`SPOT` 零账单激励**：跑 `SPOT` 的卡·时**不计入**「近 7 天非 SPOT 卡·时」，鼓励大家把可断点任务放进 `SPOT` 填满空档。
  2. **防钻空子**：配合滑动窗口续租与有竞争收尾加时，即使故意申 0.5h 骗短任务优先，有竞争时也无法无限延下去。
  3. **参考权重示例**（可在 `[queue]` 配置中开关与调节）：`w_usage = 1.0`、`w_dur = 3.0`、`w_wait = 4.0`。
     - 大户 vs 新人：A 近 7 天用 30h、B 用 2h，同申 4h → B 高 28 分，B 先上卡；
     - 短调试 vs 长训：C 申 0.5h、D 申 6h（近期用量相近）→ C 高 16.5 分，C 先测完走人；
     - 防饿死：A 每多等 1h 加 4 分，等一阵子必然追上排到队首。
  4. **界面透明化要求**：启用时必须在 Web 排队列表与 MCP 响应中明文展示得分拆解（如 `近7天用 4h · 申 2h · 已等 0.5h`），杜绝黑盒观感。

### 6.2 备用方案 B：到期与排队主动通知（Webhook）
- 目前数据库已预留 `users.webhook_url` 字段但尚未接入主动推送。
- 若正式关闭软超期，接入「到期前 15 分钟提醒续租 / 排队轮到通知 / 即将进入宽限期告警」可显著降低人工实验忘续租的摩擦。

### 6.3 备用方案 C：Agent 高频滑窗遥测（防 1 分钟瞬时快照踩空）
- 当前 Agent 每次同步采样 1 次 `nvidia-smi` 瞬时快照，间歇脉冲任务可能踩在 1 秒空隙上导致 `gpu_util = 0%`。
- 后续可在保持静态 `musl` 零依赖前提下，在 Agent 内增加 **5–10 秒高频本地滑窗聚合**（上报 1 分钟窗口内 `max_gpu_util` / `avg_gpu_util` / `utilization.memory` / `mem_delta`），让 Admin 看板指标与空转判定更精准；若未来共享模式需要按 PID 精确计量，再按需评估 NVML 原生接口。

---

## 7. 待调研拍板项与群问卷草案

### 7.1 待拍板参数
1. `normal` 单次租期上限 `max_lease_hours`：`3h` / `4h` / `6h`？
2. 有人排队收尾加时 `max_contested_renew_hours`：`1h` / `2h`？
3. L2 预约防爽约时间 `reservation_noshow_secs`：`15m`（`900s`）还是保持 `30m`（`1800s`）？
4. 是否在正式配置中关闭默认软超期（`allow_soft_overrun = false`）？

### 7.2 团队负载调研问卷草案（可直接发群）
```text
各位，最近把 GPU 调度平台升级成了可配置策略模板，准备把默认租期、续租和提醒规则定一下，尽量做到平时用卡不断、有人排队也能公平轮转。
先说明一点：有长实验或赶 deadline 需求的同学不用担心被默认规则卡住，后续支持按人临时特批（可以调高临时优先级、免配额 HIGH 队首优先、或临时放宽跨天租期并设截止日期，需要时直接找我开出口就行）。
大家按自己平时的常态情况，花半分钟回一下这 5 个问题（直接回复序号字母就行，比如 1B 2B 3A 4AB 5BC）：

1. 你平时单次连续跑实验（推理/评测/训练）一般需要多久？
A. 2小时以内
B. 2到4小时
C. 4到8小时
D. 经常需要过夜或跨天（可备注大概几天）

2. 计划采用明确到期时间加显式续租：没人排队时可以无限次往后延，有人排队时给收尾加时后轮转。你觉得普通默认档哪种更合适？
A. 单次上限3小时，有人排队再给1到2小时收尾
B. 单次上限4小时，有人排队再给2小时收尾
C. 单次上限6小时，有人排队再给2小时收尾

3. 你的实验如果中途切卡，是否方便分批跑或做断点续跑？
A. 方便（推理评测或有checkpoint）
B. 不太方便，中断重跑成本高

4. 赶论文deadline或有特殊长实验时，你最需要哪种通道？（可多选）
A. 提前预约未来固定时段
B. 临时特批高优排队（HIGH排在普通队列最前面，不抢占在跑任务）
C. 临时特批跨天长租期（设定截止日期，到期自动恢复默认）

5. 你平时跑长实验时一般是哪种使用方式，更希望怎么配合续租？（可多选）
A. 挂一个脚本在后台跑就不管了（希望单次时间够长或不需要中途人工操作）
B. 希望快到期时有主动通知提醒（如群机器人/飞书/邮件提醒，收到后手动点续租）
C. 主要交给 AI Agent（Claude Code / Codex / pi 等）通过 MCP 自动监管和续租
```

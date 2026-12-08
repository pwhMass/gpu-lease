# 详细功能手册

本文档系统介绍 `gpu-lease` 的全部核心能力、调度与排队机制、接口速查以及权限管控边界。

---

## 一、系统组件总览

| 二进制 | 运行位置 | 职责 |
|---|---|---|
| `gpu-lease-server` | 中心控制面 | 内置 SQLite（WAL），提供 Web 面板、REST API、MCP Streamable HTTP（`/mcp`）与 ForwardAuth |
| `gpu-lease-agent` | 各 GPU 节点 | Pull-only 守护进程：采集 `nvidia-smi`、同步租约、调谐 `user-<UID>.slice`、容器感知安全清场，以及可选 Docker GPU 门禁代理 |
| `gpu-lease-ctl` | 控制面 / 本地 | 管理员 CLI：建用户/改 Key、绑定跨机用户名、查概览/历史、手动推进状态机 `tick` |
| `gpu-lease-wait` | GPU 节点 / 远程主机 | 给 AI Agent / 脚本使用的阻塞式监听工具（支持本机 `/run/gpu-leases/<user>.json` 与远程 `GET /api/leases/:id/wait` 30s 长轮询，到期预警、宽限期、抢占或排队晋升时退出并输出决策 JSON） |
| `idle-llm-runner` | GPU 节点（可选） | Spot 低优先级空闲推理 Runner：支持 `docker` / `sglang` / `vllm` 三种模式与空闲冷却期，空闲自动借卡跑推理，遇正常租约或 `SIGTERM` 时优雅摘流让卡 |

---

## 二、资源调度与共享模式

1. **多维度选卡**：
   - **指定节点 + 指定卡号**：精确锁定目标卡。
   - **按标签自动分配**：支持 `label_selector`（如 `{"model": "NVIDIA RTX PRO 6000 Blackwell"}`），自动挑选最优空闲节点（单租约不跨节点，优先拓扑组内拼卡）。
   - **未登记实机占用感知（`UNREGISTERED_BUSY`）**：自动分配会避开已有未登记 GPU 进程的卡；显式指定该卡时允许登记并附带告警。
2. **独占（`exclusive`，默认）vs 共享（`shared`）**：
   - `exclusive`：整卡独占，与任何其他租约互斥。
   - `shared`：需声明预计显存 `vram_gb`，按显存预算叠加拼卡（单卡最多 4 个共享租户），与独占租约互斥。
3. **优先级与抢占**：
   - `normal`（默认）：普通科研任务，不可被其他 `normal` 抢占。
   - `spot`：空闲推理等可抢占任务，遇 `normal` 申请时自动进入宽限期并排空让卡。
4. **幂等与防呆上限**：
   - 支持 `idempotency_key` 防止 Agent 重试重复扣卡。
   - 服务端默认限制：单次申请 ≤ 168h，续租后剩余 ≤ 336h，单用户默认最大并发（活跃+排队）4 条，`task_name` ≤ 128 字符。

---

## 三、半自觉排队与疑似空转机制

1. **轻量 FIFO 排队（`wait_if_busy=true`）**：
   - 目标卡全忙时（支持精确指定卡或按型号/节点浮动申请），可进入 FIFO 排队（`status=QUEUED`），默认排队有效期 `queue_ttl_hours=6`（上限 24h）。
   - 前序租约主动释放或超时释放后，控制面按先来后到自动晋升队首等待者为 `ACTIVE`。
   - 放弃排队可直接调用 `release` 接口或点击面板 **取消排队**。
2. **有人排队时的「半自觉收尾加时」**：
   - **无人排队**：自由续租（`+1h` / `-1h` 或 MCP `resource_renew`）。
   - **有人排队等待时**：
     - **MCP / Agent**：允许累计最多 **2 小时**的收尾加时（可传 `reason`），并**自动顺延排队者的 `queue_ttl`**，防止排队者因前序加时而超时出队；超过 2 小时后 MCP 续租将被拒绝，引导保存 checkpoint 释放或转人类确认。
     - **Web 面板（人类）**：超过 2 小时仍需收尾时，可在面板填写理由并确认加时，理由会公开显示在租约列表中。
3. **缩短租期（`-1h`）**：
   - `POST /api/leases/:id/renew` 支持负数 `add_hours`（如 `-1`），最短保留 60 秒底线，便于提前收尾。
4. **疑似空转检测**：
   - 当一条活跃租约已持续 **≥ 30 分钟**，且实机回报 **0 个计算进程 & 显存 < 512 MiB** 时，面板自动标黄提醒 **疑似空转**。

---

## 四、MCP、REST API 与 Web 面板

### 1. MCP Streamable HTTP（`POST /mcp`，`2025-03-26`）
- 鉴权：`Authorization: Bearer <API_Key>`（`users.token_hash` 仅存 SHA-256 哈希）。
- 提供 5 个工具（带完整 `instructions` 与 `annotations`）：
  - `resource_overview`：查询集群资源、实机遥测、`UNREGISTERED_BUSY`、活跃租约与排队队列
  - `resource_request`：申请独占/共享租约或全忙排队（`wait_if_busy` / `queue_ttl_hours`）
  - `resource_renew`：续租（支持可选 `reason`，遵循半自觉 2h 排队加时上限）
  - `resource_release`：释放租约或取消排队（自动触发 FIFO 晋升）
  - `resource_history`：查询历史租约记录

### 2. 核心 REST API 速查
| 接口 | 作用 |
|---|---|
| `GET /api/overview?kind=gpu` | 获取节点、GPU 遥测、活跃租约、排队队列与疑似空转 ID |
| `POST /api/leases/request` | 申请租约 / 开启 `wait_if_busy` 排队 |
| `GET /api/leases/:id/wait` | 租约事件等待接口：支持 `Authorization: Bearer` 或单租约只读签名 `watch_token`；默认 30s HTTP 长轮询（`204`/`200`），传 `mode=stream` 启用单连接 25s 空白保活流式阻塞（事件触发输出完整 JSON 并退出），支持 `ignore_status`（如 `EXPIRING_SOON`）忽略已处理告警继续阻塞，覆盖 `EXPIRING_SOON`/`GRACE_PERIOD`/`PREEMPTED`/`RELEASED` 及排队晋升 `ACTIVE` |
| `POST /api/leases/:id/renew` | 续租或缩短（`add_hours` 正数延长、负数缩短；支持 `reason` 与 `confirm_override`） |
| `POST /api/leases/:id/release` | 释放租约或取消排队 |
| `GET /api/leases/history` | 查询历史租约（支持 `user`、`node`、`kind`、`limit`） |
| `GET / POST / DELETE /api/feedback` | 留言板：查看、发布主题、追加主题回复（`parent_id`）、作者或管理员级联删除 |
| `GET /api/auth/verify` | ForwardAuth 鉴权端点 |
| `POST /api/node/sync` | 节点 Agent 上报遥测并拉取期望状态（需管理员 Token） |

### 3. Web 面板特性
- 顶部汇总卡片 + 可点击 GPU 卡片快速填表 + 按具体 GPU 型号下拉调度。
- 活跃租约实时倒计时、`+1h` / `-1h` / 释放、疑似空转标黄提醒、排队队列展示与取消。
- 留言板支持主题讨论与回复；底部内置折叠式 MCP 调试台。

---

## 五、权限管控与可选 Docker GPU 门禁

### 1. 节点模式：`audit` vs `enforce`
- **`audit`（默认，平滑过渡态）**：每 5 秒上报 `nvidia-smi` 状态，并统一写入 `/run/gpu-leases/<user>.json` 供本机 `gpu-lease-wait` 监听唤醒；**不改** cgroups、**不写** `.env`、**不杀**进程。
- **`enforce`**：
  - 在 `audit` 基础上，按租约动态执行 `systemctl set-property --runtime user-<UID>.slice DevicePolicy=closed DeviceAllow=/dev/nvidiaX rwm`。
  - 额外写入 `/run/gpu-leases/<user>.env` 供登录 Shell 自动同步 `CUDA_VISIBLE_DEVICES`。
  - 过期且超出宽限期后，按 `SIGUSR1 → SIGTERM → SIGKILL` 清理未获批的裸机进程；默认豁免 `GPU_LEASE_EVICT_EXEMPT_USERS=root`；控制面失联时保持现状（Fail-Open）。

### 2. 容器感知防误杀清场
- `gpu-lease-agent` 扫描 `nvidia-smi` 计算 PID 时，优先读取 `/proc/<pid>/cgroup` 识别是否为 Docker 容器：
  - **未受门禁托管或带 `gpu-lease.exempt=true` 的存量/管理员容器**：一律豁免保护，无论容器内跑 `UID 0` 还是非 root `UID 1000`，**绝不误杀**。
  - **门禁托管容器（带 `gpu-lease.owner`）**：按标签用户核对租约，有效期内无论容器内部 UID 是什么都放行；过期后走 Docker API 优雅 `docker stop`。
  - **读取 cgroup 失败的未知归属 PID（`Unknown`）**：保守保护，绝不误杀。

### 3. 可选 Docker GPU 门禁（Unix Socket 代理）
- 默认关闭，在 `agent.env` 配置 `GPU_LEASE_DOCKER_GUARD_SOCKET=/run/gpu-lease-docker.sock` 按需启用。
- 通过内核 `SO_PEERCRED` 识别真实调用者 UID：
  - **非 GPU 容器**（如数据库、网络/5G 服务）：原样透传，零干扰。
  - **GPU / 特权容器**：拦截 `--privileged`、`POST /containers/{id}/exec` 的 `Privileged: true`、规范化后的危险路径挂载（`/`、`/var`、`/var/run`、`/run`、`/dev`、`docker.sock` 及 `/dev//nvidia*`）、CDI 与越权 `--gpus`（支持合并多条 `DeviceRequests`）；有租约时自动将 `--gpus all` 收紧为已租卡 `DeviceIDs`，注入不可伪造的 `gpu-lease.owner=<user>` 并强制覆写 `gpu-lease.exempt="false"`（覆盖镜像自带标签）。
  - **连接安全与断连保护**：非 hijack 路径剥离 `Upgrade` 并以 `Connection: close` 单事务收口（hijack 路径仅在上游返回 `101` 时进入双向透传，阻断 keep-alive/pipeline/Upgrade 走私绕过），门禁快照按内核 UID + 租约截止时间缓存（控制面断连时既有容器 Fail-Open，但过期租约自动停止签发新 GPU 容器）。

### 4. 已知边界（选型参考）
1. 若普通成员在宿主机保留无限制 `sudo` 或直连 `/var/run/docker.sock`，仍可从操作系统层绕过管控；因此在不收回 `sudo` 的实验室环境中，定位为「透明治理 + 防误用」而非强硬多租户安全边界。
2. Docker 门禁当前按 `gpu-lease.owner`（用户+节点+卡号）匹配归属，不绑定单条 `lease_id`；且目前仅拦截 `containers/create` 与 `containers/{id}/exec`（特权提权），不拦截已停止容器的 `docker start/restart`（若被手动重启，会在下轮探测到 GPU 进程后再次被 `docker stop`）。

---

## 六、空闲推理 Spot Runner（`idle-llm-runner`，可选）

`idle-llm-runner` 用于在 GPU 闲置时自动以 `spot` 优先级借卡提供推理服务，并在科研任务申请用卡或服务收到 `SIGTERM` 时第一时间让卡：

- **三种引擎控制模式（`--engine-mode` / `IDLE_LLM_ENGINE_MODE`）**：
  - `docker`（推荐）：通过 `docker start` 拉起目标容器（`--docker-container`）并轮询 `engine_url/v1/models` 直至就绪（`--ready-timeout-secs`，默认 `360` 秒）；让卡时执行 `docker stop -t 5` 彻底释放显存与 CUDA 进程。
  - `sglang`：调用 SGLang 内存释放接口（`POST /resume_memory_occupation` / `POST /release_memory_occupation`）。
  - `vllm`：调用 vLLM 休眠唤醒接口（`POST /wake_up` / `POST /sleep?level=1`）。
- **空闲冷却期（`--idle-cooldown-secs` / `IDLE_LLM_COOLDOWN_SECS`）**：要求目标节点连续 `FREE` 满指定秒数（如 `300` 秒）后再申请 Spot 租约，避免误撞未登记批处理作业的短暂间隙；设为 `0` 则立即试探。
- **外部网关钩子与优雅让卡**：就绪后调用 `--gateway-on-up-cmd` 上线；遇 `normal` 抢占、租约过期或 `SIGTERM` 退出时，依次执行 `--gateway-on-down-cmd` 摘流 → 停止/休眠引擎 → 释放 Spot 租约。

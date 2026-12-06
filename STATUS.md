# STATUS.md — gpu-lease

更新日期：2026-12-06

## 当前状态
- 核心功能完整：`gpu-lease-server`（中心控制面 / Web UI / REST / MCP / ForwardAuth）、`gpu-lease-agent`（Pull-only 节点守护进程，支持 `audit` 只读灰度与 `enforce` cgroups 隔离）、`idle-llm-runner`（空闲推理 Spot Runner）、`gpu-lease-ctl` 与 `gpu-lease-wait`。
- 优先级收口为前台两档（`Normal` 正常使用 / `Spot` 闲置可让出）+ 隐藏管理员派发档（`High`，仅 `is_admin` 可经 API/MCP/CLI 下发）；支持实机显存/GPU 利用率与未登记计算进程遥测，自动标记 `UNREGISTERED_BUSY` 并阻止 `Spot` / 浮动任务误撞未登记进程。
- 已完成开源发布前脱密整理与配置文件忽略规则加固（所有真实 `.env` / 密钥 / 数据库文件均被 `.gitignore` 拦截，仅保留 `*.env.example` 模板）。

## 最近变更
- 2026-12-06：Web 控制台「类型」升级为按具体 GPU 型号（如 RTX PRO 6000 96GB / RTX 5060 Ti 16GB）细分选择与自动 `label_selector.model` 调度联动。
- 2026-12-06：优化 Web 控制台界面（顶部集群概览条、可点击 GPU 卡片、快捷时长芯片、Toast 反馈与折叠式 MCP 调试台），新增租约 `-1h` 缩短操作与服务优化留言板（`GET/POST/DELETE /api/feedback`）。
- 2026-12-06：完成开源前脱密整理，清理示例、测试与文档中的实验室主机名、内网 IP 与个人账号，加固 `.gitignore` 防止真实配置文件进入版本库。
- 2026-12-06：新增节点侧一键启停控制器 [lab-llm-ctl.py](deploy/scripts/lab-llm-ctl.py)（配 [lab-llm.env.example](deploy/env/lab-llm.env.example) 与 5 项离线单测），协同 `gpu-lease` Spot 租约与外部网关钩子管理本地推理容器。
- 2026-12-06：优先级全栈收口（前台两档 + 隐藏管理员 `High` 档），新增实机显存/利用率/未登记进程只读遥测与 `UNREGISTERED_BUSY` 防误撞保护。

## 阻塞
- 无。

## 下一步
1. 确认开源仓库地址后，以干净发布分支/提交推送公开代码。
2. 持续完善 `audit` → `enforce` 灰度迁移文档与空闲推理（SGLang `--enable-sleep-mode` + `idle-llm-runner`）示例。

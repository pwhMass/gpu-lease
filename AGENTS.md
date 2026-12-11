# AGENTS.md — gpu-lease

- 保持极简、单仓库低依赖风格；不引入 Docker/K8s 运行时依赖。
- 宿主机 `systemd` / `nvidia-smi` / `pynvml` 操作默认走 `Audit`（只读/干跑）模式，单元测试严禁修改宿主机真实 cgroups 或进程。
- 不在仓库中写入真实 API Key、机器内网 IP、密码或实验室成员隐私信息。
- 每次实质改动后运行 `cargo test`，并更新 `STATUS.md`（保持 ≤ 60 行）。
- 跨 Ubuntu 版本（含 Ubuntu 20.04 / GLIBC 2.31）部署 `gpu-lease-agent` / `gpu-lease-wait` 等节点二进制时，**必须**使用静态 musl 构建（`cargo build --release --target x86_64-unknown-linux-musl`）并用 `file`/`ldd` 确认 `statically linked`；严禁直接将高版本 glibc（如 Ubuntu 24.04 / GLIBC 2.39）动态产物推送到旧系统节点。批量滚动前须先在单台旧系统节点验证 `systemctl is-active` 为 `active`。
- 功能、接口、排队/清场策略、MCP 工具或部署参数有变更时，必须同步更新 `README.md` 与 `docs/`（`docs/user-guide.md`、`docs/install.md`、`docs/features.md`），确保文档与实现一致且保持脱敏。
- 每次实质提交后，自动推送至已配置的私有远端（如 `lab`）；同步公开远端（`origin`）时须先完成脱敏核查并经由脱敏发布分支推送，严禁强推覆盖历史。

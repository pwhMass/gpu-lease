# AGENTS.md — gpu-lease

- 保持极简、单仓库低依赖风格；不引入 Docker/K8s 运行时依赖。
- 宿主机 `systemd` / `nvidia-smi` / `pynvml` 操作默认走 `Audit`（只读/干跑）模式，单元测试严禁修改宿主机真实 cgroups 或进程。
- 不在仓库中写入真实 API Key、机器内网 IP、密码或实验室成员隐私信息。
- 每次实质改动后运行 `cargo test`，并更新 `STATUS.md`（保持 ≤ 60 行）。

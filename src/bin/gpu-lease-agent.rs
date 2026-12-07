use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use anyhow::Result;
use clap::{Parser, ValueEnum};
use tracing::{info, warn};

use gpu_lease::model::{ActionPayload, NodeSyncRequest, NodeSyncResponse, Resource};
use gpu_lease::nvidia::{
    evict_pids_gracefully, probe_compute_pids, probe_local_gpus_with_telemetry, read_pid_uid,
};
use gpu_lease::reconcile::{
    build_node_reconcile_plan, plan_gpu_evictions_with_exempt_uids, write_user_env_file,
    write_user_lease_state, GpuSystemdDriver, ReconcileMode, ResourceDriver,
};

#[derive(Clone, Copy, ValueEnum)]
enum ModeArg {
    Audit,
    Enforce,
}

#[derive(Parser)]
#[command(
    name = "gpu-lease-agent",
    about = "Node daemon: probes nvidia-smi, pull-syncs desired state, reconciles user-<UID>.slice, and evicts expired GPU PIDs."
)]
struct Cli {
    /// 中心控制面地址（例如 http://100.x.x.x:8787）
    #[arg(long)]
    server: String,

    /// 节点管理员 Token（is_admin=true；不传时自动读取环境变量 GPU_LEASE_NODE_TOKEN，避免出现在 /proc/cmdline）
    #[arg(long)]
    token: Option<String>,

    /// 本机节点名（如 node-a）
    #[arg(long)]
    node: String,

    /// 租约状态文件输出目录（供 gpu-lease-wait 监听）
    #[arg(long, default_value = "/run/gpu-leases")]
    state_dir: PathBuf,

    /// 调谐模式：audit(只打印不改 cgroups/不杀进程) 或 enforce(真实生效)
    #[arg(long, value_enum, default_value_t = ModeArg::Audit)]
    mode: ModeArg,

    /// 拉取与调谐周期（秒）
    #[arg(long, default_value_t = 5)]
    interval_secs: u64,

    /// 清场时 SIGUSR1 -> SIGTERM -> SIGKILL 每阶段等待秒数
    #[arg(long, default_value_t = 3)]
    evict_delay_secs: u64,

    /// 豁免驱逐的 Linux 用户名或 UID（逗号分隔；不传时读取环境变量 GPU_LEASE_EVICT_EXEMPT_USERS，默认 "root"）
    #[arg(long)]
    evict_exempt_users: Option<String>,

    /// 无 GPU 环境下用于本地联调的模拟卡数量（0 表示调用真实 nvidia-smi）
    #[arg(long, default_value_t = 0)]
    mock_gpus: u32,
}

fn resolve_exempt_uids(spec: &str) -> BTreeSet<u32> {
    let mut uids = BTreeSet::new();
    for raw in spec.split(',') {
        let entry = raw.trim();
        if entry.is_empty() {
            continue;
        }
        if let Ok(uid) = entry.parse::<u32>() {
            uids.insert(uid);
        } else if let Some(uid) = resolve_local_uid(entry) {
            uids.insert(uid);
        }
    }
    uids
}

fn resolve_local_uid(linux_user: &str) -> Option<u32> {
    let out = Command::new("id").args(["-u", linux_user]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout).trim().parse().ok()
}

fn mock_gpu_resources(node: &str, count: u32) -> Vec<Resource> {
    (0..count)
        .map(|i| {
            let mut labels = BTreeMap::new();
            labels.insert("model".into(), "RTX-PRO-6000".into());
            labels.insert("vram_gb".into(), "96".into());
            Resource {
                node: node.to_string(),
                kind: "gpu".into(),
                resource_id: i.to_string(),
                labels,
                topo_group: format!("sw{}", i / 2),
            }
        })
        .collect()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "gpu_lease_agent=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let token = cli
        .token
        .or_else(|| std::env::var("GPU_LEASE_NODE_TOKEN").ok())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("missing --token or GPU_LEASE_NODE_TOKEN env var"))?;
    let evict_exempt_spec = cli
        .evict_exempt_users
        .or_else(|| std::env::var("GPU_LEASE_EVICT_EXEMPT_USERS").ok())
        .unwrap_or_else(|| "root".into());
    let mode = match cli.mode {
        ModeArg::Audit => ReconcileMode::Audit,
        ModeArg::Enforce => ReconcileMode::Enforce,
    };

    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .build()?;

    let sync_url = format!("{}/api/node/sync", cli.server.trim_end_matches('/'));
    let driver = GpuSystemdDriver;
    let mut ticker = tokio::time::interval(Duration::from_secs(cli.interval_secs.max(1)));

    // 记住曾经在本机持有过租约的用户，确保释放后也会被调谐回“零卡放行”
    let mut known_users: BTreeSet<String> = BTreeSet::new();

    info!(
        node = %cli.node,
        server = %cli.server,
        mode = ?mode,
        "gpu-lease-agent started"
    );

    loop {
        ticker.tick().await;

        let (resources, telemetry) = if cli.mock_gpus > 0 {
            (mock_gpu_resources(&cli.node, cli.mock_gpus), BTreeMap::new())
        } else {
            match probe_local_gpus_with_telemetry(&cli.node) {
                Ok(pair) => pair,
                Err(e) => {
                    warn!(error = %e, "probe_local_gpus_with_telemetry failed; retrying next tick");
                    continue;
                }
            }
        };

        let resp = match http
            .post(&sync_url)
            .bearer_auth(&token)
            .json(&NodeSyncRequest {
                node: cli.node.clone(),
                resources: resources.clone(),
                telemetry,
            })
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => match r.json::<NodeSyncResponse>().await {
                Ok(parsed) => parsed,
                Err(e) => {
                    warn!(error = %e, "decode NodeSyncResponse failed; Fail-Open keeping current state");
                    continue;
                }
            },
            Ok(r) => {
                warn!(status = %r.status(), "node sync rejected; Fail-Open keeping current state");
                continue;
            }
            Err(e) => {
                warn!(error = %e, "node sync unreachable; Fail-Open keeping current state");
                continue;
            }
        };

        // 1. 构建并应用本机 user-<UID>.slice 调谐计划
        let plans = build_node_reconcile_plan(
            &driver,
            &cli.node,
            &resp.active_leases,
            |platform_user, _| {
                resp.linux_user_map
                    .get(platform_user)
                    .cloned()
                    .unwrap_or_else(|| platform_user.to_string())
            },
            resolve_local_uid,
        );

        let mut current_plan_users = BTreeSet::new();
        for plan in &plans {
            current_plan_users.insert(plan.linux_username.clone());
            known_users.insert(plan.linux_username.clone());
            if mode == ReconcileMode::Enforce {
                let _ = write_user_env_file(&cli.state_dir, &plan.linux_username, &plan.allowed_ids);
            }
            if let Err(e) = driver.apply(plan, mode) {
                warn!(user = %plan.linux_username, error = %e, "apply slice plan failed");
            } else {
                info!(
                    user = %plan.linux_username,
                    gpus = ?plan.allowed_gpus_display(),
                    mode = ?mode,
                    "reconciled user slice"
                );
            }
        }

        // 对曾经拿过卡但现在已无任何活跃租约的用户，显式收回其全部 GPU 放行权限
        let released_users: Vec<String> = known_users
            .difference(&current_plan_users)
            .cloned()
            .collect();
        for linux_user in released_users {
            if let Some(uid) = resolve_local_uid(&linux_user) {
                let revoke_plan = gpu_lease::reconcile::UserSlicePlan {
                    linux_username: linux_user.clone(),
                    uid,
                    kind: "gpu".into(),
                    allowed_ids: vec![],
                    command_args: driver.build_args(uid, &[]),
                };
                let _ = driver.apply(&revoke_plan, mode);
            }
            if mode == ReconcileMode::Enforce {
                let _ = write_user_env_file(&cli.state_dir, &linux_user, &[]);
                let _ = write_user_lease_state(&cli.state_dir, &linux_user, &[], resp.server_time);
            }
            known_users.remove(&linux_user);
        }

        // 2. 按用户写入 /run/gpu-leases/<linux_user>.json（供 gpu-lease-wait 监听唤醒；audit 模式下不落盘）
        if mode == ReconcileMode::Enforce {
            let mut payloads_by_user: BTreeMap<String, Vec<ActionPayload>> = BTreeMap::new();
            for lease in &resp.active_leases {
                let linux_user = resp
                    .linux_user_map
                    .get(&lease.platform_user)
                    .cloned()
                    .unwrap_or_else(|| lease.platform_user.clone());
                payloads_by_user
                    .entry(linux_user)
                    .or_default()
                    .push(ActionPayload::from_lease(lease, resp.server_time, true));
            }
            for (linux_user, payloads) in &payloads_by_user {
                if let Err(e) =
                    write_user_lease_state(&cli.state_dir, linux_user, payloads, resp.server_time)
                {
                    warn!(user = %linux_user, error = %e, "write user lease state failed");
                }
            }
        }

        // 3. 精准清场：按 (GPU, UID) 清理未获批或已过宽限期的残留进程（共享卡不误伤同卡合法租户；尊重配置豁免名单）
        if cli.mock_gpus == 0 {
            if let Ok(procs) = probe_compute_pids() {
                let exempt_uids = resolve_exempt_uids(&evict_exempt_spec);
                let rogue_pids = plan_gpu_evictions_with_exempt_uids(
                    &cli.node,
                    &resp.active_leases,
                    &procs,
                    resp.server_time,
                    &exempt_uids,
                    |platform_user, _| {
                        resp.linux_user_map
                            .get(platform_user)
                            .cloned()
                            .unwrap_or_else(|| platform_user.to_string())
                    },
                    resolve_local_uid,
                    read_pid_uid,
                );
                if !rogue_pids.is_empty() {
                    warn!(
                        pids = ?rogue_pids,
                        mode = ?mode,
                        "evicting unleased GPU PIDs (SIGUSR1 -> SIGTERM -> SIGKILL)"
                    );
                    evict_pids_gracefully(&rogue_pids, cli.evict_delay_secs, mode);
                }
            }
        }
    }
}

trait PlanDisplay {
    fn allowed_gpus_display(&self) -> &[String];
}

impl PlanDisplay for gpu_lease::reconcile::UserSlicePlan {
    fn allowed_gpus_display(&self) -> &[String] {
        &self.allowed_ids
    }
}

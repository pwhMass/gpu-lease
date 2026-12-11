use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use clap::{Parser, ValueEnum};
use tracing::{info, warn};

use gpu_lease::docker_guard::{
    inspect_docker_container_labels, run_docker_guard, stop_docker_container, GuardLeaseSnapshot,
    SharedGuardState, EXEMPT_LABEL, OWNER_LABEL,
};
use gpu_lease::model::{ActionPayload, NodeSyncRequest, NodeSyncResponse, Resource};
use gpu_lease::nvidia::{
    evict_pids_gracefully, probe_compute_pids, probe_local_gpus_with_telemetry_and_docker,
    read_pid_uid, TelemetryWindowAggregator,
};
use gpu_lease::reconcile::{
    build_node_reconcile_plan, plan_gpu_evictions_with_ownership, write_user_env_file,
    write_user_lease_state, GpuSystemdDriver, ProcessOwnership, ReconcileMode, ResourceDriver,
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

    /// 优雅停止到期托管 Docker 容器的等待超时（秒，传给 docker stop -t）
    #[arg(long, env = "GPU_LEASE_DOCKER_STOP_TIMEOUT_SECS", default_value_t = 30)]
    docker_stop_timeout_secs: u64,

    /// 本地高频 GPU 遥测滑窗聚合窗口（秒，默认 60s 聚合每 5s 采样；设为 0 退回单点快照）
    #[arg(long, env = "GPU_LEASE_TELEMETRY_WINDOW_SECS", default_value_t = 60)]
    telemetry_window_secs: u64,

    /// 豁免驱逐的 Linux 用户名或 UID（逗号分隔；不传时读取环境变量 GPU_LEASE_EVICT_EXEMPT_USERS，默认 "root"）
    #[arg(long)]
    evict_exempt_users: Option<String>,

    /// 无 GPU 环境下用于本地联调的模拟卡数量（0 表示调用真实 nvidia-smi）
    #[arg(long, default_value_t = 0)]
    mock_gpus: u32,

    /// 可选：启用 Docker GPU 门禁代理监听的 Unix Socket（如 /run/gpu-lease-docker.sock；不传时读取 GPU_LEASE_DOCKER_GUARD_SOCKET，默认不启用）
    #[arg(long)]
    docker_guard_socket: Option<PathBuf>,

    /// 可选：上游真实 Docker Engine Unix Socket（不传时读取 GPU_LEASE_DOCKER_UPSTREAM_SOCKET，默认 /var/run/docker.sock）
    #[arg(long)]
    docker_upstream_socket: Option<PathBuf>,
}

fn resolve_pid_ownership(
    pid: u32,
    docker_socket: &Path,
    label_cache: &mut BTreeMap<String, Option<BTreeMap<String, String>>>,
) -> Option<ProcessOwnership> {
    let Ok(cgroup_raw) = std::fs::read_to_string(format!("/proc/{pid}/cgroup")) else {
        // 读 cgroup 失败（如竞态退出或权限受限）返回 Unknown 保守保护，避免误杀容器进程
        return Some(ProcessOwnership::Unknown);
    };
    if let Some(container_id) =
        gpu_lease::docker_guard::parse_docker_container_id_from_cgroup(&cgroup_raw)
    {
        let labels_opt = label_cache
            .entry(container_id.clone())
            .or_insert_with(|| inspect_docker_container_labels(docker_socket, &container_id));
        if let Some(labels) = labels_opt {
            let is_exempt = labels
                .get(EXEMPT_LABEL)
                .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");
            if !is_exempt {
                if let Some(owner_user) = labels
                    .get(OWNER_LABEL)
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                {
                    return Some(ProcessOwnership::DockerOwned {
                        owner_user: owner_user.to_string(),
                        container_id,
                    });
                }
            }
        }
        return Some(ProcessOwnership::DockerUnmanaged { container_id });
    }
    read_pid_uid(pid).map(ProcessOwnership::HostUid)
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

fn seed_known_users_from_state_dir(state_dir: &Path) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut known_users = BTreeSet::new();
    let mut known_state_users = BTreeSet::new();
    let Ok(entries) = std::fs::read_dir(state_dir) else {
        return (known_users, known_state_users);
    };
    for entry in entries.flatten() {
        if !entry.file_type().is_ok_and(|ft| ft.is_file()) {
            continue;
        }
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        if let Some(user) = name.strip_suffix(".env") {
            if !user.is_empty() {
                known_users.insert(user.to_string());
            }
        } else if let Some(user) = name.strip_suffix(".json") {
            if !user.is_empty() {
                known_state_users.insert(user.to_string());
            }
        }
    }
    (known_users, known_state_users)
}

const MAX_UID_RESOLVE_RETRIES: u32 = 3;

fn revoke_released_users<D, U>(
    driver: &D,
    state_dir: &Path,
    mode: ReconcileMode,
    known_users: &mut BTreeSet<String>,
    current_plan_users: &BTreeSet<String>,
    uid_miss_counts: &mut BTreeMap<String, u32>,
    resolve_uid: U,
) where
    D: ResourceDriver,
    U: Fn(&str) -> Option<u32>,
{
    for active_user in current_plan_users {
        uid_miss_counts.remove(active_user);
    }
    let released_users: Vec<String> = known_users
        .difference(current_plan_users)
        .cloned()
        .collect();
    for linux_user in released_users {
        let Some(uid) = resolve_uid(&linux_user) else {
            let misses = uid_miss_counts.entry(linux_user.clone()).or_insert(0);
            *misses += 1;
            if *misses < MAX_UID_RESOLVE_RETRIES {
                warn!(
                    user = %linux_user,
                    attempt = *misses,
                    max_attempts = MAX_UID_RESOLVE_RETRIES,
                    "resolve_local_uid failed during revoke; will retry next tick"
                );
                continue;
            }
            warn!(
                user = %linux_user,
                attempts = *misses,
                "resolve_local_uid repeatedly failed; dropping stale user from revoke tracking"
            );
            if mode == ReconcileMode::Enforce {
                if let Err(e) = write_user_env_file(state_dir, &linux_user, &[]) {
                    warn!(user = %linux_user, error = %e, "clear stale user env file failed");
                }
            }
            known_users.remove(&linux_user);
            uid_miss_counts.remove(&linux_user);
            continue;
        };
        uid_miss_counts.remove(&linux_user);
        let revoke_plan = gpu_lease::reconcile::UserSlicePlan {
            linux_username: linux_user.clone(),
            uid,
            kind: driver.kind().into(),
            allowed_ids: vec![],
            command_args: driver.build_args(uid, &[]),
        };
        let apply_ok = match driver.apply(&revoke_plan, mode) {
            Ok(()) => true,
            Err(e) => {
                warn!(
                    user = %linux_user,
                    error = %e,
                    "revoke slice plan failed; will retry next tick"
                );
                false
            }
        };
        let env_ok = if mode == ReconcileMode::Enforce {
            match write_user_env_file(state_dir, &linux_user, &[]) {
                Ok(()) => true,
                Err(e) => {
                    warn!(
                        user = %linux_user,
                        error = %e,
                        "clear user env file failed; will retry next tick"
                    );
                    false
                }
            }
        } else {
            true
        };
        if apply_ok && env_ok {
            known_users.remove(&linux_user);
        }
    }
}

fn clear_released_user_states(
    state_dir: &Path,
    known_state_users: &mut BTreeSet<String>,
    current_state_users: &BTreeSet<String>,
    server_time: chrono::DateTime<chrono::Utc>,
) {
    for linux_user in known_state_users
        .difference(current_state_users)
        .cloned()
        .collect::<Vec<_>>()
    {
        match write_user_lease_state(state_dir, &linux_user, &[], server_time) {
            Ok(()) => {
                known_state_users.remove(&linux_user);
            }
            Err(e) => {
                warn!(
                    user = %linux_user,
                    error = %e,
                    "clear user lease state failed; will retry next tick"
                );
            }
        }
    }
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
    let docker_guard_socket = cli.docker_guard_socket.or_else(|| {
        std::env::var("GPU_LEASE_DOCKER_GUARD_SOCKET")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
    });
    let docker_upstream_socket = cli
        .docker_upstream_socket
        .or_else(|| {
            std::env::var("GPU_LEASE_DOCKER_UPSTREAM_SOCKET")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| PathBuf::from("/var/run/docker.sock"));

    let guard_state: SharedGuardState = Arc::new(RwLock::new(GuardLeaseSnapshot {
        node_name: cli.node.clone(),
        allowed_gpus_by_uid: BTreeMap::new(),
        uid_usernames: BTreeMap::new(),
        exempt_uids: resolve_exempt_uids(&evict_exempt_spec),
    }));
    if let Some(listen_sock) = docker_guard_socket.clone() {
        let upstream_sock = docker_upstream_socket.clone();
        let st = guard_state.clone();
        tokio::spawn(async move {
            if let Err(e) = run_docker_guard(listen_sock, upstream_sock, st, mode).await {
                warn!(error = %e, "docker-guard socket proxy exited with error");
            }
        });
    }

    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .build()?;

    let sync_url = format!("{}/api/node/sync", cli.server.trim_end_matches('/'));
    let driver = GpuSystemdDriver;
    let mut ticker = tokio::time::interval(Duration::from_secs(cli.interval_secs.max(1)));

    // 启动时从 state_dir 恢复曾持有过租约 / 状态文件的用户，确保 agent 重启后仍能收回孤儿权限并清空状态 JSON
    let (mut known_users, mut known_state_users) = seed_known_users_from_state_dir(&cli.state_dir);
    let mut uid_miss_counts: BTreeMap<String, u32> = BTreeMap::new();
    let mut telemetry_window = TelemetryWindowAggregator::new(
        i64::try_from(cli.telemetry_window_secs.min(600)).unwrap_or(60),
    );
    let mut last_gpu_leases: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let stopping_containers: Arc<Mutex<BTreeSet<String>>> = Arc::new(Mutex::new(BTreeSet::new()));
    let docker_stop_timeout_secs = cli.docker_stop_timeout_secs.clamp(1, 300);

    info!(
        node = %cli.node,
        server = %cli.server,
        mode = ?mode,
        docker_stop_timeout_secs,
        telemetry_window_secs = cli.telemetry_window_secs.min(600),
        "gpu-lease-agent started"
    );

    loop {
        ticker.tick().await;

        let (resources, raw_telemetry) = if cli.mock_gpus > 0 {
            (mock_gpu_resources(&cli.node, cli.mock_gpus), BTreeMap::new())
        } else {
            match probe_local_gpus_with_telemetry_and_docker(
                &cli.node,
                Some(&docker_upstream_socket),
            ) {
                Ok(pair) => pair,
                Err(e) => {
                    warn!(error = %e, "probe_local_gpus_with_telemetry failed; retrying next tick");
                    continue;
                }
            }
        };
        let telemetry = telemetry_window.record_and_aggregate(Utc::now(), raw_telemetry);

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

        // 0. 检测租约交接：若某张卡上的活跃租约集合变化，重置该卡滑窗防止旧租期峰值串味
        let mut current_gpu_leases: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for lease in &resp.active_leases {
            if lease.node == cli.node {
                for rid in &lease.resource_ids {
                    current_gpu_leases
                        .entry(format!("{}:{}", lease.kind, rid))
                        .or_default()
                        .insert(lease.lease_id.clone());
                }
            }
        }
        let all_gpu_keys: BTreeSet<String> = last_gpu_leases
            .keys()
            .chain(current_gpu_leases.keys())
            .cloned()
            .collect();
        for key in all_gpu_keys {
            if last_gpu_leases.get(&key) != current_gpu_leases.get(&key) {
                telemetry_window.reset_key(&key);
            }
        }
        last_gpu_leases = current_gpu_leases;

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
        // 更新 Docker 门禁快照：按内核 UID 索引并记录每张卡租约截止时间（控制面断连后过期租约自动停发新容器；
        // 处于无人排队软超期的租约已过 expires_at 但仍 allows_new_open，此时以 grace_ends_at 作为有效截止时间）
        let (allowed_gpus_by_uid, uid_usernames) = build_guard_allowed_gpus_by_uid(
            &cli.node,
            &resp.active_leases,
            &resp.linux_user_map,
            resp.server_time,
            resolve_local_uid,
        );
        if let Ok(mut st) = guard_state.write() {
            st.allowed_gpus_by_uid = allowed_gpus_by_uid;
            st.uid_usernames = uid_usernames;
            st.exempt_uids = resolve_exempt_uids(&evict_exempt_spec);
        }

        // 对曾经拿过卡但现在已无任何活跃租约的用户，显式收回其全部 GPU 放行权限（失败则保留以便下轮重试）
        revoke_released_users(
            &driver,
            &cli.state_dir,
            mode,
            &mut known_users,
            &current_plan_users,
            &mut uid_miss_counts,
            resolve_local_uid,
        );

        // 2. 按用户写入 /run/gpu-leases/<linux_user>.json（audit / enforce 统一落盘，供本机 gpu-lease-wait 监听唤醒；纯状态文件无管控副作用）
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
        let current_state_users: BTreeSet<String> = payloads_by_user.keys().cloned().collect();
        clear_released_user_states(
            &cli.state_dir,
            &mut known_state_users,
            &current_state_users,
            resp.server_time,
        );
        for (linux_user, payloads) in &payloads_by_user {
            known_state_users.insert(linux_user.clone());
            if let Err(e) =
                write_user_lease_state(&cli.state_dir, linux_user, payloads, resp.server_time)
            {
                warn!(user = %linux_user, error = %e, "write user lease state failed");
            }
        }

        // 3. 精准清场：容器感知（未托管/豁免容器绝不误杀，受托管过期容器走 docker stop，裸机进程按 (GPU, UID) 清理）
        if cli.mock_gpus == 0 {
            if let Ok(procs) = probe_compute_pids() {
                let exempt_uids = resolve_exempt_uids(&evict_exempt_spec);
                let mut label_cache: BTreeMap<String, Option<BTreeMap<String, String>>> =
                    BTreeMap::new();
                let ownership_by_pid: BTreeMap<u32, Option<ProcessOwnership>> = procs
                    .iter()
                    .map(|p| p.pid)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(|pid| {
                        (
                            pid,
                            resolve_pid_ownership(pid, &docker_upstream_socket, &mut label_cache),
                        )
                    })
                    .collect();
                let eviction = plan_gpu_evictions_with_ownership(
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
                    |pid| ownership_by_pid.get(&pid).cloned().flatten(),
                );
                if !eviction.pids.is_empty() {
                    warn!(
                        pids = ?eviction.pids,
                        mode = ?mode,
                        "evicting unleased host GPU PIDs (SIGUSR1 -> SIGTERM -> SIGKILL)"
                    );
                    evict_pids_gracefully(&eviction.pids, cli.evict_delay_secs, mode);
                }
                if !eviction.docker_containers.is_empty() {
                    if mode == ReconcileMode::Enforce {
                        for cid in &eviction.docker_containers {
                            let should_spawn = {
                                let mut guard = stopping_containers
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner());
                                guard.insert(cid.clone())
                            };
                            if !should_spawn {
                                continue;
                            }
                            warn!(
                                container_id = %cid,
                                timeout_secs = docker_stop_timeout_secs,
                                "scheduling async stop for expired managed Docker GPU container"
                            );
                            let sock = docker_upstream_socket.clone();
                            let cid_owned = cid.clone();
                            let tracker = Arc::clone(&stopping_containers);
                            tokio::task::spawn_blocking(move || {
                                if let Err(e) = stop_docker_container(
                                    &sock,
                                    &cid_owned,
                                    docker_stop_timeout_secs,
                                ) {
                                    warn!(
                                        container_id = %cid_owned,
                                        error = %e,
                                        "failed to stop Docker container"
                                    );
                                }
                                let mut guard = tracker.lock().unwrap_or_else(|e| e.into_inner());
                                guard.remove(&cid_owned);
                            });
                        }
                    } else {
                        warn!(
                            containers = ?eviction.docker_containers,
                            mode = ?mode,
                            "audit: would stop expired managed Docker GPU containers"
                        );
                    }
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

fn build_guard_allowed_gpus_by_uid<F>(
    node: &str,
    active_leases: &[gpu_lease::model::Lease],
    linux_user_map: &BTreeMap<String, String>,
    server_time: chrono::DateTime<chrono::Utc>,
    mut resolve_uid: F,
) -> (
    BTreeMap<u32, BTreeMap<String, chrono::DateTime<chrono::Utc>>>,
    BTreeMap<u32, String>,
)
where
    F: FnMut(&str) -> Option<u32>,
{
    let mut allowed_gpus_by_uid: BTreeMap<u32, BTreeMap<String, chrono::DateTime<chrono::Utc>>> =
        BTreeMap::new();
    let mut uid_usernames: BTreeMap<u32, String> = BTreeMap::new();
    for lease in active_leases {
        if lease.node != node || lease.kind != "gpu" || !lease.status.allows_new_open() {
            continue;
        }
        let linux_user = linux_user_map
            .get(&lease.platform_user)
            .cloned()
            .unwrap_or_else(|| lease.platform_user.clone());
        let effective_deadline = if lease.expires_at <= server_time {
            lease.grace_ends_at
        } else {
            lease.expires_at
        };
        if let Some(uid) = resolve_uid(&linux_user) {
            uid_usernames.insert(uid, linux_user);
            let user_gpus = allowed_gpus_by_uid.entry(uid).or_default();
            for rid in &lease.resource_ids {
                user_gpus
                    .entry(rid.clone())
                    .and_modify(|exp| {
                        if effective_deadline > *exp {
                            *exp = effective_deadline;
                        }
                    })
                    .or_insert(effective_deadline);
            }
        }
    }
    (allowed_gpus_by_uid, uid_usernames)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct MockDriver {
        should_fail: AtomicBool,
    }

    impl ResourceDriver for MockDriver {
        fn kind(&self) -> &'static str {
            "gpu"
        }

        fn build_args(&self, uid: u32, allowed_ids: &[String]) -> Vec<String> {
            vec![format!("uid={uid}"), allowed_ids.join(",")]
        }

        fn apply(
            &self,
            _plan: &gpu_lease::reconcile::UserSlicePlan,
            _mode: ReconcileMode,
        ) -> Result<()> {
            if self.should_fail.load(Ordering::SeqCst) {
                anyhow::bail!("simulated systemctl failure");
            }
            Ok(())
        }
    }

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "gpu_lease_agent_{label}_{}_{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn test_seed_known_users_from_state_dir_ignores_temp_and_non_user_files() {
        let dir = temp_dir("seed");
        std::fs::write(dir.join("alice.env"), "export CUDA_VISIBLE_DEVICES=\"0\"\n").unwrap();
        std::fs::write(dir.join("bob.json"), "{}").unwrap();
        std::fs::write(dir.join("carol.env"), "").unwrap();
        std::fs::write(dir.join("carol.json"), "{}").unwrap();
        // Should be ignored: dotfiles/temp files, unrelated extensions, directories
        std::fs::write(dir.join(".alice.env.tmp"), "").unwrap();
        std::fs::write(dir.join(".bob.json.tmp"), "").unwrap();
        std::fs::write(dir.join(".hidden.env"), "").unwrap();
        std::fs::write(dir.join("readme.txt"), "hello").unwrap();
        std::fs::create_dir(dir.join("subdir.env")).unwrap();
        std::fs::create_dir(dir.join("subdir.json")).unwrap();

        let (known_users, known_state_users) = seed_known_users_from_state_dir(&dir);
        assert_eq!(
            known_users,
            BTreeSet::from(["alice".to_string(), "carol".to_string()])
        );
        assert_eq!(
            known_state_users,
            BTreeSet::from(["bob".to_string(), "carol".to_string()])
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_revoke_and_clear_retain_users_on_failure_and_succeed_on_retry() {
        let dir = temp_dir("retry");
        let bad_dir_file = dir.join("not_a_dir");
        std::fs::write(&bad_dir_file, "blocker").unwrap();

        let driver = MockDriver {
            should_fail: AtomicBool::new(true),
        };
        let mut known_users = BTreeSet::from(["alice".to_string(), "bob".to_string()]);
        let current_plan_users = BTreeSet::new();
        let mut uid_miss_counts = BTreeMap::new();

        // 1. Both fail: alice fails resolve_uid, bob fails driver.apply -> both stay in known_users
        revoke_released_users(
            &driver,
            &dir,
            ReconcileMode::Enforce,
            &mut known_users,
            &current_plan_users,
            &mut uid_miss_counts,
            |u| (u == "bob").then_some(1002),
        );
        assert!(known_users.contains("alice"));
        assert!(known_users.contains("bob"));

        // 2. driver.apply succeeds, but env file write fails (bad_dir_file is a file) -> bob stays in known_users
        driver.should_fail.store(false, Ordering::SeqCst);
        revoke_released_users(
            &driver,
            &bad_dir_file,
            ReconcileMode::Enforce,
            &mut known_users,
            &current_plan_users,
            &mut uid_miss_counts,
            |u| (u == "bob").then_some(1002),
        );
        assert!(known_users.contains("bob"));

        // 3. Next tick: both resolve_uid, driver.apply, and env file write succeed -> both removed
        revoke_released_users(
            &driver,
            &dir,
            ReconcileMode::Enforce,
            &mut known_users,
            &current_plan_users,
            &mut uid_miss_counts,
            |u| match u {
                "alice" => Some(1001),
                "bob" => Some(1002),
                _ => None,
            },
        );
        assert!(known_users.is_empty());
        assert_eq!(
            std::fs::read_to_string(dir.join("alice.env")).unwrap(),
            "export CUDA_VISIBLE_DEVICES=\"\"\n"
        );

        // 3b. Permanently deleted user: drops after MAX_UID_RESOLVE_RETRIES and clears stale .env
        let mut ghost_users = BTreeSet::from(["ghost".to_string()]);
        let mut ghost_misses = BTreeMap::new();
        for _ in 0..(MAX_UID_RESOLVE_RETRIES - 1) {
            revoke_released_users(
                &driver,
                &dir,
                ReconcileMode::Enforce,
                &mut ghost_users,
                &current_plan_users,
                &mut ghost_misses,
                |_| None,
            );
            assert!(ghost_users.contains("ghost"));
        }
        revoke_released_users(
            &driver,
            &dir,
            ReconcileMode::Enforce,
            &mut ghost_users,
            &current_plan_users,
            &mut ghost_misses,
            |_| None,
        );
        assert!(ghost_users.is_empty());
        assert!(ghost_misses.is_empty());
        assert_eq!(
            std::fs::read_to_string(dir.join("ghost.env")).unwrap(),
            "export CUDA_VISIBLE_DEVICES=\"\"\n"
        );

        // 4. clear_released_user_states: retains user on write error, removes on retry
        let now = chrono::Utc::now();
        let mut known_state_users = BTreeSet::from(["alice".to_string()]);
        let current_state_users = BTreeSet::new();
        clear_released_user_states(&bad_dir_file, &mut known_state_users, &current_state_users, now);
        assert!(known_state_users.contains("alice"));

        clear_released_user_states(&dir, &mut known_state_users, &current_state_users, now);
        assert!(known_state_users.is_empty());
        let state_raw = std::fs::read_to_string(dir.join("alice.json")).unwrap();
        let state_json: serde_json::Value = serde_json::from_str(&state_raw).unwrap();
        assert_eq!(state_json["leases"], serde_json::json!([]));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_build_guard_allowed_gpus_by_uid_handles_soft_overrun_and_normal_leases() {
        use gpu_lease::model::{Lease, LeaseStatus, Priority, ShareMode};

        let server_time = chrono::Utc::now();
        let make_lease = |id: &str,
                          user: &str,
                          node: &str,
                          kind: &str,
                          rids: &[&str],
                          status: LeaseStatus,
                          expires_at: chrono::DateTime<chrono::Utc>,
                          grace_ends_at: chrono::DateTime<chrono::Utc>| {
            Lease {
                lease_id: id.into(),
                platform_user: user.into(),
                node: node.into(),
                kind: kind.into(),
                resource_ids: rids.iter().map(|s| (*s).to_string()).collect(),
                priority: Priority::Normal,
                share_mode: ShareMode::Exclusive,
                vram_gb: None,
                status,
                task_name: "test".into(),
                created_at: server_time - chrono::Duration::hours(1),
                expires_at,
                grace_ends_at,
            }
        };

        let normal_exp = server_time + chrono::Duration::minutes(30);
        let normal_grace = server_time + chrono::Duration::minutes(40);
        let overrun_exp = server_time - chrono::Duration::minutes(5);
        let overrun_grace = server_time + chrono::Duration::minutes(10);

        let leases = vec![
            // Normal Active lease: deadline must stay fail-closed on expires_at
            make_lease(
                "l1",
                "alice",
                "node-1",
                "gpu",
                &["0"],
                LeaseStatus::Active,
                normal_exp,
                normal_grace,
            ),
            // Soft-overrun ExpiringSoon lease (expires_at <= server_time): must use grace_ends_at
            make_lease(
                "l2",
                "bob",
                "node-1",
                "gpu",
                &["1"],
                LeaseStatus::ExpiringSoon,
                overrun_exp,
                overrun_grace,
            ),
            // GracePeriod lease (allows_new_open == false): must be excluded
            make_lease(
                "l3",
                "carol",
                "node-1",
                "gpu",
                &["2"],
                LeaseStatus::GracePeriod,
                overrun_exp,
                overrun_grace,
            ),
            // Other node / non-gpu leases: must be excluded
            make_lease(
                "l4",
                "alice",
                "node-2",
                "gpu",
                &["0"],
                LeaseStatus::Active,
                normal_exp,
                normal_grace,
            ),
            make_lease(
                "l5",
                "alice",
                "node-1",
                "cpu",
                &["0"],
                LeaseStatus::Active,
                normal_exp,
                normal_grace,
            ),
        ];

        let mut user_map = BTreeMap::new();
        user_map.insert("bob".into(), "bob_linux".into());

        let (allowed, usernames) =
            build_guard_allowed_gpus_by_uid("node-1", &leases, &user_map, server_time, |u| match u {
                "alice" => Some(1001),
                "bob_linux" => Some(1002),
                "carol" => Some(1003),
                _ => None,
            });

        assert_eq!(allowed.get(&1001).and_then(|m| m.get("0")), Some(&normal_exp));
        assert_eq!(allowed.get(&1002).and_then(|m| m.get("1")), Some(&overrun_grace));
        assert!(!allowed.contains_key(&1003));
        assert_eq!(usernames.get(&1001).map(String::as_str), Some("alice"));
        assert_eq!(usernames.get(&1002).map(String::as_str), Some("bob_linux"));
    }
}

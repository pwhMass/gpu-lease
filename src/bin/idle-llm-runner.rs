use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::{Parser, ValueEnum};
use serde::Deserialize;
use serde_json::json;
use tracing::{info, warn};

use gpu_lease::model::{ActionPayload, LeaseStatus, RequestOutcome};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum EngineMode {
    /// vLLM sleep/wake_up HTTP API (`POST /wake_up`, `POST /sleep?level=1`)
    Vllm,
    /// SGLang memory-saver HTTP API (`POST /resume_memory_occupation`, `POST /release_memory_occupation`)
    Sglang,
    /// Docker container lifecycle (`docker start` + `/v1/models` readiness, `docker stop -t 5` on yield)
    Docker,
}

#[derive(Parser)]
#[command(
    name = "idle-llm-runner",
    about = "Decoupled Spot Runner for idle GPU LLM serving (vLLM, SGLang, or Docker container): acquires Spot lease, starts/wakes engine, notifies external LLM gateway, and stops/sleeps on preemption."
)]
struct Cli {
    /// gpu-lease 中心控制面地址（例如 http://100.x.x.x:8787）
    #[arg(long)]
    lease_server: String,

    /// idle-llm 专用用户的 Bearer Token
    #[arg(long)]
    lease_token: String,

    /// 运行本机的节点名（如 node-a）
    #[arg(long)]
    node: String,

    /// 申请空闲 GPU 数量（1 表示单卡，2 表示同 Switch TP=2）
    #[arg(long, default_value_t = 1)]
    gpu_count: usize,

    /// 每次 Spot 租约时长（小时）
    #[arg(long, default_value_t = 1.0)]
    lease_hours: f64,

    /// 可选过滤 GPU 型号（如 RTX-PRO-6000）
    #[arg(long)]
    gpu_model: Option<String>,

    /// 本机租约状态文件（由 gpu-lease-agent 维护，例如 /run/gpu-leases/idle-llm.json）
    #[arg(long, default_value = "/run/gpu-leases/idle-llm.json")]
    lease_file: PathBuf,

    /// 推理引擎控制模式：vllm / sglang / docker
    #[arg(long, value_enum, default_value_t = EngineMode::Vllm)]
    engine_mode: EngineMode,

    /// Docker 模式下的目标容器名（仅 --engine-mode docker 时必填）
    #[arg(long)]
    docker_container: Option<String>,

    /// 本机推理引擎 HTTP 地址（vllm/sglang 控制端点，以及 docker 模式 /v1/models 就绪探测地址）
    #[arg(long, default_value = "http://127.0.0.1:30000")]
    engine_url: String,

    /// Docker 模式等待 /v1/models 就绪的超时时间（秒）
    #[arg(long, default_value_t = 360)]
    ready_timeout_secs: u64,

    /// 目标节点连续 FREE 满该秒数后才申请 Spot 租约（0 表示不等待冷却，直接试探）
    #[arg(long, default_value_t = 0)]
    idle_cooldown_secs: u64,

    /// 外部独立 LLM 网关上线钩子命令（可选；环境变量 GPU_LEASE_IDS/GPU_LEASE_NODE 可用）
    #[arg(long)]
    gateway_on_up_cmd: Option<String>,

    /// 外部独立 LLM 网关下线摘流钩子命令（可选；抢占时最先执行）
    #[arg(long)]
    gateway_on_down_cmd: Option<String>,

    /// 空闲抢占试探间隔（秒，卡忙或刚被抢占后的退避时间）
    #[arg(long, default_value_t = 60)]
    retry_secs: u64,

    /// 服务期间监听本机租约状态文件的轮询间隔（秒）
    #[arg(long, default_value_t = 1)]
    watch_secs: u64,
}

#[derive(Deserialize)]
struct LeaseStateFile {
    leases: Vec<ActionPayload>,
}

#[derive(Deserialize)]
struct OverviewResp {
    nodes: Vec<OverviewNode>,
}

#[derive(Deserialize)]
struct OverviewNode {
    node: String,
    online: bool,
    resources: Vec<OverviewResource>,
}

#[derive(Deserialize)]
struct OverviewResource {
    availability: String,
    #[serde(default)]
    labels: serde_json::Map<String, serde_json::Value>,
}

fn run_hook(cmd: Option<&str>, node: &str, gpus: &[String]) {
    let Some(script) = cmd.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    let res = Command::new("sh")
        .args(["-c", script])
        .env("GPU_LEASE_NODE", node)
        .env("GPU_LEASE_IDS", gpus.join(","))
        .status();
    match res {
        Ok(st) if st.success() => info!(cmd = script, "gateway hook succeeded"),
        Ok(st) => warn!(cmd = script, status = %st, "gateway hook exited non-zero"),
        Err(e) => warn!(cmd = script, error = %e, "gateway hook failed to spawn"),
    }
}

fn read_lease_event(lease_file: &Path, lease_id: &str) -> Option<Option<LeaseStatus>> {
    let raw = fs::read_to_string(lease_file).ok()?;
    let doc = serde_json::from_str::<LeaseStateFile>(&raw).ok()?;
    Some(
        doc.leases
            .into_iter()
            .find(|l| l.lease_id == lease_id)
            .map(|p| p.event),
    )
}

const RENEW_DEBOUNCE: Duration = Duration::from_secs(30);
const SYNC_GRACE: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WakeOutcome {
    Ready,
    Failed,
    Shutdown,
}

fn is_preempt_or_release(status: LeaseStatus) -> bool {
    matches!(
        status,
        LeaseStatus::Preempted | LeaseStatus::GracePeriod | LeaseStatus::Released
    )
}

fn should_attempt_renew(
    last_renew_attempt: &Option<(String, Instant)>,
    lease_id: &str,
    now: Instant,
) -> bool {
    match last_renew_attempt {
        Some((prev_id, prev_at)) if prev_id == lease_id => {
            now.saturating_duration_since(*prev_at) >= RENEW_DEBOUNCE
        }
        _ => true,
    }
}

fn lease_missing_is_fatal(seen_in_lease_file: bool, acquired_at: Instant, now: Instant) -> bool {
    seen_in_lease_file || now.saturating_duration_since(acquired_at) >= SYNC_GRACE
}

fn lease_file_unreadable_is_fatal(unreadable_since: &mut Option<Instant>, now: Instant) -> bool {
    let since = *unreadable_since.get_or_insert(now);
    now.saturating_duration_since(since) >= SYNC_GRACE
}

async fn node_has_free_gpus(http: &reqwest::Client, cli: &Cli) -> Option<bool> {
    let url = format!("{}/api/overview?kind=gpu", cli.lease_server.trim_end_matches('/'));
    let resp = http
        .get(&url)
        .bearer_auth(&cli.lease_token)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let overview: OverviewResp = resp.json().await.ok()?;
    let node = overview.nodes.into_iter().find(|n| n.node == cli.node)?;
    if !node.online {
        return Some(false);
    }
    let free_count = node
        .resources
        .into_iter()
        .filter(|r| r.availability == "FREE")
        .filter(|r| {
            cli.gpu_model.as_deref().is_none_or(|m| {
                r.labels
                    .get("model")
                    .and_then(|v| v.as_str())
                    .is_some_and(|actual| actual == m)
            })
        })
        .count();
    Some(free_count >= cli.gpu_count)
}

fn docker_container_running(container: &str) -> bool {
    Command::new("docker")
        .args(["inspect", "-f", "{{.State.Running}}", container])
        .output()
        .ok()
        .is_some_and(|o| o.status.success() && String::from_utf8_lossy(&o.stdout).trim() == "true")
}

fn docker_start_container(container: &str) -> bool {
    if docker_container_running(container) {
        info!(container = container, "docker container already running");
        return true;
    }
    match Command::new("docker").args(["start", container]).status() {
        Ok(st) if st.success() => {
            info!(container = container, "docker container started");
            true
        }
        Ok(st) => {
            warn!(container = container, status = %st, "docker start exited non-zero");
            false
        }
        Err(e) => {
            warn!(container = container, error = %e, "docker start failed to spawn");
            false
        }
    }
}

fn docker_stop_container(container: &str) {
    match Command::new("docker")
        .args(["stop", "-t", "5", container])
        .status()
    {
        Ok(st) if st.success() => info!(container = container, "docker container stopped"),
        Ok(st) => warn!(container = container, status = %st, "docker stop exited non-zero"),
        Err(e) => warn!(container = container, error = %e, "docker stop failed to spawn"),
    }
}

async fn probe_models_ready(http: &reqwest::Client, engine_url: &str) -> bool {
    let url = format!("{}/v1/models", engine_url.trim_end_matches('/'));
    http.get(&url)
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .is_ok_and(|r| r.status().is_success())
}

async fn engine_wake_up(
    http: &reqwest::Client,
    cli: &Cli,
    lease_id: &str,
    acquired_at: Instant,
) -> WakeOutcome {
    match cli.engine_mode {
        EngineMode::Vllm => {
            let url = format!("{}/wake_up", cli.engine_url.trim_end_matches('/'));
            match http.post(&url).send().await {
                Ok(r) if r.status().is_success() => {
                    info!(url = %url, "vLLM inference engine woke up");
                    WakeOutcome::Ready
                }
                Ok(r) => {
                    warn!(url = %url, status = %r.status(), "vLLM wake_up returned non-2xx");
                    WakeOutcome::Failed
                }
                Err(e) => {
                    warn!(url = %url, error = %e, "vLLM wake_up request failed");
                    WakeOutcome::Failed
                }
            }
        }
        EngineMode::Sglang => {
            let url = format!(
                "{}/resume_memory_occupation",
                cli.engine_url.trim_end_matches('/')
            );
            match http.post(&url).json(&json!({})).send().await {
                Ok(r) if r.status().is_success() => {
                    info!(url = %url, "SGLang inference engine resumed memory occupation");
                    WakeOutcome::Ready
                }
                Ok(r) => {
                    warn!(url = %url, status = %r.status(), "SGLang resume_memory_occupation returned non-2xx");
                    WakeOutcome::Failed
                }
                Err(e) => {
                    warn!(url = %url, error = %e, "SGLang resume_memory_occupation request failed");
                    WakeOutcome::Failed
                }
            }
        }
        EngineMode::Docker => {
            let Some(container) = cli.docker_container.as_deref() else {
                warn!("--docker-container is required when --engine-mode=docker");
                return WakeOutcome::Failed;
            };
            if !docker_start_container(container) {
                return WakeOutcome::Failed;
            }
            let deadline = Instant::now() + Duration::from_secs(cli.ready_timeout_secs.max(10));
            let mut seen_in_lease_file = false;
            let mut unreadable_since: Option<Instant> = None;
            while Instant::now() < deadline {
                let now = Instant::now();
                match read_lease_event(&cli.lease_file, lease_id) {
                    Some(Some(ev)) => {
                        seen_in_lease_file = true;
                        unreadable_since = None;
                        if is_preempt_or_release(ev) {
                            info!(lease_id = %lease_id, event = ?ev, "spot lease preempted during container startup");
                            return WakeOutcome::Failed;
                        }
                    }
                    Some(None) => {
                        unreadable_since = None;
                        if lease_missing_is_fatal(seen_in_lease_file, acquired_at, now) {
                            info!(lease_id = %lease_id, "spot lease disappeared from state file during container startup");
                            return WakeOutcome::Failed;
                        }
                    }
                    None => {
                        if lease_file_unreadable_is_fatal(&mut unreadable_since, now) {
                            warn!(
                                lease_id = %lease_id,
                                lease_file = %cli.lease_file.display(),
                                "state file unreadable/missing past sync grace during container startup"
                            );
                            return WakeOutcome::Failed;
                        }
                    }
                }
                if !docker_container_running(container) {
                    warn!(container = container, "docker container exited before becoming ready");
                    return WakeOutcome::Failed;
                }
                if probe_models_ready(http, &cli.engine_url).await {
                    info!(container = container, url = %cli.engine_url, "docker inference engine ready");
                    return WakeOutcome::Ready;
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(3)) => {}
                    _ = shutdown_signal() => {
                        info!("shutdown signal received during container startup");
                        return WakeOutcome::Shutdown;
                    }
                }
            }
            warn!(
                container = container,
                timeout_secs = cli.ready_timeout_secs,
                "docker inference engine timed out waiting for /v1/models"
            );
            WakeOutcome::Failed
        }
    }
}

async fn engine_sleep(http: &reqwest::Client, cli: &Cli) {
    match cli.engine_mode {
        EngineMode::Vllm => {
            let url = format!("{}/sleep?level=1", cli.engine_url.trim_end_matches('/'));
            match http.post(&url).send().await {
                Ok(r) if r.status().is_success() => info!(url = %url, "vLLM inference engine entered sleep"),
                Ok(r) => warn!(url = %url, status = %r.status(), "vLLM sleep returned non-2xx"),
                Err(e) => warn!(url = %url, error = %e, "vLLM sleep request failed"),
            }
        }
        EngineMode::Sglang => {
            let url = format!(
                "{}/release_memory_occupation",
                cli.engine_url.trim_end_matches('/')
            );
            match http.post(&url).json(&json!({})).send().await {
                Ok(r) if r.status().is_success() => {
                    info!(url = %url, "SGLang inference engine released memory occupation")
                }
                Ok(r) => warn!(url = %url, status = %r.status(), "SGLang release_memory_occupation returned non-2xx"),
                Err(e) => warn!(url = %url, error = %e, "SGLang release_memory_occupation request failed"),
            }
        }
        EngineMode::Docker => {
            if let Some(container) = cli.docker_container.as_deref() {
                docker_stop_container(container);
            }
        }
    }
}

async fn release_lease(http: &reqwest::Client, cli: &Cli, lease_id: &str) {
    let rel_url = format!(
        "{}/api/leases/{}/release",
        cli.lease_server.trim_end_matches('/'),
        lease_id
    );
    let _ = http
        .post(&rel_url)
        .bearer_auth(&cli.lease_token)
        .send()
        .await;
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

async fn sleep_or_shutdown(dur: Duration) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(dur) => false,
        _ = shutdown_signal() => true,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "idle_llm_runner=info".into()),
        )
        .init();

    let cli = Cli::parse();
    if cli.engine_mode == EngineMode::Docker && cli.docker_container.as_deref().unwrap_or("").is_empty() {
        anyhow::bail!("--docker-container must be set when --engine-mode=docker");
    }

    let http = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .build()?;

    let req_url = format!("{}/api/leases/request", cli.lease_server.trim_end_matches('/'));
    info!(
        node = %cli.node,
        gpus = cli.gpu_count,
        mode = ?cli.engine_mode,
        cooldown_secs = cli.idle_cooldown_secs,
        "idle-llm-runner started"
    );

    let mut idle_since: Option<Instant> = None;

    loop {
        // 0. 若配置了空闲冷却期，要求目标节点连续 FREE 满 idle_cooldown_secs 后再抢 Spot 租约
        if cli.idle_cooldown_secs > 0 {
            match node_has_free_gpus(&http, &cli).await {
                Some(true) => {
                    let since = *idle_since.get_or_insert_with(|| {
                        info!(
                            node = %cli.node,
                            cooldown_secs = cli.idle_cooldown_secs,
                            "node is FREE; starting idle cooldown timer"
                        );
                        Instant::now()
                    });
                    let elapsed = since.elapsed().as_secs();
                    if elapsed < cli.idle_cooldown_secs {
                        let remaining = cli.idle_cooldown_secs - elapsed;
                        let step = remaining.min(cli.retry_secs.max(5));
                        if sleep_or_shutdown(Duration::from_secs(step)).await {
                            info!("shutdown signal received during cooldown; exiting");
                            return Ok(());
                        }
                        continue;
                    }
                }
                Some(false) => {
                    if idle_since.take().is_some() {
                        info!(node = %cli.node, "node became busy during cooldown; resetting timer");
                    }
                    if sleep_or_shutdown(Duration::from_secs(cli.retry_secs.max(5))).await {
                        info!("shutdown signal received while waiting for FREE GPU; exiting");
                        return Ok(());
                    }
                    continue;
                }
                None => {
                    idle_since = None;
                    warn!("failed to query /api/overview during cooldown check; backing off");
                    if sleep_or_shutdown(Duration::from_secs(cli.retry_secs.max(5))).await {
                        return Ok(());
                    }
                    continue;
                }
            }
        }

        // 1. 尝试申请 Spot 租约
        let mut selector = serde_json::Map::new();
        if let Some(m) = &cli.gpu_model {
            selector.insert("model".into(), json!(m));
        }

        let body = json!({
            "kind": "gpu",
            "count": cli.gpu_count,
            "hours": cli.lease_hours.max(0.1),
            "priority": "spot",
            "task_name": format!("idle-llm-{}", cli.node),
            "preferred_node": cli.node,
            "label_selector": selector,
        });

        let outcome: Option<RequestOutcome> = match http
            .post(&req_url)
            .bearer_auth(&cli.lease_token)
            .json(&body)
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => r.json().await.ok(),
            Ok(r) => {
                warn!(status = %r.status(), "spot lease request failed");
                None
            }
            Err(e) => {
                warn!(error = %e, "spot lease request error");
                None
            }
        };

        let Some(out) = outcome.filter(|o| o.granted) else {
            idle_since = None;
            if sleep_or_shutdown(Duration::from_secs(cli.retry_secs.max(5))).await {
                return Ok(());
            }
            continue;
        };

        let Some(lease) = out.lease else {
            idle_since = None;
            if sleep_or_shutdown(Duration::from_secs(cli.retry_secs.max(5))).await {
                return Ok(());
            }
            continue;
        };
        let lease_id = lease.lease_id.clone();
        let gpus = lease.resource_ids.clone();
        let acquired_at = Instant::now();
        idle_since = None;
        info!(lease_id = %lease_id, gpus = ?gpus, "acquired Spot lease");

        // 2. 启动/唤醒本地推理引擎并通知外部独立网关上线
        match engine_wake_up(&http, &cli, &lease_id, acquired_at).await {
            WakeOutcome::Ready => {}
            WakeOutcome::Shutdown => {
                info!(lease_id = %lease_id, "shutdown signal received during engine startup; rolling back Spot lease and exiting");
                run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                engine_sleep(&http, &cli).await;
                release_lease(&http, &cli, &lease_id).await;
                return Ok(());
            }
            WakeOutcome::Failed => {
                warn!(lease_id = %lease_id, "engine failed to wake/start; rolling back Spot lease");
                run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                engine_sleep(&http, &cli).await;
                release_lease(&http, &cli, &lease_id).await;
                if sleep_or_shutdown(Duration::from_secs(cli.retry_secs.max(5))).await {
                    return Ok(());
                }
                continue;
            }
        }
        run_hook(cli.gateway_on_up_cmd.as_deref(), &cli.node, &gpus);

        // 3. 持续监听本机状态文件；遇到 PREEMPTED / GRACE_PERIOD / RELEASED 立刻优雅撤离
        let mut yielded = false;
        let mut seen_in_lease_file = false;
        let mut unreadable_since: Option<Instant> = None;
        let mut last_renew_attempt: Option<(String, Instant)> = None;

        while !yielded {
            if sleep_or_shutdown(Duration::from_secs(cli.watch_secs.max(1))).await {
                info!(lease_id = %lease_id, "shutdown signal received while serving; yielding GPU cleanly");
                run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                engine_sleep(&http, &cli).await;
                release_lease(&http, &cli, &lease_id).await;
                return Ok(());
            }

            if cli.engine_mode == EngineMode::Docker {
                if let Some(container) = cli.docker_container.as_deref() {
                    if !docker_container_running(container) {
                        warn!(lease_id = %lease_id, container = container, "docker container stopped unexpectedly; releasing Spot lease");
                        run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                        release_lease(&http, &cli, &lease_id).await;
                        yielded = true;
                        continue;
                    }
                }
            }

            let now = Instant::now();
            let Some(found) = read_lease_event(&cli.lease_file, &lease_id) else {
                if lease_file_unreadable_is_fatal(&mut unreadable_since, now) {
                    warn!(
                        lease_id = %lease_id,
                        lease_file = %cli.lease_file.display(),
                        "state file continuously missing/unreadable past sync grace; yielding GPU"
                    );
                    run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                    engine_sleep(&http, &cli).await;
                    release_lease(&http, &cli, &lease_id).await;
                    yielded = true;
                }
                continue;
            };
            unreadable_since = None;

            match found {
                Some(LeaseStatus::ExpiringSoon) => {
                    seen_in_lease_file = true;
                    if should_attempt_renew(&last_renew_attempt, &lease_id, now) {
                        last_renew_attempt = Some((lease_id.clone(), now));
                        // 无竞争快到期时主动续约（同租约 30s 防抖）
                        let renew_url = format!(
                            "{}/api/leases/{}/renew",
                            cli.lease_server.trim_end_matches('/'),
                            lease_id
                        );
                        let _ = http
                            .post(&renew_url)
                            .bearer_auth(&cli.lease_token)
                            .json(&json!({"add_hours": cli.lease_hours.max(0.5)}))
                            .send()
                            .await;
                    }
                }
                Some(ev) if is_preempt_or_release(ev) => {
                    seen_in_lease_file = true;
                    info!(lease_id = %lease_id, event = ?ev, "spot lease preempted/expiring; yielding GPU");
                    // 先从外部网关摘流 -> 再停止容器/休眠推理引擎释放显存 -> 最后调接口交卡
                    run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                    engine_sleep(&http, &cli).await;
                    release_lease(&http, &cli, &lease_id).await;
                    yielded = true;
                }
                Some(_) => {
                    seen_in_lease_file = true;
                }
                None => {
                    // 等待 gpu-lease-agent 首次将新租约同步落盘，避免刚获批即误判退出
                    if !lease_missing_is_fatal(seen_in_lease_file, acquired_at, now) {
                        continue;
                    }
                    info!(lease_id = %lease_id, "spot lease no longer present in state file; yielding GPU");
                    run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                    engine_sleep(&http, &cli).await;
                    release_lease(&http, &cli, &lease_id).await;
                    yielded = true;
                }
            }
        }

        // 被抢占后退避一段时间再试探
        if sleep_or_shutdown(Duration::from_secs(cli.retry_secs.max(5))).await {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_preempt_or_release() {
        assert!(is_preempt_or_release(LeaseStatus::Preempted));
        assert!(is_preempt_or_release(LeaseStatus::GracePeriod));
        assert!(is_preempt_or_release(LeaseStatus::Released));
        assert!(!is_preempt_or_release(LeaseStatus::Active));
        assert!(!is_preempt_or_release(LeaseStatus::ExpiringSoon));
        assert!(!is_preempt_or_release(LeaseStatus::Queued));
    }

    #[test]
    fn test_should_attempt_renew_debounce() {
        let base = Instant::now();
        assert!(should_attempt_renew(&None, "lease-1", base));

        let last = Some(("lease-1".to_string(), base));
        assert!(!should_attempt_renew(
            &last,
            "lease-1",
            base + Duration::from_secs(1)
        ));
        assert!(!should_attempt_renew(
            &last,
            "lease-1",
            base + Duration::from_secs(29)
        ));
        assert!(should_attempt_renew(
            &last,
            "lease-1",
            base + Duration::from_secs(30)
        ));
        // Different lease ID is never blocked by previous lease's debounce
        assert!(should_attempt_renew(
            &last,
            "lease-2",
            base + Duration::from_secs(1)
        ));
    }

    #[test]
    fn test_lease_missing_is_fatal() {
        let acquired = Instant::now();
        assert!(!lease_missing_is_fatal(
            false,
            acquired,
            acquired + Duration::from_secs(5)
        ));
        assert!(lease_missing_is_fatal(
            true,
            acquired,
            acquired + Duration::from_secs(1)
        ));
        assert!(lease_missing_is_fatal(
            false,
            acquired,
            acquired + SYNC_GRACE
        ));
    }

    #[test]
    fn test_lease_file_unreadable_is_fatal() {
        let t0 = Instant::now();
        let mut unreadable_since = None;

        // First unreadable read records start time and is not yet fatal
        assert!(!lease_file_unreadable_is_fatal(&mut unreadable_since, t0));
        assert_eq!(unreadable_since, Some(t0));

        // Still within SYNC_GRACE -> not fatal
        assert!(!lease_file_unreadable_is_fatal(
            &mut unreadable_since,
            t0 + SYNC_GRACE - Duration::from_secs(1)
        ));

        // Continuously unreadable past SYNC_GRACE -> fatal
        assert!(lease_file_unreadable_is_fatal(
            &mut unreadable_since,
            t0 + SYNC_GRACE
        ));

        // Resetting on successful read starts a fresh grace window on next failure
        unreadable_since = None;
        let t1 = t0 + Duration::from_secs(100);
        assert!(!lease_file_unreadable_is_fatal(&mut unreadable_since, t1));
        assert!(!lease_file_unreadable_is_fatal(
            &mut unreadable_since,
            t1 + Duration::from_secs(10)
        ));
        assert!(lease_file_unreadable_is_fatal(
            &mut unreadable_since,
            t1 + SYNC_GRACE
        ));
    }

    #[test]
    fn test_read_lease_event_states() {
        let tmp_path = std::env::temp_dir().join(format!(
            "idle-llm-runner-test-{}.json",
            std::process::id()
        ));
        let _ = fs::remove_file(&tmp_path);

        // Missing file -> None
        assert_eq!(read_lease_event(&tmp_path, "L-1"), None);

        // Malformed JSON -> None
        fs::write(&tmp_path, "{bad json").unwrap();
        assert_eq!(read_lease_event(&tmp_path, "L-1"), None);

        // Valid state file with one lease
        let payload = serde_json::json!({
            "leases": [{
                "event": "EXPIRING_SOON",
                "lease_id": "L-1",
                "node": "node-a",
                "kind": "gpu",
                "resource_ids": ["0"],
                "priority": "SPOT",
                "remaining_seconds": 120,
                "grace_remaining_seconds": 0,
                "can_renew": true,
                "next_actions": []
            }]
        });
        fs::write(&tmp_path, payload.to_string()).unwrap();

        assert_eq!(
            read_lease_event(&tmp_path, "L-1"),
            Some(Some(LeaseStatus::ExpiringSoon))
        );
        assert_eq!(read_lease_event(&tmp_path, "L-MISSING"), Some(None));

        let _ = fs::remove_file(&tmp_path);
    }

    #[test]
    fn test_cli_parses_empty_optional_string_flags() {
        let cli = Cli::try_parse_from([
            "idle-llm-runner",
            "--lease-server",
            "http://127.0.0.1:8787",
            "--lease-token",
            "tok",
            "--node",
            "node-a",
            "--engine-mode",
            "sglang",
            "--docker-container",
            "",
            "--gateway-on-up-cmd",
            "",
            "--gateway-on-down-cmd",
            "",
        ])
        .expect("empty optional string flags should parse cleanly");
        assert_eq!(cli.engine_mode, EngineMode::Sglang);
        assert_eq!(cli.docker_container.as_deref(), Some(""));
        assert_eq!(cli.gateway_on_up_cmd.as_deref(), Some(""));
        assert_eq!(cli.gateway_on_down_cmd.as_deref(), Some(""));
    }
}

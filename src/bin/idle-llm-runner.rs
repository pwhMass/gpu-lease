use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use serde::Deserialize;
use serde_json::json;
use tracing::{info, warn};

use gpu_lease::model::{ActionPayload, LeaseStatus, RequestOutcome};

#[derive(Parser)]
#[command(
    name = "idle-llm-runner",
    about = "Decoupled Spot Runner for idle GPU LLM serving (e.g. SGLang Qwen4): acquires Spot lease, wakes SGLang, notifies external LLM gateway, and sleeps/yields on preemption."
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

    /// 可选过滤 GPU 型号（如 RTX-PRO-6000）
    #[arg(long)]
    gpu_model: Option<String>,

    /// 本机租约状态文件（由 gpu-lease-agent 维护，例如 /run/gpu-leases/idle-llm.json）
    #[arg(long, default_value = "/run/gpu-leases/idle-llm.json")]
    lease_file: PathBuf,

    /// 本机 SGLang / vLLM 控制地址（支持 POST /wake_up 与 POST /sleep?level=1）
    #[arg(long, default_value = "http://127.0.0.1:30000")]
    engine_url: String,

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

fn run_hook(cmd: Option<&str>, node: &str, gpus: &[String]) {
    let Some(script) = cmd else {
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

async fn engine_wake_up(http: &reqwest::Client, engine_url: &str) -> bool {
    let url = format!("{}/wake_up", engine_url.trim_end_matches('/'));
    match http.post(&url).send().await {
        Ok(r) if r.status().is_success() => {
            info!(url = %url, "inference engine woke up");
            true
        }
        Ok(r) => {
            warn!(url = %url, status = %r.status(), "engine wake_up returned non-2xx");
            false
        }
        Err(e) => {
            warn!(url = %url, error = %e, "engine wake_up request failed");
            false
        }
    }
}

async fn engine_sleep(http: &reqwest::Client, engine_url: &str) {
    let url = format!("{}/sleep?level=1", engine_url.trim_end_matches('/'));
    match http.post(&url).send().await {
        Ok(r) if r.status().is_success() => info!(url = %url, "inference engine entered sleep"),
        Ok(r) => warn!(url = %url, status = %r.status(), "engine sleep returned non-2xx"),
        Err(e) => warn!(url = %url, error = %e, "engine sleep request failed"),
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
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .build()?;

    let req_url = format!("{}/api/leases/request", cli.lease_server.trim_end_matches('/'));
    info!(node = %cli.node, gpus = cli.gpu_count, "idle-llm-runner started");

    loop {
        // 1. 尝试申请 Spot 租约
        let mut selector = serde_json::Map::new();
        if let Some(m) = &cli.gpu_model {
            selector.insert("model".into(), json!(m));
        }

        let body = json!({
            "kind": "gpu",
            "count": cli.gpu_count,
            "hours": 1.0,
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
            tokio::time::sleep(Duration::from_secs(cli.retry_secs.max(5))).await;
            continue;
        };

        let Some(lease) = out.lease else {
            tokio::time::sleep(Duration::from_secs(cli.retry_secs.max(5))).await;
            continue;
        };
        let lease_id = lease.lease_id.clone();
        let gpus = lease.resource_ids.clone();
        info!(lease_id = %lease_id, gpus = ?gpus, "acquired Spot lease");

        // 2. 唤醒本地 SGLang/vLLM 并通知外部独立网关上线
        if engine_wake_up(&http, &cli.engine_url).await {
            run_hook(cli.gateway_on_up_cmd.as_deref(), &cli.node, &gpus);
        }

        // 3. 持续监听本机状态文件；遇到 PREEMPTED / GRACE_PERIOD / RELEASED 立刻优雅撤离
        let mut yielded = false;
        while !yielded {
            tokio::time::sleep(Duration::from_secs(cli.watch_secs.max(1))).await;

            let Ok(raw) = fs::read_to_string(&cli.lease_file) else {
                continue;
            };
            let Ok(doc) = serde_json::from_str::<LeaseStateFile>(&raw) else {
                continue;
            };

            match doc.leases.into_iter().find(|l| l.lease_id == lease_id) {
                Some(payload) if payload.event == LeaseStatus::ExpiringSoon => {
                    // 无竞争快到期时主动续约 1 小时
                    let renew_url = format!(
                        "{}/api/leases/{}/renew",
                        cli.lease_server.trim_end_matches('/'),
                        lease_id
                    );
                    let _ = http
                        .post(&renew_url)
                        .bearer_auth(&cli.lease_token)
                        .json(&json!({"add_hours": 1.0}))
                        .send()
                        .await;
                }
                Some(payload)
                    if matches!(
                        payload.event,
                        LeaseStatus::Preempted | LeaseStatus::GracePeriod | LeaseStatus::Released
                    ) =>
                {
                    info!(lease_id = %lease_id, event = ?payload.event, "spot lease preempted/expiring; yielding GPU");
                    // 先从外部网关摘流 -> 再让推理引擎 sleep 释放显存 -> 最后调接口交卡
                    run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                    engine_sleep(&http, &cli.engine_url).await;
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
                    yielded = true;
                }
                None => {
                    // 状态文件已无该租约，确保安全摘流并休眠
                    run_hook(cli.gateway_on_down_cmd.as_deref(), &cli.node, &gpus);
                    engine_sleep(&http, &cli.engine_url).await;
                    yielded = true;
                }
                Some(_) => {}
            }
        }

        // 被抢占后退避一段时间再试探
        tokio::time::sleep(Duration::from_secs(cli.retry_secs.max(5))).await;
    }
}

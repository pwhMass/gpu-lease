use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use clap::Parser;
use tracing::info;

use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::policy::PolicyManager;
use gpu_lease::store::{
    LeaseStore, SchedulerPolicy, DEFAULT_HIGH_SELF_SERVICE_MAX_HOURS,
    DEFAULT_HIGH_SELF_SERVICE_WEEKLY_QUOTA,
};

#[derive(Parser)]
#[command(
    name = "gpu-lease-server",
    about = "Unified axum gateway: REST API + MCP Streamable HTTP + Idle LLM OpenAI SSE Proxy"
)]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:8787")]
    listen: SocketAddr,

    #[arg(long, default_value = "/tmp/gpu-lease.db")]
    db: PathBuf,

    /// 租约状态机后台推进周期（秒）
    #[arg(long, default_value_t = 5)]
    tick_secs: u64,

    /// 无人排队/无他人预约/非空转时，非 Spot 租约到期暂不强停（软超期）；设为 false 回退严格到期清场
    #[arg(
        long,
        env = "GPU_LEASE_SOFT_OVERRUN_WHEN_UNCONTESTED",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    soft_overrun_when_uncontested: bool,

    /// 普通用户每 7 天可自助发起 HIGH 优先插队的次数上限（0 = 仅管理员可用 HIGH）
    #[arg(
        long,
        env = "GPU_LEASE_HIGH_SELF_SERVICE_WEEKLY_QUOTA",
        default_value_t = DEFAULT_HIGH_SELF_SERVICE_WEEKLY_QUOTA
    )]
    high_self_service_weekly_quota: usize,

    /// 普通用户自助 HIGH 单次最大时长（小时）
    #[arg(
        long,
        env = "GPU_LEASE_HIGH_SELF_SERVICE_MAX_HOURS",
        default_value_t = DEFAULT_HIGH_SELF_SERVICE_MAX_HOURS
    )]
    high_self_service_max_hours: f64,

    /// 可选 TOML 模板化用户策略配置文件路径（支持运行期热加载）
    #[arg(long, env = "GPU_LEASE_POLICY_FILE")]
    policy_file: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "gpu_lease=info,tower_http=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let mut store = LeaseStore::open(&cli.db)?;
    store.set_policy(SchedulerPolicy {
        soft_overrun_when_uncontested: cli.soft_overrun_when_uncontested,
        high_self_service_weekly_quota: cli.high_self_service_weekly_quota,
        high_self_service_max_hours: cli.high_self_service_max_hours,
    });
    if let Some(ref policy_path) = cli.policy_file {
        let pm = PolicyManager::from_file(policy_path.clone())?;
        store.set_policy_manager(pm);
        info!(policy_file = %policy_path.display(), "loaded user policy config");
    }
    let state = AppState::new(store);

    // 后台定时推进租约状态机（ExpiringSoon / GracePeriod / Released）
    let tick_store = state.store.clone();
    let tick_notify = state.lease_events.clone();
    let tick_interval = Duration::from_secs(cli.tick_secs.max(1));
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(tick_interval);
        loop {
            ticker.tick().await;
            let now = Utc::now();
            let transitioned = if let Ok(mut guard) = tick_store.lock() {
                if guard.reload_policy_if_changed() {
                    info!("hot-reloaded user policy config");
                }
                if let Ok(moved) = guard.tick(now) {
                    let changed = !moved.is_empty();
                    for l in moved {
                        info!(
                            lease_id = %l.lease_id,
                            user = %l.platform_user,
                            status = %l.status.as_str(),
                            "lease transitioned"
                        );
                    }
                    changed
                } else {
                    false
                }
            } else {
                false
            };
            if transitioned {
                tick_notify.notify_waiters();
            }
        }
    });

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind(cli.listen).await?;
    let local_addr = listener.local_addr()?;
    info!(addr = %local_addr, db = %cli.db.display(), "gpu-lease-server listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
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
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    info!("shutdown signal received; stopping gpu-lease-server");
}

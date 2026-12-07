use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use clap::Parser;
use tracing::info;

use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::store::LeaseStore;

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
    let store = LeaseStore::open(&cli.db)?;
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
            let transitioned = if let Ok(guard) = tick_store.lock() {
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

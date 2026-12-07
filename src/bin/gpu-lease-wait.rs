use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use clap::Parser;
use reqwest::StatusCode;
use serde::Deserialize;

use gpu_lease::model::ActionPayload;

#[derive(Parser)]
#[command(
    name = "gpu-lease-wait",
    about = "Background watcher for AI Agents: blocks until lease needs attention (or queued lease promotes to ACTIVE), then prints actionable JSON and exits."
)]
struct Cli {
    /// 宿主机本地租约状态文件（本机模式，例如 /run/gpu-leases/<user>.json）
    #[arg(long, required_unless_present = "server", conflicts_with = "server")]
    lease_file: Option<PathBuf>,

    /// 远程控制面地址（远程长轮询模式，例如 http://127.0.0.1:8787）
    #[arg(long, conflicts_with = "lease_file")]
    server: Option<String>,

    /// 远程模式 Bearer Token（或通过环境变量 GPU_LEASE_TOKEN / --token-file 提供）
    #[arg(long)]
    token: Option<String>,

    /// 远程模式 Token 文件路径（支持纯单行 Token 或 KEY=VALUE 格式的 .env 文件；也支持环境变量 GPU_LEASE_TOKEN_FILE）
    #[arg(long)]
    token_file: Option<PathBuf>,

    /// 当 --token-file 为 .env 文件时读取的键名（默认 GPU_LEASE_TOKEN）
    #[arg(long, default_value = "GPU_LEASE_TOKEN")]
    token_key: String,

    /// 要监听的 lease_id
    #[arg(long)]
    lease_id: String,

    /// 本地文件模式的轮询间隔（秒）
    #[arg(long, default_value_t = 2)]
    poll_secs: u64,

    /// 远程长轮询单次请求超时（秒，范围 1..=60）
    #[arg(long, default_value_t = 30)]
    timeout_secs: u64,
}

#[derive(Deserialize)]
struct LeaseStateFile {
    leases: Vec<ActionPayload>,
}

fn load_token_from_file(path: &Path, key: &str) -> Result<String> {
    let raw = fs::read_to_string(path)
        .map_err(|e| anyhow!("failed to read token file '{}': {e}", path.display()))?;
    let mut non_comment_lines = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=') {
            if k.trim() == key {
                let val = v.trim().trim_matches('"').trim_matches('\'').to_string();
                if !val.is_empty() {
                    return Ok(val);
                }
            }
        } else {
            non_comment_lines.push(trimmed.to_string());
        }
    }
    if non_comment_lines.len() == 1 {
        return Ok(non_comment_lines.remove(0));
    }
    bail!(
        "token key '{}' not found in '{}' (pass --token-key <KEY> or provide a single-line token file)",
        key,
        path.display()
    )
}

async fn watch_local_file(lease_file: &Path, lease_id: &str, poll_secs: u64) -> Result<()> {
    let sleep_dur = Duration::from_secs(poll_secs.max(1));
    loop {
        if let Ok(raw) = fs::read_to_string(lease_file) {
            if let Ok(doc) = serde_json::from_str::<LeaseStateFile>(&raw) {
                match doc.leases.into_iter().find(|l| l.lease_id == lease_id) {
                    Some(payload) if payload.event.requires_agent_attention() => {
                        println!("{}", serde_json::to_string_pretty(&payload)?);
                        return Ok(());
                    }
                    None => {
                        println!(
                            "{}",
                            serde_json::json!({
                                "event": "RELEASED",
                                "lease_id": lease_id,
                                "next_actions": ["Lease no longer present in state file; exiting watcher."]
                            })
                        );
                        return Ok(());
                    }
                    Some(_) => {}
                }
            }
        }
        tokio::time::sleep(sleep_dur).await;
    }
}

async fn watch_remote_server(
    server: &str,
    token: &str,
    lease_id: &str,
    timeout_secs: u64,
) -> Result<()> {
    let timeout_secs = timeout_secs.clamp(1, 60);
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(timeout_secs + 15))
        .build()?;

    let base = server.trim_end_matches('/');
    let mut seen_queued = false;
    let mut backoff_secs: u64 = 2;

    loop {
        let url = format!(
            "{base}/api/leases/{lease_id}/wait?timeout={timeout_secs}&was_queued={seen_queued}"
        );
        match http.get(&url).bearer_auth(token).send().await {
            Ok(resp) => match resp.status() {
                StatusCode::OK => {
                    let payload: ActionPayload = resp.json().await?;
                    println!("{}", serde_json::to_string_pretty(&payload)?);
                    return Ok(());
                }
                StatusCode::NO_CONTENT => {
                    if let Some(st) = resp
                        .headers()
                        .get("x-lease-status")
                        .and_then(|v| v.to_str().ok())
                    {
                        if st.eq_ignore_ascii_case("QUEUED") {
                            seen_queued = true;
                        }
                    }
                    backoff_secs = 2;
                }
                StatusCode::NOT_FOUND => {
                    println!(
                        "{}",
                        serde_json::json!({
                            "event": "RELEASED",
                            "lease_id": lease_id,
                            "next_actions": ["Lease not found on server; exiting watcher."]
                        })
                    );
                    return Ok(());
                }
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    bail!("server rejected wait request ({status}): {body}");
                }
                _ => {
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(15);
                }
            },
            Err(_) => {
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(15);
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    if let Some(lease_file) = cli.lease_file.as_deref() {
        return watch_local_file(lease_file, &cli.lease_id, cli.poll_secs).await;
    }

    let server = cli.server.or_else(|| {
        std::env::var("GPU_LEASE_SERVER")
            .ok()
            .filter(|s| !s.trim().is_empty())
    });
    if let Some(server) = server.as_deref() {
        let token = cli
            .token
            .or_else(|| std::env::var("GPU_LEASE_TOKEN").ok())
            .filter(|t| !t.trim().is_empty());
        let token = match token {
            Some(t) => t,
            None => {
                let token_file = cli.token_file.or_else(|| {
                    std::env::var("GPU_LEASE_TOKEN_FILE")
                        .ok()
                        .filter(|s| !s.trim().is_empty())
                        .map(PathBuf::from)
                });
                match token_file.as_deref() {
                    Some(path) => load_token_from_file(path, &cli.token_key)?,
                    None => bail!(
                        "--server mode requires --token, GPU_LEASE_TOKEN env var, or --token-file"
                    ),
                }
            }
        };
        return watch_remote_server(server, &token, &cli.lease_id, cli.timeout_secs).await;
    }

    bail!("specify either --lease-file <PATH> (local node) or --server <URL> (remote long-poll)")
}

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use clap::{error::ErrorKind, parser::ValueSource, CommandFactory, FromArgMatches, Parser};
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
    #[arg(long, required_unless_present = "server")]
    lease_file: Option<PathBuf>,

    /// 远程控制面地址（远程长轮询模式，例如 http://127.0.0.1:8787；也支持环境变量 GPU_LEASE_SERVER）
    #[arg(long, env = "GPU_LEASE_SERVER")]
    server: Option<String>,

    /// 远程模式 Bearer Token（或通过环境变量 GPU_LEASE_TOKEN / --token-file 提供）
    #[arg(long, env = "GPU_LEASE_TOKEN")]
    token: Option<String>,

    /// 远程模式 Token 文件路径（支持纯单行 Token 或 KEY=VALUE 格式的 .env 文件；也支持环境变量 GPU_LEASE_TOKEN_FILE）
    #[arg(long, env = "GPU_LEASE_TOKEN_FILE")]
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

const DEFAULT_INITIAL_SYNC_GRACE: Duration = Duration::from_secs(8);

async fn watch_local_file_with_grace(
    lease_file: &Path,
    lease_id: &str,
    poll_interval: Duration,
    initial_sync_grace: Duration,
) -> Result<String> {
    let started_at = tokio::time::Instant::now();
    let mut seen_lease = false;
    loop {
        if let Ok(raw) = fs::read_to_string(lease_file) {
            if let Ok(doc) = serde_json::from_str::<LeaseStateFile>(&raw) {
                match doc.leases.into_iter().find(|l| l.lease_id == lease_id) {
                    Some(payload) => {
                        seen_lease = true;
                        if payload.event.requires_agent_attention() {
                            return Ok(serde_json::to_string_pretty(&payload)?);
                        }
                    }
                    None => {
                        if seen_lease || started_at.elapsed() >= initial_sync_grace {
                            return Ok(serde_json::json!({
                                "event": "RELEASED",
                                "lease_id": lease_id,
                                "next_actions": ["Lease no longer present in state file; exiting watcher."]
                            })
                            .to_string());
                        }
                    }
                }
            }
        }
        tokio::time::sleep(poll_interval).await;
    }
}

async fn watch_local_file(lease_file: &Path, lease_id: &str, poll_secs: u64) -> Result<()> {
    let out = watch_local_file_with_grace(
        lease_file,
        lease_id,
        Duration::from_secs(poll_secs.max(1)),
        DEFAULT_INITIAL_SYNC_GRACE,
    )
    .await?;
    println!("{out}");
    Ok(())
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

fn parse_cli_from<I, T>(itr: I) -> std::result::Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let mut cmd = Cli::command();
    let matches = cmd.try_get_matches_from_mut(itr)?;
    if matches.value_source("lease_file") == Some(ValueSource::CommandLine)
        && matches.value_source("server") == Some(ValueSource::CommandLine)
    {
        return Err(cmd.error(
            ErrorKind::ArgumentConflict,
            "the argument '--lease-file <LEASE_FILE>' cannot be used with '--server <SERVER>'",
        ));
    }
    Cli::from_arg_matches(&matches)
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = parse_cli_from(std::env::args_os()).unwrap_or_else(|e| e.exit());

    if let Some(lease_file) = cli.lease_file.as_deref() {
        return watch_local_file(lease_file, &cli.lease_id, cli.poll_secs).await;
    }

    let server = cli
        .server
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("GPU_LEASE_SERVER")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    if let Some(server) = server.as_deref() {
        let token = cli
            .token
            .filter(|t| !t.trim().is_empty())
            .or_else(|| std::env::var("GPU_LEASE_TOKEN").ok())
            .filter(|t| !t.trim().is_empty());
        let token = match token {
            Some(t) => t,
            None => {
                let token_file = cli
                    .token_file
                    .filter(|p| !p.as_os_str().is_empty())
                    .or_else(|| {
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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use gpu_lease::model::{Lease, LeaseStatus, Priority, ShareMode};
    use serde_json::{json, Value};

    fn make_active_payload(lease_id: &str) -> ActionPayload {
        let now = Utc::now();
        let lease = Lease {
            lease_id: lease_id.into(),
            platform_user: "alice".into(),
            node: "node-a".into(),
            kind: "gpu".into(),
            resource_ids: vec!["0".into()],
            priority: Priority::Normal,
            share_mode: ShareMode::Exclusive,
            vram_gb: None,
            status: LeaseStatus::Active,
            task_name: "train".into(),
            created_at: now,
            expires_at: now + chrono::Duration::hours(1),
            grace_ends_at: now + chrono::Duration::hours(1),
        };
        ActionPayload::from_lease(&lease, now, true)
    }

    #[test]
    fn test_cli_accepts_env_server_without_lease_file_and_allows_explicit_lease_file() {
        std::env::set_var("GPU_LEASE_SERVER", "http://127.0.0.1:8787");
        std::env::set_var("GPU_LEASE_TOKEN", "sk-test-token");
        let parsed_env = parse_cli_from(["gpu-lease-wait", "--lease-id", "ls_env_1"]);
        let parsed_file = parse_cli_from([
            "gpu-lease-wait",
            "--lease-file",
            "/tmp/alice.json",
            "--lease-id",
            "ls_file_1",
        ]);
        let parsed_conflict = parse_cli_from([
            "gpu-lease-wait",
            "--lease-file",
            "/tmp/alice.json",
            "--server",
            "http://127.0.0.1:8787",
            "--lease-id",
            "ls_conflict_1",
        ]);
        std::env::remove_var("GPU_LEASE_SERVER");
        std::env::remove_var("GPU_LEASE_TOKEN");

        let cli = parsed_env.expect("GPU_LEASE_SERVER env should satisfy required_unless_present");
        assert!(cli.lease_file.is_none());
        assert_eq!(cli.server.as_deref(), Some("http://127.0.0.1:8787"));
        assert_eq!(cli.token.as_deref(), Some("sk-test-token"));
        assert_eq!(cli.lease_id, "ls_env_1");

        let cli_file = parsed_file.expect("explicit --lease-file must not conflict with GPU_LEASE_SERVER env");
        assert_eq!(cli_file.lease_file.as_deref(), Some(Path::new("/tmp/alice.json")));

        assert!(parsed_conflict.is_err(), "explicit --lease-file + --server must still conflict");
    }

    #[tokio::test]
    async fn test_watch_local_file_waits_for_initial_sync_then_emits_release_immediately() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "gpu_lease_wait_test_{}_{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        fs::create_dir_all(&tmp_dir).unwrap();
        let state_path = tmp_dir.join("alice.json");
        // Initially empty (agent hasn't synced the newly granted lease yet)
        fs::write(&state_path, serde_json::to_vec(&json!({"leases": []})).unwrap()).unwrap();

        let watch_path = state_path.clone();
        let task = tokio::spawn(async move {
            watch_local_file_with_grace(
                &watch_path,
                "ls_new",
                Duration::from_millis(20),
                Duration::from_millis(300),
            )
            .await
            .unwrap()
        });

        // After 80ms (< 300ms grace), watcher must STILL be running (no false RELEASED)
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!task.is_finished(), "watcher exited prematurely before initial sync");

        // Agent syncs the ACTIVE lease into the local file
        let active = make_active_payload("ls_new");
        fs::write(
            &state_path,
            serde_json::to_vec(&json!({"leases": [active]})).unwrap(),
        )
        .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!task.is_finished(), "watcher should stay running while lease is ACTIVE");

        // Lease disappears after being seen -> must emit RELEASED immediately (well before 300ms)
        fs::write(&state_path, serde_json::to_vec(&json!({"leases": []})).unwrap()).unwrap();
        let out = tokio::time::timeout(Duration::from_millis(150), task)
            .await
            .expect("watcher should exit immediately once a seen lease disappears")
            .unwrap();
        let val: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(val["event"], "RELEASED");
        assert_eq!(val["lease_id"], "ls_new");

        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn test_watch_local_file_emits_release_after_grace_if_never_seen() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "gpu_lease_wait_grace_{}_{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        fs::create_dir_all(&tmp_dir).unwrap();
        let state_path = tmp_dir.join("alice.json");
        fs::write(&state_path, serde_json::to_vec(&json!({"leases": []})).unwrap()).unwrap();

        let started = tokio::time::Instant::now();
        let out = watch_local_file_with_grace(
            &state_path,
            "ls_never_synced",
            Duration::from_millis(20),
            Duration::from_millis(120),
        )
        .await
        .unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(110),
            "should wait for initial sync grace before reporting RELEASED"
        );
        let val: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(val["event"], "RELEASED");
        assert_eq!(val["lease_id"], "ls_never_synced");

        let _ = fs::remove_dir_all(&tmp_dir);
    }
}

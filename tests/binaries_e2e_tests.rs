#![cfg(target_os = "linux")] // Server port discovery uses /proc.

mod common;

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use axum::extract::RawQuery;
use axum::http::StatusCode;
use axum::{routing::post, Router};
use chrono::Utc;
use common::TestDir;
use gpu_lease::model::{
    ActionPayload, Lease, LeaseStatus, NodeSyncResponse, Priority, RequestOutcome,
};
use gpu_lease::store::LeaseStore;
use serde_json::{json, Value};
use tokio::time::{sleep, timeout};

const TIMEOUT: Duration = Duration::from_secs(10);
const ADMIN_TOKEN: &str = "fixture-admin-token";
const SPOT_TOKEN: &str = "fixture-spot-token";
const NORMAL_TOKEN: &str = "fixture-normal-token";

struct Process(Child);

impl Process {
    fn spawn(command: &mut Command) -> Self {
        Self(
            command
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    fn assert_running(&mut self) {
        assert_eq!(self.0.try_wait().unwrap(), None);
    }

    async fn output(mut self) -> Output {
        timeout(TIMEOUT, async {
            while self.0.try_wait().unwrap().is_none() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("child did not exit");
        let mut stdout = Vec::new();
        self.0
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut stdout)
            .unwrap();
        let mut stderr = Vec::new();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_end(&mut stderr)
            .unwrap();
        Output {
            status: self.0.wait().unwrap(),
            stdout,
            stderr,
        }
    }

    fn stop(&mut self) {
        let _ = self.0.kill();
        self.0.wait().unwrap();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.stop();
    }
}

// The Linux server logs the requested address, including port 0. Look up the
// child's listening socket to learn the kernel-assigned port without a bind race.
fn listening_port(pid: u32) -> Option<u16> {
    let sockets: Vec<_> = fs::read_dir(format!("/proc/{pid}/fd"))
        .ok()?
        .flatten()
        .filter_map(|entry| fs::read_link(entry.path()).ok())
        .filter_map(|target| {
            Some(
                target
                    .to_str()?
                    .strip_prefix("socket:[")?
                    .strip_suffix(']')?
                    .to_owned(),
            )
        })
        .collect();
    fs::read_to_string(format!("/proc/{pid}/net/tcp"))
        .ok()?
        .lines()
        .skip(1)
        .find_map(|row| {
            let fields: Vec<_> = row.split_whitespace().collect();
            if fields[3] != "0A" || !sockets.iter().any(|inode| inode == fields[9]) {
                return None;
            }
            let port = fields[1].strip_prefix("0100007F:")?;
            u16::from_str_radix(port, 16).ok()
        })
}

struct Server {
    process: Process,
    url: String,
    http: reqwest::Client,
    db: PathBuf,
    dir: TestDir,
}

impl Server {
    async fn start() -> Self {
        let dir = TestDir::new();
        let db = dir.join("leases.db");
        let store = LeaseStore::open(&db).unwrap();
        store
            .upsert_resource(&common::resource("node-a", "gpu", "0", "sw0"))
            .unwrap();
        for (user, token) in [("idle", SPOT_TOKEN), ("normal", NORMAL_TOKEN)] {
            store
                .upsert_user(user, token, false, 4, None, Utc::now())
                .unwrap();
        }
        store
            .upsert_user("admin", ADMIN_TOKEN, true, 4, None, Utc::now())
            .unwrap();
        drop(store);

        let mut process = Process::spawn(
            Command::new(env!("CARGO_BIN_EXE_gpu-lease-server"))
                .env("RUST_LOG", "off")
                .args(["--listen", "127.0.0.1:0", "--tick-secs", "3600", "--db"])
                .arg(&db),
        );
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let url = timeout(TIMEOUT, async {
            loop {
                process.assert_running();
                if let Some(port) = listening_port(process.0.id()) {
                    let url = format!("http://127.0.0.1:{port}");
                    if http
                        .get(&url)
                        .send()
                        .await
                        .is_ok_and(|r| r.status().is_success())
                    {
                        break url;
                    }
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("server did not become ready");
        Self {
            process,
            url,
            http,
            db,
            dir,
        }
    }

    async fn request(&self, body: Value) -> RequestOutcome {
        self.http
            .post(format!("{}/api/leases/request", self.url))
            .bearer_auth(NORMAL_TOKEN)
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn overview(&self) -> Value {
        self.http
            .get(format!("{}/api/overview", self.url))
            .bearer_auth(NORMAL_TOKEN)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn sync_node(&self) -> NodeSyncResponse {
        self.http
            .post(format!("{}/api/node/sync", self.url))
            .bearer_auth(ADMIN_TOKEN)
            .json(&json!({"node": "node-a", "resources": []}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    fn lease(&self, id: &str) -> Lease {
        LeaseStore::open(&self.db)
            .unwrap()
            .get_lease(id)
            .unwrap()
            .unwrap()
    }
}

#[tokio::test]
async fn server_serves_dashboard_and_authenticated_overview_and_reaps() {
    let mut server = Server::start().await;
    let root = server.http.get(&server.url).send().await.unwrap();
    assert_eq!(root.status(), StatusCode::OK);
    assert!(root.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("text/html"));
    assert!(root.text().await.unwrap().contains("gpu-lease"));

    let unauth = server
        .http
        .get(format!("{}/api/overview", server.url))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    let overview = server.overview().await;
    assert_eq!(overview["resources"][0]["node"], "node-a");
    assert_eq!(overview["resources"][0]["resource_id"], "0");
    assert_eq!(overview["active_leases"], json!([]));

    server.process.stop();
    assert!(server.http.get(&server.url).send().await.is_err());
}

fn write_snapshot(path: &Path, leases: &[Lease]) {
    let payloads: Vec<_> = leases
        .iter()
        .map(|lease| {
            ActionPayload::from_lease(lease, Utc::now(), lease.status == LeaseStatus::ExpiringSoon)
        })
        .collect();
    let temp = path.with_extension("tmp");
    fs::write(
        &temp,
        serde_json::to_vec(&json!({"leases": payloads})).unwrap(),
    )
    .unwrap();
    fs::rename(temp, path).unwrap();
}

fn watcher(path: &Path, id: &str) -> Process {
    Process::spawn(
        Command::new(env!("CARGO_BIN_EXE_gpu-lease-wait"))
            .arg("--lease-file")
            .arg(path)
            .args(["--lease-id", id, "--poll-secs", "1"]),
    )
}

#[tokio::test]
async fn wait_reports_expiring_soon_after_active_snapshot() {
    let server = Server::start().await;
    let lease = server.request(json!({"hours": 1.0})).await.lease.unwrap();
    assert_eq!(lease.status, LeaseStatus::Active);
    let path = server.dir.join("state.json");
    write_snapshot(&path, std::slice::from_ref(&lease));
    let mut process = watcher(&path, &lease.lease_id);

    sleep(Duration::from_millis(150)).await;
    process.assert_running();
    server
        .http
        .post(format!("{}/api/leases/{}/renew", server.url, lease.lease_id))
        .bearer_auth(NORMAL_TOKEN)
        .json(&json!({"add_hours": -0.9}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let sync = server.sync_node().await;
    assert_eq!(sync.active_leases.len(), 1);
    assert_eq!(sync.active_leases[0].lease_id, lease.lease_id);
    assert_eq!(sync.active_leases[0].status, LeaseStatus::ExpiringSoon);
    write_snapshot(&path, &sync.active_leases);

    let output = process.output().await;
    assert!(output.status.success());
    let payload: ActionPayload = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload.lease_id, lease.lease_id);
    assert_eq!(payload.event, LeaseStatus::ExpiringSoon);
    assert!(payload.can_renew);
    assert!(!payload.next_actions.is_empty());
}

#[tokio::test]
async fn wait_retries_missing_and_malformed_state_then_reports_release() {
    let server = Server::start().await;
    let lease = server.request(json!({})).await.lease.unwrap();
    let path = server.dir.join("state.json");
    let mut process = watcher(&path, &lease.lease_id);
    sleep(Duration::from_millis(150)).await;
    process.assert_running();
    fs::write(&path, "{").unwrap();
    sleep(Duration::from_millis(1100)).await;
    process.assert_running();

    let released: Value = server
        .http
        .post(format!(
            "{}/api/leases/{}/release",
            server.url, lease.lease_id
        ))
        .bearer_auth(NORMAL_TOKEN)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(released["released"], true);
    assert_eq!(server.lease(&lease.lease_id).status, LeaseStatus::Released);
    let sync = server.sync_node().await;
    assert!(sync.active_leases.is_empty());
    write_snapshot(&path, &sync.active_leases);
    let output = process.output().await;
    assert!(output.status.success());
    let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(payload["event"], "RELEASED");
    assert_eq!(payload["lease_id"], lease.lease_id);
}

#[tokio::test]
async fn wait_rejects_missing_required_arguments() {
    let output = Process::spawn(&mut Command::new(env!("CARGO_BIN_EXE_gpu-lease-wait")))
        .output()
        .await;
    let message = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(message.contains("--lease-file"));
    assert!(message.contains("--lease-id"));
}

#[tokio::test]
async fn runner_wakes_then_drains_sleeps_and_releases_preempted_spot_lease() {
    let server = Server::start().await;
    let path = server.dir.join("state.json");
    let up = server.dir.join("up");
    let down = server.dir.join("down");
    let (events, mut received) = tokio::sync::mpsc::unbounded_channel();
    let wake = events.clone();
    let up_marker = up.clone();
    let (allow_sleep_response, sleep_response) = tokio::sync::oneshot::channel();
    let sleep_response = std::sync::Arc::new(tokio::sync::Mutex::new(Some(sleep_response)));
    let down_marker = down.clone();
    let app = Router::new()
        .route(
            "/wake_up",
            post(move || async move {
                wake.send(("wake", None, fs::read_to_string(up_marker).ok()))
                    .unwrap();
            }),
        )
        .route(
            "/sleep",
            post(move |RawQuery(query): RawQuery| async move {
                let marker = fs::read_to_string(down_marker).ok();
                events.send(("sleep", query, marker)).unwrap();
                sleep_response.lock().await.take().unwrap().await.unwrap();
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let engine_url = format!("http://{}", listener.local_addr().unwrap());
    let engine = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut runner = Process::spawn(
        Command::new(env!("CARGO_BIN_EXE_idle-llm-runner"))
            .env("RUST_LOG", "off")
            .env("TEST_UP_MARKER", &up)
            .env("TEST_DOWN_MARKER", &down)
            .args([
                "--lease-server",
                &server.url,
                "--lease-token",
                SPOT_TOKEN,
                "--node",
                "node-a",
                "--engine-url",
                &engine_url,
                "--watch-secs",
                "1",
                "--retry-secs",
                "60",
                "--lease-file",
            ])
            .arg(&path)
            .arg("--gateway-on-up-cmd")
            .arg(r#"printf '%s:%s' "$GPU_LEASE_NODE" "$GPU_LEASE_IDS" > "$TEST_UP_MARKER""#)
            .arg("--gateway-on-down-cmd")
            .arg(r#"printf '%s:%s' "$GPU_LEASE_NODE" "$GPU_LEASE_IDS" > "$TEST_DOWN_MARKER""#),
    );

    assert_eq!(
        timeout(TIMEOUT, received.recv()).await.unwrap(),
        Some(("wake", None, None))
    );
    timeout(TIMEOUT, async {
        while fs::read_to_string(&up).as_deref().ok() != Some("node-a:0") {
            runner.assert_running();
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("on-up hook did not write the expected marker");
    assert!(!down.exists());
    let overview = server.overview().await;
    let active = overview["active_leases"].as_array().unwrap();
    assert_eq!(active.len(), 1);
    let spot: Lease = serde_json::from_value(active[0].clone()).unwrap();
    assert_eq!(spot.priority, Priority::Spot);
    assert_eq!(spot.platform_user, "idle");
    assert_eq!(spot.resource_ids, ["0"]);
    write_snapshot(&path, std::slice::from_ref(&spot));

    let outcome = server
        .request(json!({"priority": "normal", "preferred_node": "node-a"}))
        .await;
    assert!(outcome.granted, "{}", outcome.message);
    assert_eq!(outcome.preempted_lease_ids, [spot.lease_id.clone()]);
    let normal = outcome.lease.unwrap();
    assert_eq!(normal.priority, Priority::Normal);
    assert_eq!(normal.resource_ids, spot.resource_ids);
    let preempted = server.lease(&spot.lease_id);
    assert_eq!(preempted.status, LeaseStatus::Preempted);
    write_snapshot(&path, &[preempted]);

    assert_eq!(
        timeout(TIMEOUT, received.recv()).await.unwrap(),
        Some(("sleep", Some("level=1".into()), Some("node-a:0".into())))
    );
    assert_eq!(server.lease(&spot.lease_id).status, LeaseStatus::Preempted);
    allow_sleep_response.send(()).unwrap();
    timeout(TIMEOUT, async {
        while server.lease(&spot.lease_id).status != LeaseStatus::Released {
            runner.assert_running();
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("runner did not release Spot lease");
    assert_eq!(server.lease(&normal.lease_id).status, LeaseStatus::Active);
    runner.stop();
    engine.abort();
    assert!(engine.await.unwrap_err().is_cancelled());
}

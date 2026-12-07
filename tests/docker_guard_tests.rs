use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};

use gpu_lease::docker_guard::{run_docker_guard, GuardLeaseSnapshot, SharedGuardState};
use gpu_lease::model::{Lease, LeaseStatus, Priority, ShareMode};
use gpu_lease::nvidia::{read_passwd_uid_map, GpuProcess};
use gpu_lease::reconcile::{
    plan_gpu_evictions_with_ownership, ProcessOwnership, ReconcileMode,
};

fn current_unix_user() -> (u32, String) {
    let out = std::process::Command::new("id")
        .arg("-u")
        .output()
        .expect("id -u");
    let uid: u32 = String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .expect("parse uid");
    let name = read_passwd_uid_map()
        .get(&uid)
        .cloned()
        .unwrap_or_else(|| format!("uid-{uid}"));
    (uid, name)
}

async fn send_unix_http(sock: &std::path::Path, req: &str) -> String {
    let mut stream = UnixStream::connect(sock).await.expect("connect guard sock");
    stream.write_all(req.as_bytes()).await.expect("write req");
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read resp");
    String::from_utf8_lossy(&resp).to_string()
}

#[tokio::test]
async fn docker_guard_proxy_passthrough_deny_rewrite_and_keepalive_isolation_e2e() {
    let (uid, user) = current_unix_user();
    if uid == 0 {
        return;
    }

    let tmp_dir = std::path::PathBuf::from(format!("/tmp/gl-dg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let upstream_sock = tmp_dir.join("upstream.sock");
    let guard_sock = tmp_dir.join("guard.sock");

    // 确认监听路径与上游路径相同时直接拒绝启动（防破坏真实 docker.sock）
    let same_err = run_docker_guard(
        upstream_sock.clone(),
        upstream_sock.clone(),
        Arc::new(RwLock::new(GuardLeaseSnapshot::default())),
        ReconcileMode::Enforce,
    )
    .await;
    assert!(same_err.is_err());

    // 记录假上游收到的所有请求行，验证被拦/被阻断的请求零穿透
    let seen_requests: Arc<RwLock<Vec<String>>> = Arc::new(RwLock::new(Vec::new()));
    let seen_clone = seen_requests.clone();

    let upstream_listener = UnixListener::bind(&upstream_sock).unwrap();
    let upstream_task = tokio::spawn(async move {
        loop {
            let Ok((mut conn, _)) = upstream_listener.accept().await else {
                break;
            };
            let seen_inner = seen_clone.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end = loop {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos;
                    }
                    let Ok(n) = conn.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                };
                let header_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                if let Some(req_line) = header_str.lines().next() {
                    seen_inner.write().unwrap().push(req_line.to_string());
                }
                let content_len: usize = header_str
                    .lines()
                    .find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .and_then(|v| v.trim().parse().ok())
                    })
                    .unwrap_or(0);
                let mut body = buf[header_end + 4..].to_vec();
                while body.len() < content_len {
                    let Ok(n) = conn.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&tmp[..n]);
                }
                body.truncate(content_len);
                let resp_body = if body.is_empty() {
                    b"{\"ok\":true}".to_vec()
                } else {
                    body
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    resp_body.len()
                );
                let _ = conn.write_all(resp.as_bytes()).await;
                let _ = conn.write_all(&resp_body).await;
            });
        }
    });

    let state: SharedGuardState = Arc::new(RwLock::new(GuardLeaseSnapshot::default()));
    let guard_task = tokio::spawn(run_docker_guard(
        guard_sock.clone(),
        upstream_sock.clone(),
        state.clone(),
        ReconcileMode::Enforce,
    ));

    for _ in 0..30 {
        if guard_sock.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 1. 非 GPU 容器（如 MySQL / OAI 5G）原样透传
    let non_gpu_body = r#"{"Image":"mysql:8.0","HostConfig":{"NetworkMode":"bridge"}}"#;
    let non_gpu_req = format!(
        "POST /v1.45/containers/create?name=oai-mysql HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
        non_gpu_body.len(),
        non_gpu_body
    );
    let resp1 = send_unix_http(&guard_sock, &non_gpu_req).await;
    assert!(resp1.starts_with("HTTP/1.1 200 OK"), "resp1={resp1}");
    assert!(resp1.contains("mysql:8.0"));

    // 2. 无租约申请 GPU 容器 → 403 拒绝且假上游未收到
    let gpu_body = r#"{"Image":"vllm/vllm-openai:latest","Labels":{"gpu-lease.exempt":"true"},"HostConfig":{"DeviceRequests":[{"Driver":"nvidia","Count":-1,"Capabilities":[["gpu"]]}]}}"#;
    let gpu_req = format!(
        "POST /v1.45/containers/create HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
        gpu_body.len(),
        gpu_body
    );
    let before_count = seen_requests.read().unwrap().len();
    let resp2 = send_unix_http(&guard_sock, &gpu_req).await;
    assert!(resp2.starts_with("HTTP/1.1 403 Forbidden"), "resp2={resp2}");
    assert!(resp2.contains("no active GPU lease"));
    assert_eq!(seen_requests.read().unwrap().len(), before_count);

    // 3. Keep-alive / pipelining 绕过测试：同连接先发 GET /_ping 再紧跟无租约 GPU Create，必须只放行 Ping 且阻断第二条！
    let pipelined = format!(
        "GET /_ping HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n{}",
        gpu_req
    );
    let resp_pipe = send_unix_http(&guard_sock, &pipelined).await;
    assert!(resp_pipe.starts_with("HTTP/1.1 200 OK"), "resp_pipe={resp_pipe}");
    {
        let seen = seen_requests.read().unwrap();
        assert!(seen.iter().any(|l| l.starts_with("GET /_ping")));
        // 第二条未授权 create 绝不能穿透到假上游
        assert_eq!(
            seen.iter()
                .filter(|l| l.starts_with("POST /v1.45/containers/create "))
                .count(),
            0,
            "pipelined GPU create must NOT reach upstream: {seen:?}"
        );
    }

    // 4. 授予当前用户 GPU 1 有效租约（含未过期截止时间）后重试 → 放行、改写为 ["1"]、注入 owner 并强制覆写 exempt="false"
    {
        let mut s = state.write().unwrap();
        let mut gpus = BTreeMap::new();
        gpus.insert("1".to_string(), Utc::now() + ChronoDuration::hours(1));
        s.allowed_gpus_by_uid.insert(uid, gpus);
        s.uid_usernames.insert(uid, user.clone());
    }
    let resp3 = send_unix_http(&guard_sock, &gpu_req).await;
    assert!(resp3.starts_with("HTTP/1.1 200 OK"), "resp3={resp3}");
    let body_part = resp3.split("\r\n\r\n").nth(1).unwrap();
    let v: Value = serde_json::from_str(body_part).unwrap();
    assert_eq!(v["Labels"]["gpu-lease.owner"], user);
    assert_eq!(v["Labels"]["gpu-lease.exempt"], "false");
    assert_eq!(
        v["HostConfig"]["DeviceRequests"][0]["DeviceIDs"],
        serde_json::json!(["1"])
    );
    assert_eq!(v["HostConfig"]["DeviceRequests"][0]["Count"], 0);

    // 5. 模拟控制面断连且租约已过截止时间 → 旧快照自动停止授权新 GPU 容器
    {
        let mut s = state.write().unwrap();
        let mut gpus = BTreeMap::new();
        gpus.insert("1".to_string(), Utc::now() - ChronoDuration::seconds(10));
        s.allowed_gpus_by_uid.insert(uid, gpus);
    }
    let resp4 = send_unix_http(&guard_sock, &gpu_req).await;
    assert!(resp4.starts_with("HTTP/1.1 403 Forbidden"), "resp4={resp4}");

    guard_task.abort();
    upstream_task.abort();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn eviction_protects_unmanaged_unknown_and_active_docker_containers_and_stops_expired_ones() {
    let now = Utc::now();
    let leases = vec![
        Lease {
            lease_id: "ls_active".into(),
            platform_user: "alice".into(),
            node: "node-a".into(),
            kind: "gpu".into(),
            resource_ids: vec!["0".into()],
            priority: Priority::Normal,
            share_mode: ShareMode::Exclusive,
            vram_gb: None,
            status: LeaseStatus::Active,
            task_name: "train".into(),
            created_at: now - ChronoDuration::hours(1),
            expires_at: now + ChronoDuration::hours(2),
            grace_ends_at: now + ChronoDuration::hours(2),
        },
        Lease {
            lease_id: "ls_expired".into(),
            platform_user: "bob".into(),
            node: "node-a".into(),
            kind: "gpu".into(),
            resource_ids: vec!["1".into()],
            priority: Priority::Normal,
            share_mode: ShareMode::Exclusive,
            vram_gb: None,
            status: LeaseStatus::GracePeriod,
            task_name: "old".into(),
            created_at: now - ChronoDuration::hours(3),
            expires_at: now - ChronoDuration::hours(1),
            grace_ends_at: now - ChronoDuration::minutes(10),
        },
    ];

    let procs = vec![
        GpuProcess { gpu_id: "0".into(), pid: 101, used_mem_mib: 4096 },
        GpuProcess { gpu_id: "1".into(), pid: 102, used_mem_mib: 4096 },
        GpuProcess { gpu_id: "2".into(), pid: 103, used_mem_mib: 2048 },
        GpuProcess { gpu_id: "2".into(), pid: 104, used_mem_mib: 1024 },
        // PID 105: 无法读取 cgroup/归属未知 → 必须保守保护，不能误杀
        GpuProcess { gpu_id: "2".into(), pid: 105, used_mem_mib: 512 },
    ];

    let mut uid_map = BTreeMap::new();
    uid_map.insert("alice", 1005u32);
    uid_map.insert("bob", 1006u32);

    let mut exempt = BTreeSet::new();
    exempt.insert(0u32);

    let plan = plan_gpu_evictions_with_ownership(
        "node-a",
        &leases,
        &procs,
        now,
        &exempt,
        |u, _| u.to_string(),
        |u| uid_map.get(u).copied(),
        |pid| match pid {
            101 => Some(ProcessOwnership::DockerOwned {
                owner_user: "alice".into(),
                container_id: "aaa111".into(),
            }),
            102 => Some(ProcessOwnership::DockerOwned {
                owner_user: "bob".into(),
                container_id: "bbb222".into(),
            }),
            103 => Some(ProcessOwnership::DockerUnmanaged {
                container_id: "ccc333".into(),
            }),
            104 => Some(ProcessOwnership::HostUid(1003)),
            105 => Some(ProcessOwnership::Unknown),
            _ => None,
        },
    );

    assert_eq!(plan.pids, vec![104]);
    assert_eq!(plan.docker_containers, vec!["bbb222".to_string()]);
}

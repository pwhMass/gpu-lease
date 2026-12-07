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
async fn docker_guard_proxy_passthrough_deny_and_rewrite_e2e() {
    let (uid, user) = current_unix_user();
    if uid == 0 {
        // root 默认豁免门禁，仅在非 root 环境跑端到端拦截测试
        return;
    }

    let tmp_dir = std::path::PathBuf::from(format!("/tmp/gl-dg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let upstream_sock = tmp_dir.join("upstream.sock");
    let guard_sock = tmp_dir.join("guard.sock");

    // 模拟上游 Docker Engine：回显收到的请求体（JSON）或固定 200 响应
    let upstream_listener = UnixListener::bind(&upstream_sock).unwrap();
    let upstream_task = tokio::spawn(async move {
        loop {
            let Ok((mut conn, _)) = upstream_listener.accept().await else {
                break;
            };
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

    // 等待 socket 就绪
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

    // 2. 无租约申请 GPU 容器 → 403 拒绝
    let gpu_body = r#"{"Image":"vllm/vllm-openai:latest","Labels":{"gpu-lease.exempt":"true"},"HostConfig":{"DeviceRequests":[{"Driver":"nvidia","Count":-1,"Capabilities":[["gpu"]]}]}}"#;
    let gpu_req = format!(
        "POST /v1.45/containers/create HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
        gpu_body.len(),
        gpu_body
    );
    let resp2 = send_unix_http(&guard_sock, &gpu_req).await;
    assert!(resp2.starts_with("HTTP/1.1 403 Forbidden"), "resp2={resp2}");
    assert!(resp2.contains("no active GPU lease"));

    // 3. 授予当前用户 GPU 1 租约后重试 → 放行、改写为 ["1"]、注入 owner label 并剥离伪造 exempt
    {
        let mut s = state.write().unwrap();
        let mut gpus = BTreeSet::new();
        gpus.insert("1".to_string());
        s.allowed_gpus_by_user.insert(user.clone(), gpus);
    }
    let resp3 = send_unix_http(&guard_sock, &gpu_req).await;
    assert!(resp3.starts_with("HTTP/1.1 200 OK"), "resp3={resp3}");
    let body_part = resp3.split("\r\n\r\n").nth(1).unwrap();
    let v: Value = serde_json::from_str(body_part).unwrap();
    assert_eq!(v["Labels"]["gpu-lease.owner"], user);
    assert!(v["Labels"].get("gpu-lease.exempt").is_none());
    assert_eq!(
        v["HostConfig"]["DeviceRequests"][0]["DeviceIDs"],
        serde_json::json!(["1"])
    );
    assert_eq!(v["HostConfig"]["DeviceRequests"][0]["Count"], 0);

    // 4. GET /v1.45/containers/json 透传
    let resp4 = send_unix_http(
        &guard_sock,
        "GET /v1.45/containers/json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(resp4.starts_with("HTTP/1.1 200 OK"), "resp4={resp4}");

    guard_task.abort();
    upstream_task.abort();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn eviction_protects_unmanaged_and_active_docker_containers_and_stops_expired_ones() {
    let now = Utc::now();
    let leases = vec![
        // alice 持有 GPU 0 的有效租约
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
        // bob 的 GPU 1 租约已过宽限期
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
        // PID 101: alice 的托管 Docker 容器（容器内跑非 root UID 1000，但 label 是 alice）→ 必须保护，不能误杀！
        GpuProcess {
            gpu_id: "0".into(),
            pid: 101,
            used_mem_mib: 4096,
        },
        // PID 102: bob 的已过期托管 Docker 容器 → 应进入 docker_containers（优雅 docker stop），不进裸机 pids
        GpuProcess {
            gpu_id: "1".into(),
            pid: 102,
            used_mem_mib: 4096,
        },
        // PID 103: 未经门禁的存量/管理员 Docker 容器（就算跑在无租约的 GPU 2 上且内部是 UID 1000）→ 必须豁免防误杀！
        GpuProcess {
            gpu_id: "2".into(),
            pid: 103,
            used_mem_mib: 2048,
        },
        // PID 104: 裸机未授权进程（charlie, UID 1003）跑在 GPU 2 → 应进入 pids 清场
        GpuProcess {
            gpu_id: "2".into(),
            pid: 104,
            used_mem_mib: 1024,
        },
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
            _ => None,
        },
    );

    assert_eq!(plan.pids, vec![104]);
    assert_eq!(plan.docker_containers, vec!["bbb222".to_string()]);
}

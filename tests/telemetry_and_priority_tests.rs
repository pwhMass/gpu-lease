mod common;

use std::collections::BTreeMap;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::model::{
    NodeSyncRequest, Priority, Resource, ResourceAvailability, ResourceProcessView,
    ResourceTelemetry,
};
use gpu_lease::nvidia::{
    parse_compute_app_views, parse_gpu_telemetry_list, parse_passwd_uid_map,
};
use gpu_lease::store::LeaseStore;
use serde_json::Value;
use tower::ServiceExt;

use common::{now, pin, request};

#[test]
fn parses_gpu_telemetry_compute_apps_and_passwd_usernames() {
    let gpu_csv = "\
0, GPU-aaa, NVIDIA RTX PRO 6000 Blackwell Workstation Edition, 97887, 47, 0
1, GPU-bbb, NVIDIA GeForce RTX 5060 Ti, 16311, 14018, 88
";
    let (infos, tel) = parse_gpu_telemetry_list(gpu_csv);
    assert_eq!(infos.len(), 2);
    assert_eq!(tel["0"].mem_used_mib, 47);
    assert_eq!(tel["0"].mem_total_mib, 97887);
    assert_eq!(tel["0"].gpu_util_pct, 0);
    assert_eq!(tel["1"].mem_used_mib, 14018);
    assert_eq!(tel["1"].gpu_util_pct, 88);

    let uid_map = parse_passwd_uid_map("root:x:0:0:root:/root:/bin/bash\nnasa:x:1002:1002::/home/nasa:/bin/bash\n");
    assert_eq!(uid_map.get(&0).map(String::as_str), Some("root"));
    assert_eq!(uid_map.get(&1002).map(String::as_str), Some("nasa"));

    let uuid_to_idx: BTreeMap<String, String> = infos.into_iter().map(|g| (g.uuid, g.index)).collect();
    let app_csv = "\
GPU-bbb, 2700333, 13976, /home/nasa/.local/share/strata/engine/strata-q4-lite
GPU-bbb, 14733, 7660, VLLM::EngineCore
";
    let apps = parse_compute_app_views(app_csv, &uuid_to_idx, |pid| match pid {
        2700333 => uid_map.get(&1002).cloned(),
        14733 => uid_map.get(&0).cloned(),
        _ => None,
    });
    assert!(!apps.contains_key("0"));
    assert_eq!(apps["1"].len(), 2);
    assert_eq!(apps["1"][0].user.as_deref(), Some("nasa"));
    assert_eq!(apps["1"][0].process_name, "strata-q4-lite");
    assert_eq!(apps["1"][1].user.as_deref(), Some("root"));
    assert_eq!(apps["1"][1].process_name, "VLLM::EngineCore");
}

#[test]
fn unregistered_busy_blocks_spot_and_floating_normal_but_allows_pinned_normal_with_warning() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    store.upsert_resource(&common::resource("busy-node", "gpu", "0", "sw0")).unwrap();
    store.upsert_resource(&common::resource("free-node", "gpu", "0", "sw0")).unwrap();
    store.record_node_heartbeat("busy-node", now()).unwrap();
    store.record_node_heartbeat("free-node", now()).unwrap();

    // busy-node has an unregistered compute process; free-node has only desktop VRAM (0 compute apps)
    store
        .update_resource_telemetry(
            "busy-node",
            "gpu",
            "0",
            Some(&ResourceTelemetry {
                mem_used_mib: 13976,
                mem_total_mib: 16311,
                gpu_util_pct: 40,
                processes: vec![ResourceProcessView {
                    pid: 1234,
                    user: Some("nasa".into()),
                    used_mem_mib: 13976,
                    process_name: "strata-q4-lite".into(),
                }],
                ..Default::default()
            }),
        )
        .unwrap();
    store
        .update_resource_telemetry(
            "free-node",
            "gpu",
            "0",
            Some(&ResourceTelemetry {
                mem_used_mib: 592,
                mem_total_mib: 16311,
                gpu_util_pct: 0,
                processes: vec![],
                ..Default::default()
            }),
        )
        .unwrap();

    // Overview marks busy-node as UNREGISTERED_BUSY and free-node as FREE
    let ov = store.build_node_overviews(Some("gpu"), now()).unwrap();
    let busy_card = &ov.iter().find(|n| n.node == "busy-node").unwrap().resources[0];
    let free_card = &ov.iter().find(|n| n.node == "free-node").unwrap().resources[0];
    assert_eq!(busy_card.availability, ResourceAvailability::UnregisteredBusy);
    assert_eq!(free_card.availability, ResourceAvailability::Free);

    // Spot pinned to busy-node is strictly blocked
    let mut spot_pin = pin("idle-llm", "busy-node", &["0"]);
    spot_pin.priority = Priority::Spot;
    let spot_res = store.request_lease(&spot_pin, now()).unwrap();
    assert!(!spot_res.granted);
    assert!(spot_res.message.contains("unregistered"));

    // Floating Normal skips busy-node and lands on free-node
    let float_normal = store.request_lease(&request("alice"), now()).unwrap();
    assert!(float_normal.granted);
    assert_eq!(float_normal.lease.unwrap().node, "free-node");

    // Once free-node is leased, floating Normal also refuses to collide with busy-node
    let second_float = store.request_lease(&request("bob"), now()).unwrap();
    assert!(!second_float.granted);

    // Explicit pin by Normal is allowed (coordination/claim) with a clear warning in next_actions
    let pinned_normal = store
        .request_lease(&pin("nasa", "busy-node", &["0"]), now())
        .unwrap();
    assert!(pinned_normal.granted);
    assert!(pinned_normal
        .next_actions
        .iter()
        .any(|a| a.contains("unregistered GPU process")));
}

#[tokio::test]
async fn node_sync_persists_telemetry_and_exposes_it_in_overview() {
    let store = LeaseStore::open_in_memory().unwrap();
    store
        .upsert_user("node-admin", "tok-admin", true, 4, None, now())
        .unwrap();
    let app = build_router(AppState::new(store));

    let mut telemetry = BTreeMap::new();
    telemetry.insert(
        "gpu:0".into(),
        ResourceTelemetry {
            mem_used_mib: 7660,
            mem_total_mib: 16311,
            gpu_util_pct: 15,
            processes: vec![ResourceProcessView {
                pid: 14733,
                user: Some("root".into()),
                used_mem_mib: 7660,
                process_name: "VLLM::EngineCore".into(),
            }],
            ..Default::default()
        },
    );
    let sync = NodeSyncRequest {
        node: "gpu-node-1".into(),
        resources: vec![Resource {
            node: "gpu-node-1".into(),
            kind: "gpu".into(),
            resource_id: "0".into(),
            labels: [("model".into(), "RTX 5060 Ti".into()), ("vram_gb".into(), "16".into())].into(),
            topo_group: "sw0".into(),
        }],
        telemetry,
    };

    let sync_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/node/sync")
                .header("Authorization", "Bearer tok-admin")
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_string(&sync).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sync_resp.status(), StatusCode::OK);

    let ov_resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/overview")
                .header("Authorization", "Bearer tok-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ov_resp.status(), StatusCode::OK);
    let ov: Value = serde_json::from_slice(
        &axum::body::to_bytes(ov_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let card = &ov["nodes"][0]["resources"][0];
    assert_eq!(card["availability"], "UNREGISTERED_BUSY");
    assert_eq!(card["telemetry"]["mem_used_mib"], 7660);
    assert_eq!(card["telemetry"]["processes"][0]["user"], "root");
    assert_eq!(card["telemetry"]["processes"][0]["process_name"], "VLLM::EngineCore");
}

#[tokio::test]
async fn high_priority_is_hidden_admin_only_tier_over_rest_and_mcp() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    // 配额设为 0 时退化为仅管理员可用 HIGH（方案 A 兼容模式）
    store.set_high_self_service_policy(0, 6.0);
    store
        .upsert_user("alice", "tok-alice", false, 4, None, now())
        .unwrap();
    store
        .upsert_user("admin", "tok-admin", true, 4, None, now())
        .unwrap();
    store.upsert_resource(&common::resource("alpha", "gpu", "0", "sw0")).unwrap();
    store.record_node_heartbeat("alpha", chrono::Utc::now()).unwrap();
    let app = build_router(AppState::new(store));

    // Regular user rejected on REST -> 403
    let rest_denied = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"priority":"high","task_name":"try-high"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rest_denied.status(), StatusCode::FORBIDDEN);

    // Regular user rejected on MCP -> -32000
    let mcp_denied = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"resource_request","arguments":{"priority":"high"}}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let mcp_denied_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_denied.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(mcp_denied_json["error"]["code"], -32000);

    // Admin user can dispatch Priority::High via REST
    let rest_ok = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-admin")
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"priority":"high","task_name":"admin-dispatch"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rest_ok.status(), StatusCode::OK);
    let ok_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(rest_ok.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(ok_json["granted"], true);
    assert_eq!(ok_json["lease"]["priority"], "HIGH");
}

#[tokio::test]
async fn self_service_high_priority_idempotent_retry_succeeds_over_rest_and_mcp() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    store.set_high_self_service_policy(1, 6.0);
    store
        .upsert_user("alice", "tok-alice", false, 4, None, now())
        .unwrap();
    store
        .upsert_resource(&common::resource("alpha", "gpu", "0", "sw0"))
        .unwrap();
    store
        .record_node_heartbeat("alpha", chrono::Utc::now())
        .unwrap();
    let app = build_router(AppState::new(store));

    // 1. Initial self-service HIGH request via REST consumes weekly quota (1/1) and active HIGH slot
    let rest_first = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"priority":"high","hours":2,"reason":"urgent deadline","task_name":"high-idem","idempotency_key":"idem-high-1"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rest_first.status(), StatusCode::OK);
    let first_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(rest_first.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(first_json["granted"], true);
    let lease_id = first_json["lease"]["lease_id"].as_str().unwrap().to_string();

    // 2. Retrying the exact same idempotency_key over REST must replay the existing lease (not 403)
    let rest_retry = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"priority":"high","hours":2,"reason":"urgent deadline","task_name":"high-idem","idempotency_key":"idem-high-1"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rest_retry.status(), StatusCode::OK);
    let retry_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(rest_retry.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(retry_json["lease"]["lease_id"], lease_id);

    // 3. Retrying the same idempotency_key over MCP must also replay the existing lease
    let mcp_retry = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"resource_request","arguments":{"priority":"high","hours":2,"reason":"urgent deadline","task_name":"high-idem","idempotency_key":"idem-high-1"}}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mcp_retry.status(), StatusCode::OK);
    let mcp_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_retry.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(mcp_json.get("error").is_none(), "unexpected MCP error: {mcp_json}");
    let text = mcp_json["result"]["content"][0]["text"].as_str().unwrap();
    let payload: Value = serde_json::from_str(text).unwrap();
    assert_eq!(payload["lease"]["lease_id"], lease_id);

    // 4. A DIFFERENT idempotency_key from the same user must still be blocked by active/quota check
    let rest_new = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"priority":"high","hours":2,"reason":"second attempt","task_name":"high-idem-2","idempotency_key":"idem-high-2"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rest_new.status(), StatusCode::FORBIDDEN);
}

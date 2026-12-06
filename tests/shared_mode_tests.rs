mod common;

use std::collections::BTreeMap;
use std::process::Command;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Duration;
use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::model::{
    LeaseStatus, Priority, RequestParams, Resource, ResourceAvailability, ShareMode,
};
use gpu_lease::nvidia::{parse_proc_status_uid, GpuProcess};
use gpu_lease::reconcile::plan_gpu_evictions_with_owners;
use gpu_lease::store::{LeaseStore, DEFAULT_MAX_SHARED_PER_RESOURCE};
use rusqlite::Connection;
use serde_json::{json, Value};
use tower::ServiceExt;

use common::{now, pin, request, TestDir};

fn gpu_with_vram(node: &str, id: &str, group: &str, vram_gb: u32) -> Resource {
    let mut labels = BTreeMap::new();
    labels.insert("model".into(), "RTX-PRO-6000".into());
    labels.insert("vram_gb".into(), vram_gb.to_string());
    Resource {
        node: node.into(),
        kind: "gpu".into(),
        resource_id: id.into(),
        labels,
        topo_group: group.into(),
    }
}

fn shared_req(user: &str, vram_gb: Option<u32>) -> RequestParams {
    RequestParams {
        share_mode: ShareMode::Shared,
        vram_gb,
        ..request(user)
    }
}

fn shared_pin(user: &str, node: &str, ids: &[&str], vram_gb: Option<u32>) -> RequestParams {
    RequestParams {
        share_mode: ShareMode::Shared,
        vram_gb,
        ..pin(user, node, ids)
    }
}

#[test]
fn exclusive_and_shared_are_mutually_exclusive_and_vram_rejected_on_exclusive() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    store.upsert_resource(&gpu_with_vram("pro6000", "0", "sw0", 96)).unwrap();
    store.record_node_heartbeat("pro6000", now()).unwrap();

    // vram_gb on Exclusive must be rejected
    let mut bad = request("alice");
    bad.vram_gb = Some(16);
    assert!(store.request_lease(&bad, now()).is_err());

    // Exclusive blocks Shared
    let ex = store
        .request_lease(&pin("alice", "pro6000", &["0"]), now())
        .unwrap();
    assert!(ex.granted);
    let ex_id = ex.lease.unwrap().lease_id;

    let sh_blocked = store
        .request_lease(&shared_pin("bob", "pro6000", &["0"], Some(16)), now())
        .unwrap();
    assert!(!sh_blocked.granted);
    assert!(sh_blocked.message.contains("exclusively"));

    // Release Exclusive -> Shared succeeds -> Exclusive is now blocked
    assert!(store.release_lease(&ex_id).unwrap());
    let sh = store
        .request_lease(&shared_pin("bob", "pro6000", &["0"], Some(16)), now())
        .unwrap();
    assert!(sh.granted);
    let sh_lease = sh.lease.unwrap();
    assert_eq!(sh_lease.share_mode, ShareMode::Shared);
    assert_eq!(sh_lease.vram_gb, Some(16));

    let ex_blocked = store
        .request_lease(&pin("alice", "pro6000", &["0"]), now())
        .unwrap();
    assert!(!ex_blocked.granted);
    assert!(ex_blocked.message.contains("SHARED"));
}

#[test]
fn shared_vram_budget_and_overview_availability_transitions() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    store.upsert_resource(&gpu_with_vram("pro6000", "0", "sw0", 96)).unwrap();
    store.record_node_heartbeat("pro6000", now()).unwrap();

    // 40 + 40 = 80 / 96 GB -> SHARED_AVAILABLE
    let l1 = store
        .request_lease(&shared_pin("alice", "pro6000", &["0"], Some(40)), now())
        .unwrap()
        .lease
        .unwrap();
    let l2 = store
        .request_lease(&shared_pin("bob", "pro6000", &["0"], Some(40)), now())
        .unwrap()
        .lease
        .unwrap();

    let ov = store.build_node_overviews(Some("gpu"), now()).unwrap();
    let card = &ov[0].resources[0];
    assert_eq!(card.availability, ResourceAvailability::SharedAvailable);
    assert_eq!(card.share_mode, Some(ShareMode::Shared));
    assert_eq!(card.allocated_vram_gb, Some(80));
    assert_eq!(card.total_vram_gb, Some(96));
    assert_eq!(card.shared_slots_used, Some(2));
    assert_eq!(card.shared_slots_max, Some(DEFAULT_MAX_SHARED_PER_RESOURCE));
    assert_eq!(card.active_holders.len(), 2);

    // 20 GB exceeds remaining 16 GB -> denied
    let denied = store
        .request_lease(&shared_pin("carol", "pro6000", &["0"], Some(20)), now())
        .unwrap();
    assert!(!denied.granted);
    assert!(denied.message.contains("insufficient shared VRAM"));

    // 16 GB fills exact 96/96 GB -> granted, card becomes BUSY
    let l3 = store
        .request_lease(&shared_pin("carol", "pro6000", &["0"], Some(16)), now())
        .unwrap();
    assert!(l3.granted);

    let ov_full = store.build_node_overviews(Some("gpu"), now()).unwrap();
    let card_full = &ov_full[0].resources[0];
    assert_eq!(card_full.availability, ResourceAvailability::Busy);
    assert_eq!(card_full.allocated_vram_gb, Some(96));
    assert_eq!(card_full.shared_slots_used, Some(3));

    // Even 0 GB lightweight request is denied when 96/96 GB is fully allocated
    let denied_zero = store
        .request_lease(&shared_pin("dave", "pro6000", &["0"], None), now())
        .unwrap();
    assert!(!denied_zero.granted);

    // Releasing Alice frees 40 GB -> card returns to SHARED_AVAILABLE -> Dave 32 GB succeeds
    assert!(store.release_lease(&l1.lease_id).unwrap());
    let ov_after = store.build_node_overviews(Some("gpu"), now()).unwrap();
    assert_eq!(
        ov_after[0].resources[0].availability,
        ResourceAvailability::SharedAvailable
    );
    assert_eq!(ov_after[0].resources[0].allocated_vram_gb, Some(56));
    assert!(store
        .request_lease(&shared_pin("dave", "pro6000", &["0"], Some(32)), now())
        .unwrap()
        .granted);
    let _ = l2;
}

#[test]
fn shared_slot_cap_limits_concurrent_tenants_to_four() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    store.upsert_resource(&gpu_with_vram("pro6000", "0", "sw0", 96)).unwrap();
    store.record_node_heartbeat("pro6000", now()).unwrap();

    let mut ids = Vec::new();
    for i in 0..DEFAULT_MAX_SHARED_PER_RESOURCE {
        let out = store
            .request_lease(
                &shared_pin(&format!("u{i}"), "pro6000", &["0"], Some(8)),
                now(),
            )
            .unwrap();
        assert!(out.granted, "tenant {i} should fit");
        ids.push(out.lease.unwrap().lease_id);
    }

    // Card is now at 4/4 slots -> BUSY even though only 32/96 GB used
    let ov = store.build_node_overviews(Some("gpu"), now()).unwrap();
    assert_eq!(ov[0].resources[0].availability, ResourceAvailability::Busy);
    assert_eq!(ov[0].resources[0].shared_slots_used, Some(4));

    let fifth = store
        .request_lease(&shared_pin("u4", "pro6000", &["0"], Some(4)), now())
        .unwrap();
    assert!(!fifth.granted);
    assert!(fifth.message.contains("shared slot limit reached"));

    // Release one -> 5th succeeds
    assert!(store.release_lease(&ids[0]).unwrap());
    assert!(store
        .request_lease(&shared_pin("u4", "pro6000", &["0"], Some(4)), now())
        .unwrap()
        .granted);
}

#[test]
fn floating_shared_packs_onto_existing_shared_card_preserving_free_gpu_for_exclusive() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    store.upsert_resource(&gpu_with_vram("alpha", "0", "sw0", 96)).unwrap();
    store.upsert_resource(&gpu_with_vram("alpha", "1", "sw0", 96)).unwrap();
    store.record_node_heartbeat("alpha", now()).unwrap();

    // Pin first shared lease onto GPU 1 (leaving GPU 0 completely Free)
    assert!(store
        .request_lease(&shared_pin("alice", "alpha", &["1"], Some(20)), now())
        .unwrap()
        .granted);

    // Floating shared request should pack onto GPU 1 rather than touching Free GPU 0
    let bob = store
        .request_lease(&shared_req("bob", Some(24)), now())
        .unwrap();
    assert!(bob.granted);
    assert_eq!(bob.lease.unwrap().resource_ids, vec!["1"]);

    // Exclusive request now lands cleanly on untouched GPU 0
    let carol = store.request_lease(&request("carol"), now()).unwrap();
    assert!(carol.granted);
    assert_eq!(carol.lease.unwrap().resource_ids, vec!["0"]);
}

#[test]
fn shared_normal_request_preempts_exclusive_spot_lease() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    store.upsert_resource(&gpu_with_vram("pro6000", "0", "sw0", 96)).unwrap();
    store.record_node_heartbeat("pro6000", now()).unwrap();

    let mut spot = request("idle-llm");
    spot.priority = Priority::Spot;
    let spot_lease = store.request_lease(&spot, now()).unwrap().lease.unwrap();

    let sh = store
        .request_lease(&shared_req("alice", Some(16)), now() + Duration::seconds(5))
        .unwrap();
    assert!(sh.granted);
    assert_eq!(sh.preempted_lease_ids, vec![spot_lease.lease_id.clone()]);
    assert_eq!(sh.lease.unwrap().share_mode, ShareMode::Shared);
    assert_eq!(
        store.get_lease(&spot_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::Preempted
    );
}

#[test]
fn legacy_sqlite_database_migrates_without_data_loss() {
    let dir = TestDir::new();
    let db_path = dir.join("legacy.db");

    // Seed an old-schema database missing share_mode and vram_gb
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE leases (
                lease_id          TEXT PRIMARY KEY,
                idempotency_key   TEXT UNIQUE,
                platform_user     TEXT NOT NULL,
                node              TEXT NOT NULL,
                kind              TEXT NOT NULL,
                resource_ids_json TEXT NOT NULL,
                priority          INTEGER NOT NULL,
                status            TEXT NOT NULL,
                task_name         TEXT NOT NULL,
                created_at        TEXT NOT NULL,
                expires_at        TEXT NOT NULL,
                grace_ends_at     TEXT NOT NULL
            );
            INSERT INTO leases VALUES (
                'ls_legacy', NULL, 'alice', 'gpu-node-3', 'gpu', '["0"]',
                10, 'RELEASED', 'old-job',
                '2026-12-05T00:00:00Z', '2026-12-05T01:00:00Z', '2026-12-05T01:10:00Z'
            );
            "#,
        )
        .unwrap();
    }

    // Reopen through LeaseStore -> migrates cleanly & preserves legacy row
    let mut store = LeaseStore::open(&db_path).unwrap();
    let legacy = store.get_lease("ls_legacy").unwrap().unwrap();
    assert_eq!(legacy.share_mode, ShareMode::Exclusive);
    assert_eq!(legacy.vram_gb, None);

    // New shared lease persists across reopen
    store
        .upsert_resource(&gpu_with_vram("gpu-node-3", "0", "sw0", 16))
        .unwrap();
    store.record_node_heartbeat("gpu-node-3", now()).unwrap();
    let created = store
        .request_lease(&shared_pin("alice", "gpu-node-3", &["0"], Some(6)), now())
        .unwrap()
        .lease
        .unwrap();
    drop(store);

    let reopened = LeaseStore::open(&db_path).unwrap();
    let fetched = reopened.get_lease(&created.lease_id).unwrap().unwrap();
    assert_eq!(fetched.share_mode, ShareMode::Shared);
    assert_eq!(fetched.vram_gb, Some(6));
}

#[test]
fn owner_aware_eviction_targets_expired_shared_user_without_harming_co_tenant() {
    let mut alice_expired = common::lease("alice", LeaseStatus::GracePeriod, &["0"]);
    alice_expired.share_mode = ShareMode::Shared;
    alice_expired.grace_ends_at = now() - Duration::seconds(1);

    let mut bob_active = common::lease("bob", LeaseStatus::Active, &["0"]);
    bob_active.share_mode = ShareMode::Shared;
    bob_active.grace_ends_at = now() + Duration::minutes(30);

    let procs = vec![
        GpuProcess { gpu_id: "0".into(), pid: 5001, used_mem_mib: 4096 }, // Alice (expired)
        GpuProcess { gpu_id: "0".into(), pid: 5002, used_mem_mib: 8192 }, // Bob (active)
        GpuProcess { gpu_id: "0".into(), pid: 5003, used_mem_mib: 2048 }, // Rogue Charlie
        GpuProcess { gpu_id: "0".into(), pid: 5004, used_mem_mib: 1024 }, // Unresolvable UID
    ];

    let victims = plan_gpu_evictions_with_owners(
        "alpha",
        &[alice_expired, bob_active],
        &procs,
        now(),
        |user, _| user.to_string(),
        |linux_user| match linux_user {
            "alice" => Some(1001),
            "bob" => Some(1002),
            _ => None,
        },
        |pid| match pid {
            5001 => Some(1001),
            5002 => Some(1002),
            5003 => Some(1003),
            _ => None,
        },
    );

    assert_eq!(victims, vec![5001, 5003]);
    assert_eq!(
        parse_proc_status_uid("Name:\tpython3\nUid:\t1002\t1002\t1002\t1002\nGid:\t1002\n"),
        Some(1002)
    );
}

#[tokio::test]
async fn rest_and_mcp_support_shared_gpu_lifecycle_and_validation() {
    let store = LeaseStore::open_in_memory().unwrap();
    store
        .upsert_user("alice", "tok-alice", false, 4, None, now())
        .unwrap();
    store
        .upsert_user("bob", "tok-bob", false, 4, None, now())
        .unwrap();
    store
        .upsert_resource(&gpu_with_vram("pro6000", "0", "sw0", 96))
        .unwrap();
    store.record_node_heartbeat("pro6000", chrono::Utc::now()).unwrap();

    let app = build_router(AppState::new(store));

    // Invalid share_mode over REST -> 400
    let bad_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"share_mode": "invalid", "preferred_node": "pro6000", "resource_ids": ["0"]})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

    // Alice requests 32 GB shared over REST
    let r1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "preferred_node": "pro6000",
                        "resource_ids": ["0"],
                        "share_mode": "shared",
                        "vram_gb": 32,
                        "task_name": "alice-shared"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let b1: Value = serde_json::from_slice(
        &axum::body::to_bytes(r1.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    assert_eq!(b1["granted"], true);
    assert_eq!(b1["lease"]["share_mode"], "SHARED");
    assert_eq!(b1["lease"]["vram_gb"], 32);

    // Bob requests 24 GB shared on same GPU via MCP
    let r2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", "Bearer tok-bob")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 7,
                        "method": "tools/call",
                        "params": {
                            "name": "resource_request",
                            "arguments": {
                                "preferred_node": "pro6000",
                                "resource_ids": ["0"],
                                "share_mode": "shared",
                                "vram_gb": 24,
                                "task_name": "bob-mcp-shared"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let b2: Value = serde_json::from_slice(
        &axum::body::to_bytes(r2.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    let mcp_out: Value =
        serde_json::from_str(b2["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(mcp_out["granted"], true);
    assert_eq!(mcp_out["lease"]["share_mode"], "SHARED");
    assert_eq!(mcp_out["lease"]["vram_gb"], 24);

    // Overview shows SHARED_AVAILABLE with 56/96 GB & 2/4 slots & both holders
    let ov_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/overview")
                .header("Authorization", "Bearer tok-alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ov: Value = serde_json::from_slice(
        &axum::body::to_bytes(ov_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let card = &ov["nodes"][0]["resources"][0];
    assert_eq!(card["availability"], "SHARED_AVAILABLE");
    assert_eq!(card["allocated_vram_gb"], 56);
    assert_eq!(card["total_vram_gb"], 96);
    assert_eq!(card["shared_slots_used"], 2);
    assert_eq!(card["active_holders"].as_array().unwrap().len(), 2);

    // Invalid share_mode via MCP -> JSON-RPC -32602
    let bad_mcp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", "Bearer tok-bob")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 8,
                        "method": "tools/call",
                        "params": {
                            "name": "resource_request",
                            "arguments": {"share_mode": "bogus"}
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let bad_mcp_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(bad_mcp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(bad_mcp_json["error"]["code"], -32602);
}

#[test]
fn cli_ctl_supports_shared_mode_and_rejects_invalid_share_mode() {
    let dir = TestDir::new();
    let db = dir.join("ctl-shared.db");
    let bin = env!("CARGO_BIN_EXE_gpu-lease-ctl");

    let seed = Command::new(bin)
        .args(["--db", db.to_str().unwrap(), "seed-lab"])
        .output()
        .unwrap();
    assert!(seed.status.success());

    let out1 = Command::new(bin)
        .args([
            "--db",
            db.to_str().unwrap(),
            "request",
            "--user",
            "alice",
            "--node",
            "gpu-workstation-1",
            "--resource-ids",
            "0",
            "--share-mode",
            "shared",
            "--vram-gb",
            "32",
            "--task",
            "shared-a",
        ])
        .output()
        .unwrap();
    assert!(out1.status.success(), "stderr: {}", String::from_utf8_lossy(&out1.stderr));
    let v1: Value = serde_json::from_slice(&out1.stdout).unwrap();
    assert_eq!(v1["granted"], true);
    assert_eq!(v1["lease"]["share_mode"], "SHARED");
    assert_eq!(v1["lease"]["vram_gb"], 32);

    let out2 = Command::new(bin)
        .args([
            "--db",
            db.to_str().unwrap(),
            "request",
            "--user",
            "bob",
            "--node",
            "gpu-workstation-1",
            "--resource-ids",
            "0",
            "--share-mode",
            "shared",
            "--vram-gb",
            "32",
            "--task",
            "shared-b",
        ])
        .output()
        .unwrap();
    assert!(out2.status.success());
    let v2: Value = serde_json::from_slice(&out2.stdout).unwrap();
    assert_eq!(v2["granted"], true);

    let bad = Command::new(bin)
        .args([
            "--db",
            db.to_str().unwrap(),
            "request",
            "--user",
            "bob",
            "--share-mode",
            "unknown",
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success());
}

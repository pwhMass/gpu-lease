mod common;

use std::collections::BTreeMap;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{Duration, Utc};
use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::model::{
    AnalyticsRange, EfficiencyGrade, NodeSyncRequest, Resource, ResourceProcessView,
    ResourceTelemetry,
};
use gpu_lease::store::LeaseStore;
use serde_json::Value;
use tower::ServiceExt;

use common::pin;

fn gpu_res(node: &str, rid: &str, model: &str) -> Resource {
    Resource {
        node: node.into(),
        kind: "gpu".into(),
        resource_id: rid.into(),
        labels: [
            ("model".into(), model.into()),
            ("vram_gb".into(), "24".into()),
        ]
        .into(),
        topo_group: "sw0".into(),
    }
}

fn tel(mem_used_mib: u32, mem_total_mib: u32, gpu_util_pct: u32, has_proc: bool) -> ResourceTelemetry {
    ResourceTelemetry {
        mem_used_mib,
        mem_total_mib,
        gpu_util_pct,
        processes: if has_proc {
            vec![ResourceProcessView {
                pid: 4242,
                user: Some("worker".into()),
                used_mem_mib: mem_used_mib,
                process_name: "python3".into(),
            }]
        } else {
            vec![]
        },
        ..Default::default()
    }
}

#[tokio::test]
async fn admin_analytics_enforces_admin_permission_and_validates_range() {
    let store = LeaseStore::open_in_memory().unwrap();
    let now = Utc::now();
    store
        .upsert_user("alice", "tok-alice", false, 0, None, now)
        .unwrap();
    store
        .upsert_user("admin", "tok-admin", true, 0, None, now)
        .unwrap();
    let app = build_router(AppState::new(store));

    // Standalone Admin analytics page route returns 200 HTML
    let page_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/admin/analytics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page_resp.status(), StatusCode::OK);
    let page_html = String::from_utf8(
        axum::body::to_bytes(page_resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(page_html.contains("Admin GPU 利用效率看板"));
    assert!(page_html.contains("/api/admin/analytics/utilization"));

    // Main user dashboard stays decoupled: only has lightweight /admin/analytics entry link
    let index_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(index_resp.status(), StatusCode::OK);
    let index_html = String::from_utf8(
        axum::body::to_bytes(index_resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(index_html.contains("/admin/analytics"));
    assert!(!index_html.contains("/api/admin/analytics/utilization"));

    // Unauthenticated -> 401
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/analytics/utilization")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Non-admin -> 403
    let forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/analytics/utilization?range=day")
                .header("Authorization", "Bearer tok-alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    // Admin with invalid range -> 400
    let bad_range = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/analytics/utilization?range=year")
                .header("Authorization", "Bearer tok-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_range.status(), StatusCode::BAD_REQUEST);

    // Admin with valid request -> 200
    let ok = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/analytics/utilization?range=day")
                .header("Authorization", "Bearer tok-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(ok.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["range"], "day");
    assert_eq!(body["bucket_granularity"], "hour");
    assert_eq!(body["trend"].as_array().unwrap().len(), 24);
    assert_eq!(body["hourly_heatmap"].as_array().unwrap().len(), 24);
    assert_eq!(body["summary"]["total_samples"], 0);
    assert!(!body["summary"]["insights"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn node_sync_deduplicates_samples_within_same_minute_bucket() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let now = Utc::now();
    store
        .upsert_user("admin", "tok-admin", true, 0, None, now)
        .unwrap();
    store
        .upsert_user("alice", "tok-alice", false, 0, None, now)
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-a", "0", "NVIDIA RTX 4090"))
        .unwrap();
    store.record_node_heartbeat("node-a", now).unwrap();

    let lease_res = store
        .request_lease(&pin("alice", "node-a", &["0"]), now)
        .unwrap();
    assert!(lease_res.granted);
    let lease_id = lease_res.lease.unwrap().lease_id;

    let app = build_router(AppState::new(store));

    let mut telemetry = BTreeMap::new();
    telemetry.insert("gpu:0".into(), tel(12000, 24000, 80, true));
    let sync_req = NodeSyncRequest {
        node: "node-a".into(),
        resources: vec![gpu_res("node-a", "0", "NVIDIA RTX 4090")],
        telemetry,
    };
    let payload = serde_json::to_string(&sync_req).unwrap();

    // Send 3 node sync heartbeats back-to-back within the same minute
    for _ in 0..3 {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/node/sync")
                    .header("Authorization", "Bearer tok-admin")
                    .header("Content-Type", "application/json")
                    .body(Body::from(payload.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    let resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/analytics/utilization?range=day")
                .header("Authorization", "Bearer tok-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let data: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();

    // Must only count 1 sample despite 3 heartbeats in the same minute
    assert_eq!(data["summary"]["total_samples"], 1);
    assert_eq!(data["summary"]["leased_rate_pct"], 100.0);
    assert_eq!(data["summary"]["active_compute_rate_pct"], 100.0);
    let lb = data["lease_breakdown"].as_array().unwrap();
    assert_eq!(lb.len(), 1);
    assert_eq!(lb[0]["lease_id"], lease_id);
    assert_eq!(lb[0]["sample_count"], 1);
    assert_eq!(lb[0]["efficiency_grade"], "HIGH");
}

#[test]
fn utilization_analytics_computes_accurate_metrics_grades_trends_and_filters() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    // Anchor at a fixed UTC timestamp: 2026-12-08T14:30:00Z
    let base_now = chrono::DateTime::parse_from_rfc3339("2026-12-08T14:30:00Z")
        .unwrap()
        .with_timezone(&Utc);

    store
        .upsert_user("alice", "tok-alice", false, 0, None, base_now - Duration::hours(5))
        .unwrap();
    store
        .upsert_user("bob", "tok-bob", false, 0, None, base_now - Duration::hours(5))
        .unwrap();
    store
        .upsert_user("carol", "tok-carol", false, 0, None, base_now - Duration::hours(5))
        .unwrap();

    store
        .upsert_resource(&gpu_res("node-a", "0", "NVIDIA RTX 4090"))
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-a", "1", "NVIDIA RTX 4090"))
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-b", "0", "NVIDIA A100 80GB"))
        .unwrap();

    let t0 = base_now - Duration::hours(2); // 12:30:00Z
    store.record_node_heartbeat("node-a", t0).unwrap();
    store.record_node_heartbeat("node-b", t0).unwrap();

    // Lease 1: alice on node-a gpu#0 -> HIGH compute (4/4 active compute)
    let l_alice = store
        .request_lease(&pin("alice", "node-a", &["0"]), t0)
        .unwrap()
        .lease
        .unwrap();
    // Lease 2: bob on node-a gpu#1 -> VRAM_IDLE (4/4 vram>=512, gpu_util<5)
    let l_bob = store
        .request_lease(&pin("bob", "node-a", &["1"]), t0)
        .unwrap()
        .lease
        .unwrap();
    // Lease 3: carol on node-b gpu#0 -> LOW_IDLE (4/4 empty idle: vram<512, 0 procs)
    let l_carol = store
        .request_lease(&pin("carol", "node-b", &["0"]), t0)
        .unwrap()
        .lease
        .unwrap();

    // Record 4 distinct minutes on node-a (12:31, 12:32, 13:31, 13:32)
    let mins = [
        t0 + Duration::minutes(1),
        t0 + Duration::minutes(2),
        t0 + Duration::minutes(61),
        t0 + Duration::minutes(62),
    ];

    for (i, ts) in mins.iter().enumerate() {
        let mut tel_a = BTreeMap::new();
        // gpu:0 active compute: 12000/24000 (50% VRAM), gpu_util 80% / 90%
        tel_a.insert("gpu:0".into(), tel(12000, 24000, if i % 2 == 0 { 80 } else { 90 }, true));
        // gpu:1 vram held idle: 18000/24000 (75% VRAM), gpu_util 0% / 2%
        tel_a.insert("gpu:1".into(), tel(18000, 24000, if i % 2 == 0 { 0 } else { 2 }, true));
        let inserted_a = store.record_telemetry_samples("node-a", &tel_a, *ts).unwrap();
        assert_eq!(inserted_a, 2);

        // Duplicate call within the same minute (+20s) must be ignored
        let dup_a = store
            .record_telemetry_samples("node-a", &tel_a, *ts + Duration::seconds(20))
            .unwrap();
        assert_eq!(dup_a, 0);

        let mut tel_b = BTreeMap::new();
        // gpu:0 empty idle: 100/24000, gpu_util 0%, 0 procs
        tel_b.insert("gpu:0".into(), tel(100, 24000, 0, false));
        let inserted_b = store.record_telemetry_samples("node-b", &tel_b, *ts).unwrap();
        assert_eq!(inserted_b, 1);
    }

    // Also add 1 unleased sample on node-b gpu#0 after carol releases her lease
    store.release_lease(&l_carol.lease_id).unwrap();
    let t_unleased = base_now - Duration::minutes(10); // 14:20:00Z
    let mut tel_b_free = BTreeMap::new();
    tel_b_free.insert("gpu:0".into(), tel(50, 24000, 0, false));
    assert_eq!(
        store
            .record_telemetry_samples("node-b", &tel_b_free, t_unleased)
            .unwrap(),
        1
    );

    // Query full day analytics
    let day = store
        .query_utilization_analytics(AnalyticsRange::Day, None, None, base_now)
        .unwrap();
    assert_eq!(day.range, "day");
    assert_eq!(day.bucket_granularity, "hour");
    assert_eq!(day.trend.len(), 24);
    assert_eq!(day.hourly_heatmap.len(), 24);

    // Total samples = 4*2 (node-a) + 4*1 (node-b leased) + 1 (node-b unleased) = 13
    assert_eq!(day.summary.total_samples, 13);
    // Leased samples = 12 / 13 = 92.3%
    assert_eq!(day.summary.leased_rate_pct, 92.3);
    // VRAM occupied = 8 / 13 = 61.5%
    assert_eq!(day.summary.vram_occupied_rate_pct, 61.5);
    // Active compute = 4 / 13 = 30.8%
    assert_eq!(day.summary.active_compute_rate_pct, 30.8);
    // VRAM held idle = 4 / 13 = 30.8%
    assert_eq!(day.summary.vram_held_idle_rate_pct, 30.8);
    // Empty idle = 5 / 13 = 38.5%
    assert_eq!(day.summary.empty_idle_rate_pct, 38.5);
    // Leased waste = (12 - 4) / 12 = 66.7%
    assert_eq!(day.summary.leased_waste_rate_pct, 66.7);
    assert_eq!(day.summary.lease_count, 3);
    assert_eq!(day.summary.low_efficiency_lease_count, 2); // bob (VRAM_IDLE) + carol (LOW_IDLE)
    assert!(!day.summary.insights.is_empty());
    assert!(day.summary.insights.len() <= 4);

    // Hourly heatmap: UTC hours 12 (6 samples), 13 (6 samples), 14 (1 sample)
    assert_eq!(day.hourly_heatmap[12].samples, 6);
    assert_eq!(day.hourly_heatmap[13].samples, 6);
    assert_eq!(day.hourly_heatmap[14].samples, 1);
    assert_eq!(day.hourly_heatmap[12].active_compute_rate_pct, 33.3);
    assert_eq!(day.hourly_heatmap[14].active_compute_rate_pct, 0.0);

    // by_gpu: 3 GPUs
    assert_eq!(day.by_gpu.len(), 3);
    let g_a0 = day
        .by_gpu
        .iter()
        .find(|g| g.node == "node-a" && g.resource_id == "0")
        .unwrap();
    assert_eq!(g_a0.model, "NVIDIA RTX 4090");
    assert_eq!(g_a0.active_compute_rate_pct, 100.0);
    assert_eq!(g_a0.avg_gpu_util_pct, 85.0);
    assert_eq!(g_a0.avg_vram_util_pct, 50.0);

    let g_a1 = day
        .by_gpu
        .iter()
        .find(|g| g.node == "node-a" && g.resource_id == "1")
        .unwrap();
    assert_eq!(g_a1.vram_held_idle_rate_pct, 100.0);
    assert_eq!(g_a1.active_compute_rate_pct, 0.0);
    assert_eq!(g_a1.avg_vram_util_pct, 75.0);

    // lease_breakdown efficiency grades
    let lb_alice = day
        .lease_breakdown
        .iter()
        .find(|l| l.lease_id == l_alice.lease_id)
        .unwrap();
    assert_eq!(lb_alice.efficiency_grade, EfficiencyGrade::High);
    assert_eq!(lb_alice.sample_count, 4);
    assert_eq!(lb_alice.max_gpu_util_pct, 90);
    assert_eq!(lb_alice.avg_gpu_util_pct, 85.0);

    let lb_bob = day
        .lease_breakdown
        .iter()
        .find(|l| l.lease_id == l_bob.lease_id)
        .unwrap();
    assert_eq!(lb_bob.efficiency_grade, EfficiencyGrade::VramIdle);
    assert_eq!(lb_bob.vram_held_idle_rate_pct, 100.0);

    let lb_carol = day
        .lease_breakdown
        .iter()
        .find(|l| l.lease_id == l_carol.lease_id)
        .unwrap();
    assert_eq!(lb_carol.efficiency_grade, EfficiencyGrade::LowIdle);
    assert_eq!(lb_carol.empty_idle_rate_pct, 100.0);

    // Week & Month trend bucket counts
    let week = store
        .query_utilization_analytics(AnalyticsRange::Week, None, None, base_now)
        .unwrap();
    assert_eq!(week.bucket_granularity, "day");
    assert_eq!(week.trend.len(), 7);
    assert_eq!(week.summary.total_samples, 13);

    let month = store
        .query_utilization_analytics(AnalyticsRange::Month, None, None, base_now)
        .unwrap();
    assert_eq!(month.bucket_granularity, "day");
    assert_eq!(month.trend.len(), 30);
    assert_eq!(month.summary.total_samples, 13);

    // Node filter: node-a only -> 8 samples, 2 GPUs, 2 leases (alice & bob)
    let only_a = store
        .query_utilization_analytics(AnalyticsRange::Day, Some("node-a"), None, base_now)
        .unwrap();
    assert_eq!(only_a.summary.total_samples, 8);
    assert_eq!(only_a.by_gpu.len(), 2);
    assert_eq!(only_a.lease_breakdown.len(), 2);
    assert!(only_a.by_gpu.iter().all(|g| g.node == "node-a"));

    // User filter: alice only -> 4 samples, 1 GPU, 1 user, 1 lease
    let only_alice = store
        .query_utilization_analytics(AnalyticsRange::Day, None, Some("alice"), base_now)
        .unwrap();
    assert_eq!(only_alice.summary.total_samples, 4);
    assert_eq!(only_alice.summary.active_compute_rate_pct, 100.0);
    assert_eq!(only_alice.by_user.len(), 1);
    assert_eq!(only_alice.by_user[0].platform_user, "alice");
    assert_eq!(only_alice.lease_breakdown.len(), 1);
    assert_eq!(only_alice.lease_breakdown[0].lease_id, l_alice.lease_id);

    // Prune retention test (> 95 days old gets pruned, recent samples stay)
    let old_ts = base_now - Duration::days(100);
    let mut old_tel = BTreeMap::new();
    old_tel.insert("gpu:0".into(), tel(1000, 24000, 50, true));
    assert_eq!(
        store.record_telemetry_samples("node-a", &old_tel, old_ts).unwrap(),
        1
    );
    let pruned = store.prune_old_telemetry_samples(base_now).unwrap();
    assert_eq!(pruned, 1);
}

#[tokio::test]
async fn admin_analytics_http_filters_node_and_user_correctly() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let now = Utc::now();
    store
        .upsert_user("admin", "tok-admin", true, 0, None, now)
        .unwrap();
    store
        .upsert_user("alice", "tok-alice", false, 0, None, now)
        .unwrap();
    store
        .upsert_user("bob", "tok-bob", false, 0, None, now)
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-1", "0", "NVIDIA RTX 4090"))
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-2", "0", "NVIDIA RTX 5060 Ti"))
        .unwrap();
    store.record_node_heartbeat("node-1", now).unwrap();
    store.record_node_heartbeat("node-2", now).unwrap();

    let l1 = store
        .request_lease(&pin("alice", "node-1", &["0"]), now)
        .unwrap()
        .lease
        .unwrap();
    let _l2 = store
        .request_lease(&pin("bob", "node-2", &["0"]), now)
        .unwrap()
        .lease
        .unwrap();

    let mut tel1 = BTreeMap::new();
    tel1.insert("gpu:0".into(), tel(10000, 24000, 70, true));
    store
        .record_telemetry_samples("node-1", &tel1, now - Duration::minutes(5))
        .unwrap();

    let mut tel2 = BTreeMap::new();
    tel2.insert("gpu:0".into(), tel(8000, 16000, 0, true));
    store
        .record_telemetry_samples("node-2", &tel2, now - Duration::minutes(5))
        .unwrap();

    let app = build_router(AppState::new(store));

    let resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/analytics/utilization?range=week&node=node-1&user=alice")
                .header("Authorization", "Bearer tok-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let data: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(data["range"], "week");
    assert_eq!(data["bucket_granularity"], "day");
    assert_eq!(data["summary"]["total_samples"], 1);
    assert_eq!(data["summary"]["active_compute_rate_pct"], 100.0);
    assert_eq!(data["by_gpu"].as_array().unwrap().len(), 1);
    assert_eq!(data["by_gpu"][0]["node"], "node-1");
    assert_eq!(data["by_user"].as_array().unwrap().len(), 1);
    assert_eq!(data["by_user"][0]["platform_user"], "alice");
    assert_eq!(data["lease_breakdown"].as_array().unwrap().len(), 1);
    assert_eq!(data["lease_breakdown"][0]["lease_id"], l1.lease_id);
}

#[test]
fn lease_breakdown_puts_active_leases_first_before_newer_released() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t0 = Utc::now() - Duration::hours(3);
    store
        .upsert_user("alice", "tok-alice", false, 0, None, t0)
        .unwrap();
    store
        .upsert_user("bob", "tok-bob", false, 0, None, t0)
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-a", "0", "NVIDIA RTX 4090"))
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-a", "1", "NVIDIA RTX 4090"))
        .unwrap();
    store.record_node_heartbeat("node-a", t0).unwrap();

    // Earlier active lease (created at t0)
    let active_old = store
        .request_lease(&pin("alice", "node-a", &["0"]), t0)
        .unwrap()
        .lease
        .unwrap();

    // Newer lease created at t0 + 1h and released at t0 + 1h10m
    let t1 = t0 + Duration::hours(1);
    store.record_node_heartbeat("node-a", t1).unwrap();
    let released_new = store
        .request_lease(&pin("bob", "node-a", &["1"]), t1)
        .unwrap()
        .lease
        .unwrap();
    store.release_lease(&released_new.lease_id).unwrap();

    // Even newer active lease created at t0 + 2h on gpu:1
    let t2 = t0 + Duration::hours(2);
    store.record_node_heartbeat("node-a", t2).unwrap();
    let active_new = store
        .request_lease(&pin("bob", "node-a", &["1"]), t2)
        .unwrap()
        .lease
        .unwrap();

    let resp = store
        .query_utilization_analytics(AnalyticsRange::Day, None, None, t2 + Duration::minutes(5))
        .unwrap();
    let ids: Vec<&str> = resp
        .lease_breakdown
        .iter()
        .map(|r| r.lease_id.as_str())
        .collect();
    assert_eq!(
        ids,
        vec![
            active_new.lease_id.as_str(),
            active_old.lease_id.as_str(),
            released_new.lease_id.as_str(),
        ]
    );
}

#[tokio::test]
async fn admin_lease_timeseries_enforces_auth_and_returns_chronological_points() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let base = Utc::now() - Duration::minutes(10);
    store
        .upsert_user("admin", "tok-admin", true, 0, None, base)
        .unwrap();
    store
        .upsert_user("alice", "tok-alice", false, 0, None, base)
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-1", "0", "NVIDIA RTX 4090"))
        .unwrap();
    store.record_node_heartbeat("node-1", base).unwrap();

    let lease = store
        .request_lease(&pin("alice", "node-1", &["0"]), base)
        .unwrap()
        .lease
        .unwrap();

    // 3 minute buckets: active -> vram idle -> active high
    for (mins, mem_mib, util) in [(1, 12000, 60), (2, 12000, 0), (3, 18000, 90)] {
        let mut t = BTreeMap::new();
        t.insert("gpu:0".into(), tel(mem_mib, 24000, util, true));
        store
            .record_telemetry_samples("node-1", &t, base + Duration::minutes(mins))
            .unwrap();
    }

    let app = build_router(AppState::new(store));

    // Unauthenticated -> 401
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/admin/analytics/leases/{}/timeseries", lease.lease_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Non-admin -> 403
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/admin/analytics/leases/{}/timeseries", lease.lease_id))
                .header("Authorization", "Bearer tok-alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Admin unknown lease -> 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/admin/analytics/leases/ls_nonexistent/timeseries")
                .header("Authorization", "Bearer tok-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Admin valid lease -> 200 with 3 chronological points
    let resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/admin/analytics/leases/{}/timeseries", lease.lease_id))
                .header("Authorization", "Bearer tok-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let data: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(data["lease"]["lease_id"], lease.lease_id);
    assert_eq!(data["bucket_secs"], 60);
    assert_eq!(data["total_samples"], 3);
    let pts = data["points"].as_array().unwrap();
    assert_eq!(pts.len(), 3);
    assert_eq!(pts[0]["avg_gpu_util_pct"], 60.0);
    assert_eq!(pts[0]["active_compute_rate_pct"], 100.0);
    assert_eq!(pts[0]["vram_held_idle_rate_pct"], 0.0);
    assert_eq!(pts[1]["avg_gpu_util_pct"], 0.0);
    assert_eq!(pts[1]["vram_occupied_rate_pct"], 100.0);
    assert_eq!(pts[1]["active_compute_rate_pct"], 0.0);
    assert_eq!(pts[1]["vram_held_idle_rate_pct"], 100.0);
    assert_eq!(pts[2]["avg_gpu_util_pct"], 90.0);
    assert_eq!(pts[2]["avg_vram_util_pct"], 75.0);
    assert_eq!(pts[2]["vram_held_idle_rate_pct"], 0.0);
}

#[test]
fn analytics_separates_leased_vram_idle_from_spot_and_unleased_resident_vram() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let now = Utc::now();
    store
        .upsert_user("alice", "tok-alice", false, 0, None, now)
        .unwrap();
    store
        .upsert_user("spotter", "tok-spot", false, 0, None, now)
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-normal", "0", "NVIDIA RTX 5060 Ti"))
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-spot", "0", "NVIDIA RTX 5060 Ti"))
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-unleased", "0", "NVIDIA RTX 5060 Ti"))
        .unwrap();
    for n in ["node-normal", "node-spot", "node-unleased"] {
        store.record_node_heartbeat(n, now).unwrap();
    }

    // Normal lease on node-normal holding VRAM idle
    store
        .request_lease(&pin("alice", "node-normal", &["0"]), now)
        .unwrap();

    // Spot lease on node-spot holding VRAM idle (e.g. idle-llm-runner)
    let mut spot_req = pin("spotter", "node-spot", &["0"]);
    spot_req.priority = gpu_lease::model::Priority::Spot;
    store.request_lease(&spot_req, now).unwrap();

    // Unleased GPU on node-unleased holding VRAM idle
    let mut idle_tel = BTreeMap::new();
    idle_tel.insert("gpu:0".into(), tel(14000, 16000, 0, true));
    for n in ["node-normal", "node-spot", "node-unleased"] {
        store
            .record_telemetry_samples(n, &idle_tel, now - Duration::minutes(2))
            .unwrap();
    }

    let report = store
        .query_utilization_analytics(AnalyticsRange::Day, None, None, now)
        .unwrap();
    assert_eq!(report.summary.vram_held_idle_rate_pct, 100.0);
    // 1 of 3 samples is a non-SPOT leased VRAM idle; 2 of 3 are SPOT or unleased resident VRAM
    assert!((report.summary.leased_vram_held_idle_rate_pct - 33.3).abs() < 0.2);
    assert!((report.summary.spot_or_unleased_vram_idle_rate_pct - 66.7).abs() < 0.2);

    let g_normal = report
        .by_gpu
        .iter()
        .find(|g| g.node == "node-normal")
        .unwrap();
    assert_eq!(g_normal.leased_vram_held_idle_rate_pct, 100.0);
    assert_eq!(g_normal.spot_or_unleased_vram_idle_rate_pct, 0.0);

    let g_spot = report
        .by_gpu
        .iter()
        .find(|g| g.node == "node-spot")
        .unwrap();
    assert_eq!(g_spot.leased_vram_held_idle_rate_pct, 0.0);
    assert_eq!(g_spot.spot_or_unleased_vram_idle_rate_pct, 100.0);

    let g_unleased = report
        .by_gpu
        .iter()
        .find(|g| g.node == "node-unleased")
        .unwrap();
    assert_eq!(g_unleased.leased_vram_held_idle_rate_pct, 0.0);
    assert_eq!(g_unleased.spot_or_unleased_vram_idle_rate_pct, 100.0);
}

#[test]
fn analytics_counts_sliding_window_peak_and_mem_bandwidth_as_active_compute() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let now = Utc::now();
    store
        .upsert_user("alice", "tok-alice", false, 0, None, now)
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-a", "0", "NVIDIA RTX 5060 Ti"))
        .unwrap();
    store.record_node_heartbeat("node-a", now).unwrap();

    let lease = store
        .request_lease(&pin("alice", "node-a", &["0"]), now - Duration::minutes(10))
        .unwrap()
        .lease
        .unwrap();

    // Sample 1: avg gpu_util is only 2%, but 5s sliding-window peak reached 45% -> active compute!
    let mut t1 = BTreeMap::new();
    let mut s1 = tel(10000, 16000, 2, true);
    s1.max_gpu_util_pct = Some(45);
    s1.window_samples = Some(12);
    t1.insert("gpu:0".into(), s1);
    store
        .record_telemetry_samples("node-a", &t1, now - Duration::minutes(4))
        .unwrap();

    // Sample 2: gpu_util=0%, max_gpu_util=0%, but mem_util bandwidth peak=20% -> active compute!
    let mut t2 = BTreeMap::new();
    let mut s2 = tel(10000, 16000, 0, true);
    s2.max_gpu_util_pct = Some(0);
    s2.mem_util_pct = Some(10);
    s2.max_mem_util_pct = Some(20);
    s2.window_samples = Some(12);
    t2.insert("gpu:0".into(), s2);
    store
        .record_telemetry_samples("node-a", &t2, now - Duration::minutes(3))
        .unwrap();

    // Sample 3: truly VRAM-held idle (avg 0%, peak 0%, mem_util 0%)
    let mut t3 = BTreeMap::new();
    let mut s3 = tel(10000, 16000, 0, true);
    s3.max_gpu_util_pct = Some(0);
    s3.mem_util_pct = Some(0);
    s3.max_mem_util_pct = Some(0);
    t3.insert("gpu:0".into(), s3);
    store
        .record_telemetry_samples("node-a", &t3, now - Duration::minutes(2))
        .unwrap();

    let report = store
        .query_utilization_analytics(AnalyticsRange::Day, None, None, now)
        .unwrap();
    // 2 of 3 samples are active compute (66.7%), 1 of 3 is vram_held_idle (33.3%)
    assert!((report.summary.active_compute_rate_pct - 66.7).abs() < 0.2);
    assert!((report.summary.leased_vram_held_idle_rate_pct - 33.3).abs() < 0.2);

    let row = report
        .lease_breakdown
        .iter()
        .find(|r| r.lease_id == lease.lease_id)
        .unwrap();
    assert_eq!(row.max_gpu_util_pct, 45);
    assert!((row.active_compute_rate_pct - 66.7).abs() < 0.2);

    let series = store
        .query_lease_timeseries(&lease.lease_id, now)
        .unwrap()
        .unwrap();
    assert_eq!(series.points.len(), 3);
    assert_eq!(series.points[0].max_gpu_util_pct, 45);
    assert_eq!(series.points[0].active_compute_rate_pct, 100.0);
    assert_eq!(series.points[1].active_compute_rate_pct, 100.0);
    assert_eq!(series.points[2].vram_held_idle_rate_pct, 100.0);
}

#[test]
fn analytics_isolates_new_lease_from_prior_sliding_window_peak_in_first_60s() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    // Align base timestamp to an exact minute boundary so +20s and +70s land in distinct minute buckets.
    let raw_now = Utc::now();
    let aligned_secs = raw_now.timestamp().div_euclid(60) * 60;
    let t_handoff = chrono::DateTime::from_timestamp(aligned_secs - 180, 0).unwrap();
    let t_l1 = t_handoff - Duration::minutes(5);
    let t_query = chrono::DateTime::from_timestamp(aligned_secs, 0).unwrap();

    store
        .upsert_user("alice", "tok-alice", false, 0, None, t_l1)
        .unwrap();
    store
        .upsert_user("bob", "tok-bob", false, 0, None, t_l1)
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-a", "0", "NVIDIA RTX 5060 Ti"))
        .unwrap();
    store.record_node_heartbeat("node-a", t_l1).unwrap();

    // L1 runs on gpu:0 and is released right at t_handoff
    let l1 = store
        .request_lease(&pin("alice", "node-a", &["0"]), t_l1)
        .unwrap()
        .lease
        .unwrap();
    store.release_lease(&l1.lease_id).unwrap();

    // L2 takes over gpu:0 immediately at t_handoff
    store.record_node_heartbeat("node-a", t_handoff).unwrap();
    let l2 = store
        .request_lease(&pin("bob", "node-a", &["0"]), t_handoff)
        .unwrap()
        .lease
        .unwrap();

    // Sample 1 at +20s (< 60s): carries residual sliding-window peak from L1 (max_gpu_util_pct=92),
    // while instantaneous usage is completely idle (gpu_util_pct=0, mem_used_mib=0).
    let mut t1 = BTreeMap::new();
    let mut s1 = tel(0, 16000, 0, false);
    s1.max_gpu_util_pct = Some(92);
    s1.mem_util_pct = Some(0);
    s1.max_mem_util_pct = Some(80);
    s1.window_samples = Some(12);
    t1.insert("gpu:0".into(), s1);
    store
        .record_telemetry_samples("node-a", &t1, t_handoff + Duration::seconds(20))
        .unwrap();

    // L2 must NOT be polluted by L1's sliding-window peak
    let report_early = store
        .query_utilization_analytics(AnalyticsRange::Day, None, None, t_query)
        .unwrap();
    let row_early = report_early
        .lease_breakdown
        .iter()
        .find(|r| r.lease_id == l2.lease_id)
        .unwrap();
    assert_eq!(row_early.sample_count, 1);
    assert_eq!(row_early.max_gpu_util_pct, 0);
    assert_eq!(row_early.active_compute_rate_pct, 0.0);
    assert_eq!(row_early.empty_idle_rate_pct, 100.0);

    // Sample 2 at +70s (>= 60s, next minute bucket): L2 now trusts sliding-window peak (max_gpu_util_pct=64)
    let mut t2 = BTreeMap::new();
    let mut s2 = tel(10000, 16000, 2, true);
    s2.max_gpu_util_pct = Some(64);
    s2.mem_util_pct = Some(5);
    s2.max_mem_util_pct = Some(30);
    s2.window_samples = Some(12);
    t2.insert("gpu:0".into(), s2);
    store
        .record_telemetry_samples("node-a", &t2, t_handoff + Duration::seconds(70))
        .unwrap();

    let report_after = store
        .query_utilization_analytics(AnalyticsRange::Day, None, None, t_query)
        .unwrap();
    let row_after = report_after
        .lease_breakdown
        .iter()
        .find(|r| r.lease_id == l2.lease_id)
        .unwrap();
    assert_eq!(row_after.sample_count, 2);
    assert_eq!(row_after.max_gpu_util_pct, 64);
    assert_eq!(row_after.active_compute_rate_pct, 50.0);
}

#[test]
fn early_released_long_lease_does_not_leak_into_future_analytics_windows() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t0 = chrono::DateTime::parse_from_rfc3339("2026-12-01T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);

    store
        .upsert_user("alice", "tok-alice", false, 0, None, t0)
        .unwrap();
    store
        .upsert_user("bob", "tok-bob", false, 0, None, t0)
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-a", "0", "NVIDIA RTX 4090"))
        .unwrap();
    store
        .upsert_resource(&gpu_res("node-a", "1", "NVIDIA RTX 4090"))
        .unwrap();
    store.record_node_heartbeat("node-a", t0).unwrap();

    // Alice takes a 7-day lease, runs briefly with telemetry samples, then releases early on Day 1
    let mut alice_req = pin("alice", "node-a", &["0"]);
    alice_req.duration_secs = 7 * 86_400;
    let l_alice = store.request_lease(&alice_req, t0).unwrap().lease.unwrap();

    let mut tel_a = BTreeMap::new();
    tel_a.insert("gpu:0".into(), tel(12000, 24000, 80, true));
    store
        .record_telemetry_samples("node-a", &tel_a, t0 + Duration::minutes(2))
        .unwrap();
    store.release_lease(&l_alice.lease_id).unwrap();

    // Bob takes a 7-day lease and releases immediately with no telemetry samples on Day 1
    let mut bob_req = pin("bob", "node-a", &["1"]);
    bob_req.duration_secs = 7 * 86_400;
    let l_bob = store.request_lease(&bob_req, t0).unwrap().lease.unwrap();
    store.release_lease(&l_bob.lease_id).unwrap();

    // On Day 1, both early-released leases appear in that day's window
    let day1 = store
        .query_utilization_analytics(AnalyticsRange::Day, None, None, t0 + Duration::minutes(10))
        .unwrap();
    assert_eq!(day1.summary.lease_count, 2);
    assert_eq!(day1.lease_breakdown.len(), 2);

    // On Day 3 (48h later, well before their planned 7-day expires_at), neither lease leaks into Day 3
    let day3 = store
        .query_utilization_analytics(AnalyticsRange::Day, None, None, t0 + Duration::hours(48))
        .unwrap();
    assert_eq!(day3.summary.lease_count, 0);
    assert!(day3.lease_breakdown.is_empty());
    assert!(day3.by_user.is_empty());
}

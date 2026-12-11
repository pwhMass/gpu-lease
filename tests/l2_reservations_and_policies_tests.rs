mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{Duration, Utc};
use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::model::{
    CreateReservationParams, LeaseStatus, Priority, ReservationStatus, ResourceProcessView,
    ResourceTelemetry, ShareMode,
};
use gpu_lease::store::{LeaseStore, SchedulerPolicy};
use serde_json::{json, Value};
use tower::ServiceExt;

use common::{now, pin, request, resource};

fn setup_two_gpu_store() -> LeaseStore {
    let store = LeaseStore::open_in_memory().unwrap();
    let t = now();
    store
        .upsert_resource(&resource("node-1", "gpu", "0", "sw0"))
        .unwrap();
    store
        .upsert_resource(&resource("node-1", "gpu", "1", "sw0"))
        .unwrap();
    store.record_node_heartbeat("node-1", t).unwrap();
    store
}

fn res_params(
    user: &str,
    node: &str,
    rids: &[&str],
    start_at: chrono::DateTime<Utc>,
    end_at: chrono::DateTime<Utc>,
) -> CreateReservationParams {
    CreateReservationParams {
        platform_user: user.into(),
        node: node.into(),
        kind: "gpu".into(),
        resource_ids: rids.iter().map(|s| (*s).into()).collect(),
        share_mode: ShareMode::Exclusive,
        vram_gb: None,
        start_at,
        end_at,
        task_name: format!("{user}-reserved"),
        reason: Some("ablation run".into()),
    }
}

#[test]
fn reservation_crud_overlap_rejection_and_cancel_permissions() {
    let store = setup_two_gpu_store();
    let t = now();

    // Invalid windows rejected
    assert!(store
        .create_reservation(
            &res_params("alice", "node-1", &["0"], t + Duration::hours(2), t + Duration::hours(1)),
            t,
        )
        .is_err());
    assert!(store
        .create_reservation(
            &res_params("alice", "node-1", &["0"], t + Duration::minutes(10), t + Duration::minutes(10) + Duration::seconds(30)),
            t,
        )
        .is_err());
    assert!(store
        .create_reservation(
            &res_params("alice", "node-1", &["0"], t + Duration::days(31), t + Duration::days(31) + Duration::hours(1)),
            t,
        )
        .is_err());

    // Valid creation
    let r1 = store
        .create_reservation(
            &res_params("alice", "node-1", &["0"], t + Duration::hours(1), t + Duration::hours(3)),
            t,
        )
        .unwrap();
    assert_eq!(r1.status, ReservationStatus::Scheduled);

    // Overlapping reservation on same resource rejected
    let overlap = store.create_reservation(
        &res_params("bob", "node-1", &["0"], t + Duration::hours(2), t + Duration::hours(4)),
        t,
    );
    assert!(overlap.is_err());
    assert!(overlap.unwrap_err().to_string().contains("overlaps"));

    // Adjacent non-overlapping window [3h, 5h] succeeds
    let r2 = store
        .create_reservation(
            &res_params("bob", "node-1", &["0"], t + Duration::hours(3), t + Duration::hours(5)),
            t,
        )
        .unwrap();
    assert_eq!(r2.status, ReservationStatus::Scheduled);

    // Non-owner non-admin cannot cancel
    let forb = store.cancel_reservation(&r1.reservation_id, "bob", false);
    assert!(forb.is_err());
    assert!(forb.unwrap_err().to_string().contains("forbidden"));

    // Owner cancels r1
    assert!(store.cancel_reservation(&r1.reservation_id, "alice", false).unwrap());
    assert_eq!(
        store.get_reservation(&r1.reservation_id).unwrap().unwrap().status,
        ReservationStatus::Cancelled
    );

    // Admin cancels bob's r2
    assert!(store.cancel_reservation(&r2.reservation_id, "admin", true).unwrap());
    assert_eq!(
        store.get_reservation(&r2.reservation_id).unwrap().unwrap().status,
        ReservationStatus::Cancelled
    );

    // Cancelling already cancelled fails
    assert!(store.cancel_reservation(&r2.reservation_id, "admin", true).is_err());
}

#[test]
fn high_priority_queue_jumps_ahead_of_normal_without_killing_active_normal() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t = now();
    store
        .upsert_resource(&resource("node-1", "gpu", "0", "sw0"))
        .unwrap();
    store.record_node_heartbeat("node-1", t).unwrap();

    // Alice holds NORMAL active lease
    let a = store.request_lease(&pin("alice", "node-1", &["0"]), t).unwrap();
    assert!(a.granted);
    let lease_a = a.lease.unwrap();

    // Bob queues NORMAL
    let mut req_b = pin("bob", "node-1", &["0"]);
    req_b.wait_if_busy = true;
    let b = store.request_lease(&req_b, t + Duration::seconds(1)).unwrap();
    assert!(b.queued);
    assert_eq!(b.queue_position, Some(1));
    let lease_b = b.lease.unwrap();

    // Carol queues HIGH: must NOT kill Alice's active NORMAL, and must jump to position #1 ahead of Bob
    let mut req_c = pin("carol", "node-1", &["0"]);
    req_c.priority = Priority::High;
    req_c.wait_if_busy = true;
    let c = store
        .request_lease_with_reason(&req_c, Some("paper deadline"), t + Duration::seconds(2))
        .unwrap();
    assert!(!c.granted);
    assert!(c.queued);
    assert_eq!(c.queue_position, Some(1));
    let lease_c = c.lease.unwrap();

    // Alice is still ACTIVE
    assert_eq!(
        store.get_lease(&lease_a.lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );
    // Bob is now position #2
    let (bob_pos, _) = store
        .compute_queued_metadata(&lease_b.lease_id, t + Duration::seconds(3))
        .unwrap();
    assert_eq!(bob_pos, Some(2));

    // When Alice releases, Carol (HIGH) promotes first; Bob stays QUEUED
    let (released, promoted) = store
        .release_lease_and_promote(&lease_a.lease_id, t + Duration::seconds(10))
        .unwrap();
    assert!(released);
    assert_eq!(promoted.len(), 1);
    assert_eq!(promoted[0].lease_id, lease_c.lease_id);
    assert_eq!(promoted[0].platform_user, "carol");
    assert_eq!(
        store.get_lease(&lease_b.lease_id).unwrap().unwrap().status,
        LeaseStatus::Queued
    );
}

#[test]
fn auto_selection_avoids_cards_with_upcoming_reservations() {
    let mut store = setup_two_gpu_store();
    let t = now();

    // Bob reserves gpu#0 starting in 30 minutes
    store
        .create_reservation(
            &res_params(
                "bob",
                "node-1",
                &["0"],
                t + Duration::minutes(30),
                t + Duration::hours(2),
            ),
            t,
        )
        .unwrap();

    // Alice auto-requests 1 GPU for 2 hours -> picks clean gpu#1 instead of gpu#0
    let out = store.request_lease(&request("alice"), t).unwrap();
    assert!(out.granted);
    let lease = out.lease.unwrap();
    assert_eq!(lease.resource_ids, vec!["1".to_string()]);
    assert_eq!(lease.expires_at, t + Duration::hours(1));
}

#[test]
fn pinned_request_truncates_to_reservation_start_and_blocks_under_10m_gap() {
    let mut store = setup_two_gpu_store();
    let t = now();

    // Bob reserves gpu#0 starting at t + 45m
    let res_start = t + Duration::minutes(45);
    store
        .create_reservation(
            &res_params("bob", "node-1", &["0"], res_start, t + Duration::hours(3)),
            t,
        )
        .unwrap();

    // Alice pins gpu#0 for 2h at t (45m gap >= 10m) -> truncated to res_start
    let mut req_a = pin("alice", "node-1", &["0"]);
    req_a.duration_secs = 2 * 3600;
    let out_a = store.request_lease(&req_a, t).unwrap();
    assert!(out_a.granted);
    let lease_a = out_a.lease.unwrap();
    assert_eq!(lease_a.expires_at, res_start);
    assert!(out_a.message.contains("truncated"));
    assert!(out_a.next_actions.iter().any(|s| s.contains("bob")));

    // Release Alice and try at t + 40m (only 5m before Bob's reservation < 10m)
    store.release_lease(&lease_a.lease_id).unwrap();
    let t_close = t + Duration::minutes(40);
    store.record_node_heartbeat("node-1", t_close).unwrap();

    // Non-SPOT without wait_if_busy -> rejected
    let out_c = store.request_lease(&pin("carol", "node-1", &["0"]), t_close).unwrap();
    assert!(!out_c.granted);
    assert!(!out_c.queued);
    assert!(out_c.message.contains("reservation"));

    // Non-SPOT with wait_if_busy -> queued
    let mut req_c_wait = pin("carol", "node-1", &["0"]);
    req_c_wait.wait_if_busy = true;
    let out_c_wait = store.request_lease(&req_c_wait, t_close).unwrap();
    assert!(!out_c_wait.granted);
    assert!(out_c_wait.queued);

    // SPOT can still use the 5m gap because reservation activation preempts SPOT
    let mut req_spot = pin("idle-llm", "node-1", &["0"]);
    req_spot.priority = Priority::Spot;
    let out_spot = store.request_lease(&req_spot, t_close).unwrap();
    assert!(out_spot.granted);
}

#[test]
fn renewal_capped_at_other_user_reservation_unless_human_override() {
    let mut store = setup_two_gpu_store();
    let t = now();

    // Alice holds gpu#0 for 1h (expires at t + 1h)
    let a = store.request_lease(&pin("alice", "node-1", &["0"]), t).unwrap();
    let lease_a = a.lease.unwrap();

    // Bob reserves gpu#0 at t + 1h30m
    let res_start = t + Duration::minutes(90);
    store
        .create_reservation(
            &res_params("bob", "node-1", &["0"], res_start, t + Duration::hours(4)),
            t,
        )
        .unwrap();

    // Alice tries to renew +2h via MCP/normal path -> capped at res_start
    let r1 = store
        .renew_lease_detailed(&lease_a.lease_id, 2 * 3600, None, t + Duration::minutes(30))
        .unwrap();
    assert_eq!(r1.lease.expires_at, res_start);
    assert!(r1.next_actions.iter().any(|s| s.contains("bob")));

    // Trying to renew again past res_start via normal path fails
    let r2 = store.renew_lease_detailed(&lease_a.lease_id, 3600, None, t + Duration::minutes(40));
    assert!(r2.is_err());
    assert!(r2.unwrap_err().to_string().contains("reservation"));

    // Web UI human override without reason fails, with reason succeeds
    assert!(store
        .renew_lease_with_options(&lease_a.lease_id, 3600, None, true, t + Duration::minutes(40))
        .is_err());
    let r3 = store
        .renew_lease_with_options(
            &lease_a.lease_id,
            3600,
            Some("checkpoint flush"),
            true,
            t + Duration::minutes(40),
        )
        .unwrap();
    assert_eq!(r3.lease.expires_at, res_start + Duration::hours(1));
}

#[test]
fn reservation_auto_activates_on_spot_and_queues_high_on_overtime_normal() {
    let mut store = setup_two_gpu_store();
    let t = now();

    // gpu#0 held by SPOT (2h so still ACTIVE at res_start); gpu#1 held by Alice NORMAL (2h)
    let mut spot_req = pin("idle-llm", "node-1", &["0"]);
    spot_req.priority = Priority::Spot;
    spot_req.duration_secs = 2 * 3600;
    let spot_lease = store.request_lease(&spot_req, t).unwrap().lease.unwrap();

    let mut alice_req = pin("alice", "node-1", &["1"]);
    alice_req.duration_secs = 2 * 3600;
    let alice_lease = store.request_lease(&alice_req, t).unwrap().lease.unwrap();

    // Bob queues NORMAL for gpu#1
    let mut bob_q = pin("bob", "node-1", &["1"]);
    bob_q.wait_if_busy = true;
    let bob_queued = store.request_lease(&bob_q, t + Duration::seconds(1)).unwrap().lease.unwrap();

    // Dave reserves gpu#0 at t + 1h; Carol reserves gpu#1 at t + 1h
    let res_start = t + Duration::hours(1);
    let res_end = t + Duration::hours(3);
    let res_dave = store
        .create_reservation(&res_params("dave", "node-1", &["0"], res_start, res_end), t)
        .unwrap();
    let res_carol = store
        .create_reservation(&res_params("carol", "node-1", &["1"], res_start, res_end), t)
        .unwrap();

    // Advance time to res_start and tick
    store.record_node_heartbeat("node-1", res_start).unwrap();
    let moved = store.tick(res_start).unwrap();
    assert!(!moved.is_empty());

    // Dave's reservation preempted SPOT and activated immediately
    assert_eq!(
        store.get_lease(&spot_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::Preempted
    );
    let dave_after = store.get_reservation(&res_dave.reservation_id).unwrap().unwrap();
    assert_eq!(dave_after.status, ReservationStatus::Activated);
    let dave_lease = store.get_lease(dave_after.lease_id.as_deref().unwrap()).unwrap().unwrap();
    assert_eq!(dave_lease.status, LeaseStatus::Active);
    assert_eq!(dave_lease.expires_at, res_end);

    // Carol's reservation did NOT kill Alice's NORMAL lease; it became QUEUED with HIGH priority ahead of Bob
    assert_eq!(
        store.get_lease(&alice_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );
    let carol_after = store.get_reservation(&res_carol.reservation_id).unwrap().unwrap();
    assert_eq!(carol_after.status, ReservationStatus::Queued);
    let carol_lease_id = carol_after.lease_id.clone().unwrap();
    let carol_lease = store.get_lease(&carol_lease_id).unwrap().unwrap();
    assert_eq!(carol_lease.status, LeaseStatus::Queued);
    assert_eq!(carol_lease.priority, Priority::High);
    assert_eq!(carol_lease.expires_at, res_end);

    // When Alice releases gpu#1, Carol promotes immediately ahead of Bob and reservation turns Activated
    let t_rel = res_start + Duration::minutes(10);
    store.record_node_heartbeat("node-1", t_rel).unwrap();
    let (_, promoted) = store
        .release_lease_and_promote(&alice_lease.lease_id, t_rel)
        .unwrap();
    assert_eq!(promoted.len(), 1);
    assert_eq!(promoted[0].lease_id, carol_lease_id);
    assert_eq!(
        store.get_reservation(&res_carol.reservation_id).unwrap().unwrap().status,
        ReservationStatus::Activated
    );
    assert_eq!(
        store.get_lease(&bob_queued.lease_id).unwrap().unwrap().status,
        LeaseStatus::Queued
    );
}

#[test]
fn reservation_no_show_auto_releases_when_idle_30m_with_fresh_telemetry() {
    let mut store = setup_two_gpu_store();
    let t = now();

    let res_start = t + Duration::minutes(10);
    let res_end = t + Duration::hours(3);
    let r = store
        .create_reservation(&res_params("bob", "node-1", &["0"], res_start, res_end), t)
        .unwrap();

    // Activate at res_start
    store.record_node_heartbeat("node-1", res_start).unwrap();
    store.tick(res_start).unwrap();
    let r_act = store.get_reservation(&r.reservation_id).unwrap().unwrap();
    assert_eq!(r_act.status, ReservationStatus::Activated);
    let bob_lease_id = r_act.lease_id.clone().unwrap();

    // Carol queues behind Bob (refresh heartbeat so node is online)
    let t5 = res_start + Duration::minutes(5);
    store.record_node_heartbeat("node-1", t5).unwrap();
    let mut carol_q = pin("carol", "node-1", &["0"]);
    carol_q.wait_if_busy = true;
    let carol_lease = store
        .request_lease(&carol_q, t5)
        .unwrap()
        .lease
        .unwrap();

    // Report idle telemetry (< 512 MiB, 0 compute processes)
    store
        .update_resource_telemetry(
            "node-1",
            "gpu",
            "0",
            Some(&ResourceTelemetry {
                mem_used_mib: 120,
                mem_total_mib: 16384,
                gpu_util_pct: 0,
                processes: vec![],
                ..Default::default()
            }),
        )
        .unwrap();

    // At +20m (< 30m): still ACTIVE
    let t20 = res_start + Duration::minutes(20);
    store.record_node_heartbeat("node-1", t20).unwrap();
    store.tick(t20).unwrap();
    assert_eq!(
        store.get_lease(&bob_lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );

    // At +31m (>= 30m) with fresh heartbeat & idle telemetry: auto-released and Carol promoted!
    let t31 = res_start + Duration::minutes(31);
    store.record_node_heartbeat("node-1", t31).unwrap();
    store.tick(t31).unwrap();
    assert_eq!(
        store.get_lease(&bob_lease_id).unwrap().unwrap().status,
        LeaseStatus::Released
    );
    assert_eq!(
        store.get_reservation(&r.reservation_id).unwrap().unwrap().status,
        ReservationStatus::Expired
    );
    assert_eq!(
        store.get_lease(&carol_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );
}

#[test]
fn soft_overrun_toggle_grace_trigger_and_idle_release() {
    let t = now();

    // 1. Enabled: uncontested non-idle lease stays alive past expires_at & grace_ends_at
    let mut store = setup_two_gpu_store();
    store.set_soft_overrun_when_uncontested(true);
    let lease_a = store
        .request_lease(&pin("alice", "node-1", &["0"]), t)
        .unwrap()
        .lease
        .unwrap();
    // Report active compute process so it's not idle
    store
        .update_resource_telemetry(
            "node-1",
            "gpu",
            "0",
            Some(&ResourceTelemetry {
                mem_used_mib: 8192,
                mem_total_mib: 16384,
                gpu_util_pct: 80,
                processes: vec![ResourceProcessView {
                    pid: 42,
                    user: Some("alice".into()),
                    used_mem_mib: 8192,
                    process_name: "python".into(),
                }],
                ..Default::default()
            }),
        )
        .unwrap();

    let t_over = t + Duration::hours(2);
    store.record_node_heartbeat("node-1", t_over).unwrap();
    store.tick(t_over).unwrap();
    assert_eq!(
        store.get_lease(&lease_a.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // When Bob queues for gpu#0 at t_over, Alice immediately switches to 10m GracePeriod
    let mut bob_req = pin("bob", "node-1", &["0"]);
    bob_req.wait_if_busy = true;
    let bob_out = store.request_lease(&bob_req, t_over).unwrap();
    assert!(bob_out.queued);
    let bob_lease = bob_out.lease.unwrap();

    let alice_after_q = store.get_lease(&lease_a.lease_id).unwrap().unwrap();
    assert_eq!(alice_after_q.status, LeaseStatus::GracePeriod);
    assert_eq!(alice_after_q.grace_ends_at, t_over + Duration::minutes(10));

    // After 10m grace, Alice's process exits and Alice is released, promoting Bob
    let t_done = t_over + Duration::minutes(10);
    store.record_node_heartbeat("node-1", t_done).unwrap();
    store
        .update_resource_telemetry(
            "node-1",
            "gpu",
            "0",
            Some(&ResourceTelemetry {
                mem_used_mib: 0,
                mem_total_mib: 16384,
                gpu_util_pct: 0,
                processes: vec![],
                ..Default::default()
            }),
        )
        .unwrap();
    store.tick(t_done).unwrap();
    assert_eq!(
        store.get_lease(&lease_a.lease_id).unwrap().unwrap().status,
        LeaseStatus::Released
    );
    assert_eq!(
        store.get_lease(&bob_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );

    // 2. Soft overrun does NOT protect continuously idle zombie leases (30m continuous idle)
    let lease_idle = store
        .request_lease(&pin("carol", "node-1", &["1"]), t_done)
        .unwrap()
        .lease
        .unwrap();
    store
        .update_resource_telemetry(
            "node-1",
            "gpu",
            "1",
            Some(&ResourceTelemetry {
                mem_used_mib: 50,
                mem_total_mib: 16384,
                gpu_util_pct: 0,
                processes: vec![],
                ..Default::default()
            }),
        )
        .unwrap();
    // First idle tick at +2h records idle_since (not killed on instantaneous snapshot)
    let t_idle_start = t_done + Duration::hours(2);
    store.record_node_heartbeat("node-1", t_idle_start).unwrap();
    store.tick(t_idle_start).unwrap();
    assert_eq!(
        store.get_lease(&lease_idle.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );
    // After 31m continuous idle, soft overrun releases the zombie lease
    let t_idle_exp = t_idle_start + Duration::minutes(31);
    store.record_node_heartbeat("node-1", t_idle_exp).unwrap();
    store.tick(t_idle_exp).unwrap();
    assert_eq!(
        store.get_lease(&lease_idle.lease_id).unwrap().unwrap().status,
        LeaseStatus::Released
    );

    // 3. Disabled (false): strictly reverts to releasing after grace even when uncontested
    let mut strict_store = setup_two_gpu_store();
    strict_store.set_soft_overrun_when_uncontested(false);
    let lease_s = strict_store
        .request_lease(&pin("alice", "node-1", &["0"]), t)
        .unwrap()
        .lease
        .unwrap();
    strict_store.record_node_heartbeat("node-1", t_over).unwrap();
    strict_store.tick(t_over).unwrap();
    assert_eq!(
        strict_store.get_lease(&lease_s.lease_id).unwrap().unwrap().status,
        LeaseStatus::Released
    );
}

#[tokio::test]
async fn high_self_service_quota_max_hours_reason_and_admin_exemption() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t = Utc::now();
    store.set_policy(SchedulerPolicy {
        soft_overrun_when_uncontested: true,
        high_self_service_weekly_quota: 2,
        high_self_service_max_hours: 6.0,
    });
    store.upsert_user("alice", "tok-alice", false, 4, None, t).unwrap();
    store.upsert_user("admin", "tok-admin", true, 4, None, t).unwrap();
    store.upsert_resource(&resource("node-1", "gpu", "0", "sw0")).unwrap();
    store.record_node_heartbeat("node-1", t).unwrap();

    let app = build_router(AppState::new(store));

    // Missing reason -> 400
    let no_reason = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"priority":"high","hours":2.0,"task_name":"urgent"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(no_reason.status(), StatusCode::BAD_REQUEST);

    // Hours > 6.0 -> 400
    let too_long = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"priority":"high","hours":8.0,"reason":"deadline","task_name":"urgent"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_long.status(), StatusCode::BAD_REQUEST);

    // 1st self-service HIGH succeeds & priority_reason appears in overview
    let ok1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"priority":"high","hours":2.0,"reason":"rebuttal run #1","task_name":"urgent-1"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok1.status(), StatusCode::OK);
    let ok1_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ok1.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    assert_eq!(ok1_json["granted"], true);
    let id1 = ok1_json["lease"]["lease_id"].as_str().unwrap().to_string();

    let ov = app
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
    let ov_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ov.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    assert_eq!(ov_json["active_leases"][0]["priority_reason"], "rebuttal run #1");

    // Release 1st, take 2nd self-service HIGH (quota 2/2)
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/leases/{id1}/release"))
                .header("Authorization", "Bearer tok-alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let ok2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"priority":"high","hours":2.0,"reason":"rebuttal run #2","task_name":"urgent-2"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok2.status(), StatusCode::OK);
    let ok2_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ok2.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    let id2 = ok2_json["lease"]["lease_id"].as_str().unwrap().to_string();
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/leases/{id2}/release"))
                .header("Authorization", "Bearer tok-alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    // 3rd self-service HIGH within 7 days -> 403 quota reached
    let over_quota = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"priority":"high","hours":1.0,"reason":"rebuttal run #3","task_name":"urgent-3"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(over_quota.status(), StatusCode::FORBIDDEN);

    // Admin is exempt from quota, max_hours, and mandatory reason
    let admin_ok = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-admin")
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"priority":"high","hours":12.0,"task_name":"admin-job"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_ok.status(), StatusCode::OK);
    let admin_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(admin_ok.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    assert_eq!(admin_json["granted"], true);
    assert_eq!(admin_json["lease"]["priority"], "HIGH");
}

#[tokio::test]
async fn rest_and_mcp_reservations_end_to_end() {
    let store = LeaseStore::open_in_memory().unwrap();
    let t = Utc::now();
    store.upsert_user("alice", "tok-alice", false, 4, None, t).unwrap();
    store.upsert_user("bob", "tok-bob", false, 4, None, t).unwrap();
    store.upsert_resource(&resource("node-1", "gpu", "0", "sw0")).unwrap();
    store.record_node_heartbeat("node-1", t).unwrap();

    let app = build_router(AppState::new(store));

    // 1. REST POST /api/reservations
    let start_iso = (t + Duration::hours(2)).to_rfc3339();
    let create_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/reservations")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "node": "node-1",
                        "kind": "gpu",
                        "resource_ids": ["0"],
                        "start_at": start_iso,
                        "hours": 2.0,
                        "task_name": "rest-res",
                        "reason": "weekly demo"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::OK);
    let create_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(create_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let res_id = create_json["reservation"]["reservation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. REST GET /api/reservations & /api/overview include reservation
    let list_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/reservations")
                .header("Authorization", "Bearer tok-bob")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(list_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(list_json["reservations"].as_array().unwrap().len(), 1);

    let ov_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/overview")
                .header("Authorization", "Bearer tok-bob")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ov_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ov_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(ov_json["reservations"].as_array().unwrap().len(), 1);
    assert_eq!(
        ov_json["nodes"][0]["resources"][0]["upcoming_reservations"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // 3. Bob cannot cancel Alice's reservation (403); Alice can (200)
    let bob_del = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/reservations/{res_id}"))
                .header("Authorization", "Bearer tok-bob")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bob_del.status(), StatusCode::FORBIDDEN);

    let alice_del = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/reservations/{res_id}"))
                .header("Authorization", "Bearer tok-alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(alice_del.status(), StatusCode::OK);

    // 4. MCP resource_reserve -> resource_overview -> resource_cancel_reservation
    let mcp_start = (t + Duration::hours(5)).to_rfc3339();
    let mcp_reserve = app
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
                        "id": 10,
                        "method": "tools/call",
                        "params": {
                            "name": "resource_reserve",
                            "arguments": {
                                "node": "node-1",
                                "resource_ids": ["0"],
                                "start_at": mcp_start,
                                "hours": 1.5,
                                "task_name": "mcp-res"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mcp_reserve.status(), StatusCode::OK);
    let mcp_res_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_reserve.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let inner_text = mcp_res_json["result"]["content"][0]["text"].as_str().unwrap();
    let inner: Value = serde_json::from_str(inner_text).unwrap();
    assert_eq!(inner["reserved"], true);
    let mcp_res_id = inner["reservation"]["reservation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // MCP resource_overview shows reservations
    let mcp_ov = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 11,
                        "method": "tools/call",
                        "params": { "name": "resource_overview", "arguments": {} }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let mcp_ov_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_ov.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let ov_text = mcp_ov_json["result"]["content"][0]["text"].as_str().unwrap();
    let ov_inner: Value = serde_json::from_str(ov_text).unwrap();
    assert_eq!(ov_inner["reservations"].as_array().unwrap().len(), 1);

    // MCP resource_cancel_reservation
    let mcp_cancel = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", "Bearer tok-bob")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 12,
                        "method": "tools/call",
                        "params": {
                            "name": "resource_cancel_reservation",
                            "arguments": { "reservation_id": mcp_res_id }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let mcp_cancel_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_cancel.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let cancel_text = mcp_cancel_json["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let cancel_inner: Value = serde_json::from_str(cancel_text).unwrap();
    assert_eq!(cancel_inner["cancelled"], true);
}

#[tokio::test]
async fn multi_high_contention_returns_clear_warning_over_rest_and_mcp() {
    let store = LeaseStore::open_in_memory().unwrap();
    let t = Utc::now();
    store.upsert_user("alice", "tok-alice", false, 4, None, t).unwrap();
    store.upsert_user("bob", "tok-bob", false, 4, None, t).unwrap();
    store.upsert_user("carol", "tok-carol", false, 4, None, t).unwrap();
    store.upsert_resource(&resource("node-1", "gpu", "0", "sw0")).unwrap();
    store.record_node_heartbeat("node-1", t).unwrap();

    let app = build_router(AppState::new(store));

    // 1. Alice holds active HIGH on node-1 gpu#0
    let a_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-alice")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "preferred_node": "node-1",
                        "resource_ids": ["0"],
                        "hours": 2.0,
                        "priority": "high",
                        "task_name": "rebuttal",
                        "reason": "ToN rebuttal"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(a_resp.status(), StatusCode::OK);
    let a_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(a_resp.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    assert_eq!(a_json["granted"], true);
    assert!(a_json.get("high_contention_warning").is_none());

    // 2. Bob queues HIGH on the same GPU via REST -> receives clear contention warning
    let b_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-bob")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "preferred_node": "node-1",
                        "resource_ids": ["0"],
                        "hours": 2.0,
                        "priority": "high",
                        "wait_if_busy": true,
                        "task_name": "demo",
                        "reason": "group demo"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(b_resp.status(), StatusCode::OK);
    let b_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(b_resp.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    assert_eq!(b_json["queued"], true);
    let b_warn = b_json["high_contention_warning"].as_str().unwrap();
    assert!(b_warn.contains("alice"));
    assert!(b_warn.contains("ToN rebuttal"));
    assert!(b_json["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v.as_str().is_some_and(|s| s.contains("ToN rebuttal"))));

    // 3. Carol queues HIGH on the same GPU via MCP -> sees both Alice and Bob in warning
    let c_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Authorization", "Bearer tok-carol")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 21,
                        "method": "tools/call",
                        "params": {
                            "name": "resource_request",
                            "arguments": {
                                "preferred_node": "node-1",
                                "resource_ids": ["0"],
                                "hours": 1.0,
                                "priority": "high",
                                "wait_if_busy": true,
                                "task_name": "camera-ready",
                                "reason": "camera ready"
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(c_resp.status(), StatusCode::OK);
    let c_env: Value = serde_json::from_slice(
        &axum::body::to_bytes(c_resp.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    let c_inner: Value =
        serde_json::from_str(c_env["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let c_warn = c_inner["high_contention_warning"].as_str().unwrap();
    assert!(c_warn.contains("alice"));
    assert!(c_warn.contains("ToN rebuttal"));
    assert!(c_warn.contains("bob"));
    assert!(c_warn.contains("group demo"));
}

#[tokio::test]
async fn self_service_high_anti_spam_max_one_active_and_exemptions() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t = Utc::now();
    store.set_policy(SchedulerPolicy {
        soft_overrun_when_uncontested: true,
        high_self_service_weekly_quota: 2,
        high_self_service_max_hours: 6.0,
    });
    store.upsert_user("alice", "tok-alice", false, 4, None, t).unwrap();
    store.upsert_user("bob", "tok-bob", false, 4, None, t).unwrap();
    store.upsert_user("admin", "tok-admin", true, 4, None, t).unwrap();
    store.upsert_resource(&resource("node-1", "gpu", "0", "sw0")).unwrap();
    store.upsert_resource(&resource("node-1", "gpu", "1", "sw0")).unwrap();
    store.record_node_heartbeat("node-1", t).unwrap();

    // Activate a reservation-spawned HIGH lease for Bob on gpu#1
    let res = store
        .create_reservation(
            &res_params(
                "bob",
                "node-1",
                &["1"],
                t,
                t + Duration::hours(2),
            ),
            t - Duration::minutes(10),
        )
        .unwrap();
    store.tick(t).unwrap();
    assert_eq!(
        store.get_reservation(&res.reservation_id).unwrap().unwrap().status,
        ReservationStatus::Activated
    );

    let app = build_router(AppState::new(store));

    // Bob's reservation-spawned HIGH does NOT block Bob from submitting 1 self-service HIGH on gpu#0
    let bob_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-bob")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "preferred_node": "node-1",
                        "resource_ids": ["0"],
                        "hours": 1.0,
                        "priority": "high",
                        "reason": "urgent eval"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bob_ok.status(), StatusCode::OK);
    let bob_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(bob_ok.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    let bob_self_id = bob_json["lease"]["lease_id"].as_str().unwrap().to_string();

    // Bob cannot spam a 2nd concurrent self-service HIGH while his 1st is still active
    let bob_spam = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-bob")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "preferred_node": "node-1",
                        "resource_ids": ["0"],
                        "hours": 1.0,
                        "priority": "high",
                        "wait_if_busy": true,
                        "reason": "spam second"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bob_spam.status(), StatusCode::FORBIDDEN);
    let spam_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(bob_spam.into_body(), 1024 * 1024).await.unwrap(),
    )
    .unwrap();
    assert!(spam_json["error"].as_str().unwrap().contains(&bob_self_id));

    // After releasing the 1st self-service HIGH, Bob can submit his 2nd
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/leases/{bob_self_id}/release"))
                .header("Authorization", "Bearer tok-bob")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let bob_ok2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/leases/request")
                .header("Authorization", "Bearer tok-bob")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "preferred_node": "node-1",
                        "resource_ids": ["0"],
                        "hours": 1.0,
                        "priority": "high",
                        "reason": "second run after release"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bob_ok2.status(), StatusCode::OK);

    // Admin is exempt from the 1-concurrent self-service HIGH limit (can queue multiple HIGHs)
    for i in 1..=2 {
        let adm = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/leases/request")
                    .header("Authorization", "Bearer tok-admin")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({
                            "preferred_node": "node-1",
                            "resource_ids": ["0"],
                            "hours": 1.0,
                            "priority": "high",
                            "wait_if_busy": true,
                            "task_name": format!("admin-high-{i}")
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(adm.status(), StatusCode::OK);
    }
}

#[test]
fn reservation_with_prior_activity_is_never_killed_by_no_show_on_script_switch() {
    let store = setup_two_gpu_store();
    let t = now();

    let res_start = t + Duration::minutes(10);
    let res_end = t + Duration::hours(4);
    let r = store
        .create_reservation(&res_params("bob", "node-1", &["0"], res_start, res_end), t)
        .unwrap();

    // Activate at res_start
    store.record_node_heartbeat("node-1", res_start).unwrap();
    store.tick(res_start).unwrap();
    let r_act = store.get_reservation(&r.reservation_id).unwrap().unwrap();
    assert_eq!(r_act.status, ReservationStatus::Activated);
    let bob_lease_id = r_act.lease_id.unwrap();

    // At +5m: Bob runs a training process -> marks had_gpu_activity = 1
    let t5 = res_start + Duration::minutes(5);
    store.record_node_heartbeat("node-1", t5).unwrap();
    store
        .update_resource_telemetry(
            "node-1",
            "gpu",
            "0",
            Some(&ResourceTelemetry {
                mem_used_mib: 6144,
                mem_total_mib: 16384,
                gpu_util_pct: 70,
                processes: vec![ResourceProcessView {
                    pid: 101,
                    user: Some("bob".into()),
                    used_mem_mib: 6144,
                    process_name: "python".into(),
                }],
                ..Default::default()
            }),
        )
        .unwrap();
    store.tick(t5).unwrap();

    // At +35m: script switches stage -> momentarily 0 processes & 50 MiB VRAM
    let t35 = res_start + Duration::minutes(35);
    store.record_node_heartbeat("node-1", t35).unwrap();
    store
        .update_resource_telemetry(
            "node-1",
            "gpu",
            "0",
            Some(&ResourceTelemetry {
                mem_used_mib: 50,
                mem_total_mib: 16384,
                gpu_util_pct: 0,
                processes: vec![],
                ..Default::default()
            }),
        )
        .unwrap();
    store.tick(t35).unwrap();

    // Must NOT be falsely killed by no-show!
    assert_eq!(
        store.get_lease(&bob_lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );
    assert_eq!(
        store.get_reservation(&r.reservation_id).unwrap().unwrap().status,
        ReservationStatus::Activated
    );

    // Even at +70m (still before end_at), no-show must never trigger once activity occurred
    let t70 = res_start + Duration::minutes(70);
    store.record_node_heartbeat("node-1", t70).unwrap();
    store.tick(t70).unwrap();
    assert_eq!(
        store.get_lease(&bob_lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );
}

#[test]
fn soft_overrun_requires_continuous_30m_idle_and_resets_on_activity() {
    let mut store = setup_two_gpu_store();
    store.set_soft_overrun_when_uncontested(true);
    let t = now();

    let lease = store
        .request_lease(&pin("alice", "node-1", &["0"]), t)
        .unwrap()
        .lease
        .unwrap();

    let active_tel = ResourceTelemetry {
        mem_used_mib: 4096,
        mem_total_mib: 16384,
        gpu_util_pct: 60,
        processes: vec![ResourceProcessView {
            pid: 77,
            user: Some("alice".into()),
            used_mem_mib: 4096,
            process_name: "python".into(),
        }],
        ..Default::default()
    };
    let idle_tel = ResourceTelemetry {
        mem_used_mib: 40,
        mem_total_mib: 16384,
        gpu_util_pct: 0,
        processes: vec![],
        ..Default::default()
    };

    // Enter soft overrun at +2h while active
    let t2h = t + Duration::hours(2);
    store.record_node_heartbeat("node-1", t2h).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&active_tel))
        .unwrap();
    store.tick(t2h).unwrap();
    assert_eq!(
        store.get_lease(&lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // Script switch at +2h05m -> 0 procs (starts idle_since = t2h + 5m), NOT killed
    let t_sw = t2h + Duration::minutes(5);
    store.record_node_heartbeat("node-1", t_sw).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&idle_tel))
        .unwrap();
    store.tick(t_sw).unwrap();
    assert_eq!(
        store.get_lease(&lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // Still idle at +2h15m (10m < 30m) -> NOT killed
    let t_10m = t_sw + Duration::minutes(10);
    store.record_node_heartbeat("node-1", t_10m).unwrap();
    store.tick(t_10m).unwrap();
    assert_eq!(
        store.get_lease(&lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // Activity resumes at +2h20m -> resets idle_since to NULL
    let t_resume = t_sw + Duration::minutes(15);
    store.record_node_heartbeat("node-1", t_resume).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&active_tel))
        .unwrap();
    store.tick(t_resume).unwrap();
    assert_eq!(
        store.get_lease(&lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // Goes idle again at +2h40m -> new idle_since = t_idle2
    let t_idle2 = t_resume + Duration::minutes(20);
    store.record_node_heartbeat("node-1", t_idle2).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&idle_tel))
        .unwrap();
    store.tick(t_idle2).unwrap();
    assert_eq!(
        store.get_lease(&lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // +20m after reset (< 30m) -> still alive (proves timer reset worked!)
    let t_20m = t_idle2 + Duration::minutes(20);
    store.record_node_heartbeat("node-1", t_20m).unwrap();
    store.tick(t_20m).unwrap();
    assert_eq!(
        store.get_lease(&lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // +31m continuous idle -> released!
    let t_31m = t_idle2 + Duration::minutes(31);
    store.record_node_heartbeat("node-1", t_31m).unwrap();
    store.tick(t_31m).unwrap();
    assert_eq!(
        store.get_lease(&lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::Released
    );
}

#[test]
fn soft_overrun_rolls_grace_deadline_and_reconcile_never_evicts_until_grace_expires() {
    use gpu_lease::nvidia::GpuProcess;
    use gpu_lease::reconcile::{plan_gpu_evictions_with_ownership, ProcessOwnership};
    use std::collections::BTreeSet;

    let mut store = setup_two_gpu_store();
    store.set_soft_overrun_when_uncontested(true);
    let t = now();

    let lease = store
        .request_lease(&pin("alice", "node-1", &["0"]), t)
        .unwrap()
        .lease
        .unwrap();
    let orig_expires = lease.expires_at;

    // Report active process so it's not idle
    store
        .update_resource_telemetry(
            "node-1",
            "gpu",
            "0",
            Some(&ResourceTelemetry {
                mem_used_mib: 4096,
                mem_total_mib: 16384,
                gpu_util_pct: 50,
                processes: vec![ResourceProcessView {
                    pid: 500,
                    user: Some("alice".into()),
                    used_mem_mib: 4096,
                    process_name: "python".into(),
                }],
                ..Default::default()
            }),
        )
        .unwrap();

    // Advance 2 hours past original expires_at & grace_ends_at
    let t_over = t + Duration::hours(2);
    store.record_node_heartbeat("node-1", t_over).unwrap();
    store.tick(t_over).unwrap();

    let soft_lease = store.get_lease(&lease.lease_id).unwrap().unwrap();
    assert_eq!(soft_lease.status, LeaseStatus::ExpiringSoon);
    // expires_at remains unchanged so UI/API know it's in soft overrun
    assert_eq!(soft_lease.expires_at, orig_expires);
    // grace_ends_at rolled forward into the future (compatible with older agents)
    assert!(soft_lease.grace_ends_at > t_over);
    assert_eq!(soft_lease.grace_ends_at, t_over + Duration::minutes(10));

    let procs = vec![
        GpuProcess {
            gpu_id: "0".into(),
            pid: 500,
            used_mem_mib: 4096,
        },
        GpuProcess {
            gpu_id: "0".into(),
            pid: 501,
            used_mem_mib: 2048,
        },
    ];
    let exempt = BTreeSet::new();
    let plan = plan_gpu_evictions_with_ownership(
        "node-1",
        &[soft_lease.clone()],
        &procs,
        t_over,
        &exempt,
        |u, _| u.to_string(),
        |u| (u == "alice").then_some(1001),
        |pid| match pid {
            500 => Some(ProcessOwnership::HostUid(1001)),
            501 => Some(ProcessOwnership::DockerOwned {
                owner_user: "alice".into(),
                container_id: "ctr-alice".into(),
            }),
            _ => None,
        },
    );
    assert!(plan.pids.is_empty());
    assert!(plan.docker_containers.is_empty());

    // Even if reconcile saw ExpiringSoon with now >= grace_ends_at, it still protects Active/ExpiringSoon
    let plan_past_grace = plan_gpu_evictions_with_ownership(
        "node-1",
        &[soft_lease],
        &procs,
        t_over + Duration::hours(1),
        &exempt,
        |u, _| u.to_string(),
        |u| (u == "alice").then_some(1001),
        |pid| match pid {
            500 => Some(ProcessOwnership::HostUid(1001)),
            501 => Some(ProcessOwnership::DockerOwned {
                owner_user: "alice".into(),
                container_id: "ctr-alice".into(),
            }),
            _ => None,
        },
    );
    assert!(plan_past_grace.pids.is_empty());
    assert!(plan_past_grace.docker_containers.is_empty());

    // Once Bob queues, Alice enters GracePeriod and is evicted after 10 minutes
    let mut bob_q = pin("bob", "node-1", &["0"]);
    bob_q.wait_if_busy = true;
    store.request_lease(&bob_q, t_over).unwrap();
    let alice_grace = store.get_lease(&lease.lease_id).unwrap().unwrap();
    assert_eq!(alice_grace.status, LeaseStatus::GracePeriod);

    let plan_after_grace = plan_gpu_evictions_with_ownership(
        "node-1",
        &[alice_grace],
        &procs,
        t_over + Duration::minutes(10),
        &exempt,
        |u, _| u.to_string(),
        |u| (u == "alice").then_some(1001),
        |pid| match pid {
            500 => Some(ProcessOwnership::HostUid(1001)),
            501 => Some(ProcessOwnership::DockerOwned {
                owner_user: "alice".into(),
                container_id: "ctr-alice".into(),
            }),
            _ => None,
        },
    );
    assert_eq!(plan_after_grace.pids, vec![500]);
    assert_eq!(plan_after_grace.docker_containers, vec!["ctr-alice"]);
}

#[test]
fn reconcile_unconditionally_protects_pid_when_ownership_is_none_on_unheld_gpu() {
    use gpu_lease::nvidia::GpuProcess;
    use gpu_lease::reconcile::{plan_gpu_evictions_with_ownership, ProcessOwnership};
    use std::collections::BTreeSet;

    let procs = vec![
        GpuProcess {
            gpu_id: "0".into(),
            pid: 9001, // ownership lookup returns None (/proc race or docker hiccup)
            used_mem_mib: 1024,
        },
        GpuProcess {
            gpu_id: "0".into(),
            pid: 9002, // known non-exempt host UID on unheld GPU -> evicted
            used_mem_mib: 1024,
        },
    ];
    let exempt = BTreeSet::new();
    let plan = plan_gpu_evictions_with_ownership(
        "node-1",
        &[],
        &procs,
        now(),
        &exempt,
        |u, _| u.to_string(),
        |_| None,
        |pid| match pid {
            9001 => None,
            9002 => Some(ProcessOwnership::HostUid(1002)),
            _ => None,
        },
    );
    assert_eq!(plan.pids, vec![9002]);
    assert!(plan.docker_containers.is_empty());
}

#[test]
fn queued_promotion_enforces_imminent_reservation_guard_and_truncation() {
    let mut store = setup_two_gpu_store();
    let t = now();

    // Case A: pinned queued request must NOT promote when an upcoming reservation is < 10 min away
    let mut alice_req = pin("alice", "node-1", &["0"]);
    alice_req.duration_secs = 2 * 3600;
    let alice_lease = store.request_lease(&alice_req, t).unwrap().lease.unwrap();

    let mut carol_q = pin("carol", "node-1", &["0"]);
    carol_q.duration_secs = 2 * 3600;
    carol_q.wait_if_busy = true;
    let carol_queued = store
        .request_lease(&carol_q, t + Duration::seconds(1))
        .unwrap()
        .lease
        .unwrap();
    assert_eq!(carol_queued.status, LeaseStatus::Queued);

    // Bob reserves gpu#0 starting at t + 25m
    let bob_start = t + Duration::minutes(25);
    store
        .create_reservation(
            &res_params("bob", "node-1", &["0"], bob_start, t + Duration::hours(2)),
            t,
        )
        .unwrap();

    // Alice releases at t + 20m (only 5m before Bob's reservation < 10m) -> Carol stays QUEUED
    let t_rel = t + Duration::minutes(20);
    store.record_node_heartbeat("node-1", t_rel).unwrap();
    let (released, promoted) = store
        .release_lease_and_promote(&alice_lease.lease_id, t_rel)
        .unwrap();
    assert!(released);
    assert!(promoted.is_empty());
    assert_eq!(
        store.get_lease(&carol_queued.lease_id).unwrap().unwrap().status,
        LeaseStatus::Queued
    );

    // Case B: pinned queued request with >= 10m gap promotes with expires_at truncated to reservation start_at
    let mut dave_req = pin("dave", "node-1", &["1"]);
    dave_req.duration_secs = 2 * 3600;
    let dave_lease = store.request_lease(&dave_req, t).unwrap().lease.unwrap();

    let mut eve_q = pin("eve", "node-1", &["1"]);
    eve_q.duration_secs = 2 * 3600;
    eve_q.wait_if_busy = true;
    let eve_queued = store
        .request_lease(&eve_q, t + Duration::seconds(1))
        .unwrap()
        .lease
        .unwrap();

    // Frank reserves gpu#1 starting at t + 50m
    let frank_start = t + Duration::minutes(50);
    store
        .create_reservation(
            &res_params("frank", "node-1", &["1"], frank_start, t + Duration::hours(3)),
            t,
        )
        .unwrap();

    // Dave releases at t + 20m (30m gap >= 10m) -> Eve promotes and is truncated to frank_start
    let (released_d, promoted_d) = store
        .release_lease_and_promote(&dave_lease.lease_id, t_rel)
        .unwrap();
    assert!(released_d);
    assert_eq!(promoted_d.len(), 1);
    assert_eq!(promoted_d[0].lease_id, eve_queued.lease_id);
    assert_eq!(promoted_d[0].expires_at, frank_start);
}

#[test]
fn queued_floating_promotion_prefers_card_without_reservation_conflict() {
    let mut store = setup_two_gpu_store();
    let t = now();

    // Occupy both gpu#0 and gpu#1
    let l0 = store
        .request_lease(&pin("alice", "node-1", &["0"]), t)
        .unwrap()
        .lease
        .unwrap();
    let l1 = store
        .request_lease(&pin("bob", "node-1", &["1"]), t)
        .unwrap()
        .lease
        .unwrap();

    // Carol queues floating (count = 1, 2h)
    let mut carol_q = request("carol");
    carol_q.duration_secs = 2 * 3600;
    carol_q.wait_if_busy = true;
    let carol_queued = store
        .request_lease(&carol_q, t + Duration::seconds(1))
        .unwrap()
        .lease
        .unwrap();
    assert_eq!(carol_queued.status, LeaseStatus::Queued);

    // Dave reserves gpu#0 starting at t + 40m
    store
        .create_reservation(
            &res_params(
                "dave",
                "node-1",
                &["0"],
                t + Duration::minutes(40),
                t + Duration::hours(3),
            ),
            t,
        )
        .unwrap();

    // Release both cards, then promote at t + 10m: Carol must pick clean gpu#1 with full 2h duration
    store.release_lease(&l0.lease_id).unwrap();
    store.release_lease(&l1.lease_id).unwrap();
    let t_promo = t + Duration::minutes(10);
    store.record_node_heartbeat("node-1", t_promo).unwrap();
    let promoted = store.promote_wait_queue(t_promo).unwrap();
    assert_eq!(promoted.len(), 1);
    assert_eq!(promoted[0].lease_id, carol_queued.lease_id);
    assert_eq!(promoted[0].resource_ids, vec!["1".to_string()]);
    assert_eq!(promoted[0].expires_at, t_promo + Duration::hours(2));
}

#[test]
fn queued_reservation_promotion_caps_expires_at_res_end_and_skips_expired() {
    let mut store = setup_two_gpu_store();
    let t = now();

    // gpu#0: Alice holds 2h; Bob reserves [t+30m, t+90m] (1h)
    let mut a0_req = pin("alice", "node-1", &["0"]);
    a0_req.duration_secs = 2 * 3600;
    let a0 = store.request_lease(&a0_req, t).unwrap().lease.unwrap();

    let res_start = t + Duration::minutes(30);
    let res_end = t + Duration::minutes(90);
    let res_bob = store
        .create_reservation(&res_params("bob", "node-1", &["0"], res_start, res_end), t)
        .unwrap();

    // gpu#1: Dave holds 2h; Carol reserves [t+30m, t+90m] (1h)
    let mut d1_req = pin("dave", "node-1", &["1"]);
    d1_req.duration_secs = 2 * 3600;
    let d1 = store.request_lease(&d1_req, t).unwrap().lease.unwrap();
    let res_carol = store
        .create_reservation(&res_params("carol", "node-1", &["1"], res_start, res_end), t)
        .unwrap();

    // At res_start, both reservations become QUEUED (blocked by normal holders)
    store.record_node_heartbeat("node-1", res_start).unwrap();
    store.tick(res_start).unwrap();
    let bob_q_id = store
        .get_reservation(&res_bob.reservation_id)
        .unwrap()
        .unwrap()
        .lease_id
        .unwrap();
    let carol_q_id = store
        .get_reservation(&res_carol.reservation_id)
        .unwrap()
        .unwrap()
        .lease_id
        .unwrap();

    // At t + 50m (20m into Bob's window), Alice releases gpu#0 -> Bob promotes capped at res_end (t + 90m)
    let t_bob_rel = t + Duration::minutes(50);
    store.record_node_heartbeat("node-1", t_bob_rel).unwrap();
    let (_, promoted_bob) = store
        .release_lease_and_promote(&a0.lease_id, t_bob_rel)
        .unwrap();
    assert_eq!(promoted_bob.len(), 1);
    assert_eq!(promoted_bob[0].lease_id, bob_q_id);
    assert_eq!(promoted_bob[0].expires_at, res_end);

    // Dave does a contested renew on gpu#1, shifting Carol's queued lease expires_at past res_end
    store
        .renew_lease_detailed(&d1.lease_id, 3600, Some("finishing"), t_bob_rel)
        .unwrap();
    let carol_shifted = store.get_lease(&carol_q_id).unwrap().unwrap();
    assert!(carol_shifted.expires_at > res_end);

    // At t + 95m (> res_end), Dave releases gpu#1 -> Carol's expired reservation must NOT promote
    let t_after_end = res_end + Duration::minutes(5);
    store.record_node_heartbeat("node-1", t_after_end).unwrap();
    let (_, promoted_carol) = store
        .release_lease_and_promote(&d1.lease_id, t_after_end)
        .unwrap();
    assert!(promoted_carol.is_empty());
    assert_eq!(
        store.get_lease(&carol_q_id).unwrap().unwrap().status,
        LeaseStatus::Released
    );
    assert_eq!(
        store
            .get_reservation(&res_carol.reservation_id)
            .unwrap()
            .unwrap()
            .status,
        ReservationStatus::Expired
    );
}

#[test]
fn create_reservation_rejects_backdated_or_imminent_start_and_blocks_live_overlaps() {
    let mut store = setup_two_gpu_store();
    let t = now();

    // Reject backdated, immediate, and < 10m lead-time start_at
    assert!(store
        .create_reservation(
            &res_params(
                "alice",
                "node-1",
                &["0"],
                t - Duration::seconds(5),
                t + Duration::hours(1),
            ),
            t,
        )
        .is_err());
    assert!(store
        .create_reservation(
            &res_params("alice", "node-1", &["0"], t, t + Duration::hours(1)),
            t,
        )
        .is_err());
    assert!(store
        .create_reservation(
            &res_params(
                "alice",
                "node-1",
                &["0"],
                t + Duration::minutes(5),
                t + Duration::hours(1),
            ),
            t,
        )
        .is_err());

    // Exact 10m boundary succeeds
    let res_start = t + Duration::minutes(10);
    let res_end = t + Duration::hours(2);
    let r_bob = store
        .create_reservation(&res_params("bob", "node-1", &["0"], res_start, res_end), t)
        .unwrap();

    // Activate Bob's reservation on gpu#0 at res_start
    store.record_node_heartbeat("node-1", res_start).unwrap();
    store.tick(res_start).unwrap();
    let r_bob_act = store
        .get_reservation(&r_bob.reservation_id)
        .unwrap()
        .unwrap();
    assert_eq!(r_bob_act.status, ReservationStatus::Activated);
    let bob_lease_id = r_bob_act.lease_id.clone().unwrap();

    // Overlapping reservation against live ACTIVATED reservation is rejected
    let t_mid = res_start + Duration::minutes(5);
    let err_act = store
        .create_reservation(
            &res_params(
                "carol",
                "node-1",
                &["0"],
                t_mid + Duration::minutes(15),
                res_end + Duration::hours(1),
            ),
            t_mid,
        )
        .unwrap_err();
    assert!(err_act.to_string().contains("overlaps"), "{err_act}");

    // Early manual release of Bob's activated lease frees the slot for Carol
    assert!(store.release_lease(&bob_lease_id).unwrap());
    let r_carol = store
        .create_reservation(
            &res_params(
                "carol",
                "node-1",
                &["0"],
                t_mid + Duration::minutes(15),
                res_end + Duration::hours(1),
            ),
            t_mid,
        )
        .unwrap();
    assert_eq!(r_carol.status, ReservationStatus::Scheduled);

    // QUEUED reservation also blocks overlapping bookings
    store.record_node_heartbeat("node-1", t_mid).unwrap();
    let mut a1_req = pin("alice", "node-1", &["1"]);
    a1_req.duration_secs = 2 * 3600;
    let a1_out = store.request_lease(&a1_req, t_mid).unwrap();
    assert!(a1_out.granted);
    let dave_start = t_mid + Duration::minutes(10);
    let dave_end = t_mid + Duration::hours(2);
    let r_dave = store
        .create_reservation(&res_params("dave", "node-1", &["1"], dave_start, dave_end), t_mid)
        .unwrap();
    store.record_node_heartbeat("node-1", dave_start).unwrap();
    store.tick(dave_start).unwrap();
    assert_eq!(
        store
            .get_reservation(&r_dave.reservation_id)
            .unwrap()
            .unwrap()
            .status,
        ReservationStatus::Queued
    );
    let err_q = store
        .create_reservation(
            &res_params(
                "eve",
                "node-1",
                &["1"],
                dave_start + Duration::minutes(15),
                dave_end + Duration::hours(1),
            ),
            dave_start + Duration::minutes(1),
        )
        .unwrap_err();
    assert!(err_q.to_string().contains("overlaps"), "{err_q}");
}

mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use chrono::{Duration, Utc};
use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::model::{
    CreateReservationParams, LeaseStatus, Priority, RequestParams, ResourceTelemetry, ShareMode,
};
use gpu_lease::policy::{PolicyConfig, PolicyManager};
use gpu_lease::store::{LeaseStore, SchedulerPolicy};
use serde_json::Value;
use tower::ServiceExt;

fn temp_policy_path(tag: &str) -> PathBuf {
    let nanos = Utc::now().timestamp_nanos_opt().unwrap_or(0);
    std::env::temp_dir().join(format!(
        "gpu_lease_policy_test_{}_{}_{}.toml",
        tag,
        std::process::id(),
        nanos
    ))
}

fn pin_req(user: &str, node: &str, rid: &str, duration_secs: i64, priority: Priority) -> RequestParams {
    RequestParams {
        platform_user: user.into(),
        kind: "gpu".into(),
        count: 1,
        duration_secs,
        priority,
        task_name: "policy-test".into(),
        label_selector: BTreeMap::new(),
        preferred_node: Some(node.into()),
        resource_ids: Some(vec![rid.into()]),
        share_mode: ShareMode::Exclusive,
        vram_gb: None,
        idempotency_key: None,
        wait_if_busy: false,
        queue_ttl_secs: None,
    }
}

fn idle_telemetry() -> ResourceTelemetry {
    ResourceTelemetry {
        gpu_util_pct: 0,
        mem_used_mib: 0,
        mem_total_mib: 24576,
        processes: vec![],
        ..Default::default()
    }
}

fn busy_telemetry() -> ResourceTelemetry {
    ResourceTelemetry {
        gpu_util_pct: 90,
        mem_used_mib: 12000,
        mem_total_mib: 24576,
        processes: vec![],
        ..Default::default()
    }
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: Option<&str>,
) -> Response {
    let mut req = Request::builder().method(method).uri(path);
    if let Some(auth) = auth {
        req = req.header(header::AUTHORIZATION, auth);
    }
    if body.is_some() {
        req = req.header(header::CONTENT_TYPE, "application/json");
    }
    app.clone()
        .oneshot(
            req.body(body.map_or_else(Body::empty, |s| Body::from(s.to_owned())))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn decode(resp: Response, status: StatusCode) -> Value {
    let actual = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(actual, status, "{}", String::from_utf8_lossy(&bytes));
    serde_json::from_slice(&bytes).unwrap()
}

#[test]
fn example_policy_file_parses_and_validates() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("config/policies.example.toml");
    let cfg = PolicyConfig::from_file(&path).expect("example policy file must be valid");
    assert_eq!(cfg.default_template.as_deref(), Some("normal"));
    assert!(cfg.templates.contains_key("spot"));
    assert!(cfg.templates.contains_key("normal"));
    assert!(cfg.templates.contains_key("long_run"));
    assert!(cfg.templates.contains_key("admin"));
}

#[test]
fn three_layer_inheritance_and_precedence() {
    let toml_str = r#"
default_template = "normal"

[defaults]
allowed_priorities = ["spot", "normal", "high"]
grace_period_secs = 900
soft_overrun_idle_secs = 2400
allow_soft_overrun = true

[templates.normal]
max_lease_hours = 48.0
max_reserve_hours = 24.0
high_weekly_quota = 2

[templates.long_run]
extends = "normal"
max_lease_hours = 168.0
max_contested_renew_hours = 4.0

[templates.vip_long_run]
extends = "long_run"
high_weekly_quota = 5

[templates.admin]
max_lease_hours = 0.0
max_reserve_hours = 0.0
high_weekly_quota = 99

[users.alice]
template = "vip_long_run"
max_lease_hours = 120.0
max_concurrent = 3

[users.bob]
# inherits default_template ("normal") and overrides one field
grace_period_secs = 300
"#;

    let cfg = PolicyConfig::from_toml_str(toml_str).unwrap();
    let sp = SchedulerPolicy::default();

    // alice: built-in < [defaults] < normal < long_run < vip_long_run < [users.alice]
    let alice = cfg.resolve_with_db_quota("alice", false, 1, &sp);
    assert_eq!(alice.grace_period_secs, 900); // from [defaults]
    assert_eq!(alice.soft_overrun_idle_secs, 2400); // from [defaults]
    assert_eq!(alice.max_reserve_hours, 24.0); // from normal
    assert_eq!(alice.max_contested_renew_hours, 4.0); // from long_run
    assert_eq!(alice.high_weekly_quota, 5); // from vip_long_run
    assert_eq!(alice.max_lease_hours, 120.0); // overridden in [users.alice]
    assert_eq!(alice.max_concurrent, 3); // TOML overrides DB max_concurrent=1

    // bob: inherits default_template ("normal"), keeps DB max_concurrent=2 since TOML didn't set it
    let bob = cfg.resolve_with_db_quota("bob", false, 2, &sp);
    assert_eq!(bob.max_lease_hours, 48.0);
    assert_eq!(bob.grace_period_secs, 300);
    assert_eq!(bob.max_concurrent, 2);

    // unknown regular user: gets default_template ("normal")
    let carol = cfg.resolve("carol", false, &sp);
    assert_eq!(carol.max_lease_hours, 48.0);
    assert_eq!(carol.grace_period_secs, 900);

    // admin not explicitly in [users]: gets [templates.admin]
    let root = cfg.resolve("root", true, &sp);
    assert_eq!(root.max_lease_hours, 0.0);
    assert_eq!(root.high_weekly_quota, 99);
    assert_eq!(root.grace_period_secs, 900);
}

#[test]
fn validation_rejects_invalid_configs() {
    // 1. Self-cycle
    let err = PolicyConfig::from_toml_str(
        r#"
[templates.a]
extends = "a"
"#,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("cyclic"), "{err:#}");

    // 2. Multi-hop cycle
    let err = PolicyConfig::from_toml_str(
        r#"
[templates.a]
extends = "b"
[templates.b]
extends = "c"
[templates.c]
extends = "a"
"#,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("cyclic"), "{err:#}");

    // 3. Unknown extends parent
    let err = PolicyConfig::from_toml_str(
        r#"
[templates.child]
extends = "ghost"
"#,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("unknown extends parent"), "{err:#}");

    // 4. Unknown template in [users.*]
    let err = PolicyConfig::from_toml_str(
        r#"
[users.alice]
template = "missing"
"#,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("unknown template"), "{err:#}");

    // 5. Unknown default_template
    let err = PolicyConfig::from_toml_str(
        r#"
default_template = "missing"
"#,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("unknown default_template"), "{err:#}");

    // 6. Empty allowed_priorities
    let err = PolicyConfig::from_toml_str(
        r#"
[defaults]
allowed_priorities = []
"#,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("allowed_priorities"), "{err:#}");

    // 7. Invalid priority value
    let err = PolicyConfig::from_toml_str(
        r#"
[defaults]
allowed_priorities = ["urgent"]
"#,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("invalid priority"), "{err:#}");

    // 8. Negative durations & NaN & Inf & zero queue TTL
    for bad in [
        "[defaults]\nmax_lease_hours = -1.0\n",
        "[defaults]\nmax_lease_hours = nan\n",
        "[defaults]\nmax_lease_hours = inf\n",
        "[defaults]\ngrace_period_secs = -10\n",
        "[defaults]\nspot_grace_period_secs = -1\n",
        "[defaults]\nsoft_overrun_idle_secs = -5\n",
        "[defaults]\nreservation_noshow_secs = -5\n",
        "[defaults]\nmax_reserve_hours = -2.0\n",
        "[defaults]\ncontested_renew_ratio = -0.1\n",
        "[defaults]\nmax_queue_ttl_hours = 0.0\n",
    ] {
        assert!(
            PolicyConfig::from_toml_str(bad).is_err(),
            "expected error for:\n{bad}"
        );
    }
}

#[test]
fn hot_reload_applies_valid_updates_and_preserves_old_policy_on_error() {
    let path = temp_policy_path("hot_reload");
    std::fs::write(
        &path,
        r#"
[defaults]
max_lease_hours = 12.0
"#,
    )
    .unwrap();

    let mut pm = PolicyManager::from_file(path.clone()).unwrap();
    let sp = SchedulerPolicy::default();
    assert_eq!(pm.config().resolve("alice", false, &sp).max_lease_hours, 12.0);
    assert!(pm.last_error().is_none());

    // Write a new valid policy (different length so change detection catches even same-second writes)
    std::fs::write(
        &path,
        r#"
[defaults]
max_lease_hours = 24.0
grace_period_secs = 120
"#,
    )
    .unwrap();
    assert!(pm.reload_if_changed());
    let resolved = pm.config().resolve("alice", false, &sp);
    assert_eq!(resolved.max_lease_hours, 24.0);
    assert_eq!(resolved.grace_period_secs, 120);
    assert!(pm.last_error().is_none());

    // Write broken TOML -> reload fails, previous valid policy stays intact
    std::fs::write(&path, "[defaults]\nmax_lease_hours = -99.0\n").unwrap();
    assert!(!pm.reload_if_changed());
    assert!(pm.last_error().is_some());
    let still_valid = pm.config().resolve("alice", false, &sp);
    assert_eq!(still_valid.max_lease_hours, 24.0);
    assert_eq!(still_valid.grace_period_secs, 120);

    // Fix the file -> reload succeeds and clears last_error
    std::fs::write(
        &path,
        r#"
[defaults]
max_lease_hours = 36.0
grace_period_secs = 180
"#,
    )
    .unwrap();
    assert!(pm.reload().unwrap());
    assert!(pm.last_error().is_none());
    assert_eq!(pm.config().resolve("alice", false, &sp).max_lease_hours, 36.0);

    let _ = std::fs::remove_file(&path);
}

#[test]
fn end_to_end_store_enforcement_of_policy_fields() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t0 = Utc::now();
    store.upsert_resource(&common::resource("node-1", "gpu", "0", "sw0")).unwrap();
    store.upsert_resource(&common::resource("node-1", "gpu", "1", "sw0")).unwrap();
    store.record_node_heartbeat("node-1", t0).unwrap();

    for (user, tok, admin) in [
        ("spot_only", "tok-spot", false),
        ("capped", "tok-cap", false),
        ("overrun_u", "tok-over", false),
        ("noshow_u", "tok-ns", false),
    ] {
        store.upsert_user(user, tok, admin, 0, None, t0).unwrap();
    }

    let cfg = PolicyConfig::from_toml_str(
        r#"
[templates.spot]
allowed_priorities = ["spot"]
allow_reserve = false
spot_grace_period_secs = 15

[templates.capped]
max_lease_hours = 2.0
max_reserve_hours = 1.5
grace_period_secs = 120
max_contested_renew_hours = 0.5
contested_renew_ratio = 0.0
max_concurrent = 1
max_queue_ttl_hours = 2.0

[templates.overrun_fast]
allow_soft_overrun = true
soft_overrun_idle_secs = 120
grace_period_secs = 90

[templates.noshow_fast]
reservation_noshow_secs = 180

[users.spot_only]
template = "spot"

[users.capped]
template = "capped"

[users.overrun_u]
template = "overrun_fast"

[users.noshow_u]
template = "noshow_fast"
"#,
    )
    .unwrap();
    store.set_policy_config(cfg);

    // 1. allowed_priorities & allow_reserve
    let err = store
        .request_lease(&pin_req("spot_only", "node-1", "0", 3600, Priority::Normal), t0)
        .unwrap_err();
    assert!(err.to_string().contains("not allowed"), "{err}");

    let res_err = store
        .create_reservation(
            &CreateReservationParams {
                platform_user: "spot_only".into(),
                node: "node-1".into(),
                kind: "gpu".into(),
                resource_ids: vec!["0".into()],
                share_mode: ShareMode::Exclusive,
                vram_gb: None,
                start_at: t0 + Duration::hours(1),
                end_at: t0 + Duration::hours(2),
                task_name: "res".into(),
                reason: None,
            },
            t0,
        )
        .unwrap_err();
    assert!(res_err.to_string().contains("not allowed"), "{res_err}");

    // Spot request succeeds with custom spot_grace_period_secs = 15
    let spot_out = store
        .request_lease(&pin_req("spot_only", "node-1", "0", 1800, Priority::Spot), t0)
        .unwrap();
    let spot_lease = spot_out.lease.unwrap();
    assert_eq!(
        (spot_lease.grace_ends_at - spot_lease.expires_at).num_seconds(),
        15
    );

    // 2. max_lease_hours & max_reserve_hours & custom grace_period_secs & max_concurrent
    let err = store
        .request_lease(&pin_req("capped", "node-1", "0", 3 * 3600, Priority::Normal), t0)
        .unwrap_err();
    assert!(err.to_string().contains("policy maximum"), "{err}");

    let res_err = store
        .create_reservation(
            &CreateReservationParams {
                platform_user: "capped".into(),
                node: "node-1".into(),
                kind: "gpu".into(),
                resource_ids: vec!["1".into()],
                share_mode: ShareMode::Exclusive,
                vram_gb: None,
                start_at: t0 + Duration::hours(5),
                end_at: t0 + Duration::hours(7), // 2h > 1.5h
                task_name: "too-long-res".into(),
                reason: None,
            },
            t0,
        )
        .unwrap_err();
    assert!(res_err.to_string().contains("policy maximum"), "{res_err}");

    // Preempts spot_only on gpu 0 (spot_only gets 15s preempt grace); capped gets 120s grace
    let cap_out = store
        .request_lease(&pin_req("capped", "node-1", "0", 7200, Priority::Normal), t0)
        .unwrap();
    assert!(cap_out.granted);
    let cap_lease = cap_out.lease.unwrap();
    assert_eq!(
        (cap_lease.grace_ends_at - cap_lease.expires_at).num_seconds(),
        120
    );
    let preempted_spot = store.get_lease(&spot_lease.lease_id).unwrap().unwrap();
    assert_eq!(preempted_spot.status, LeaseStatus::Preempted);
    assert_eq!((preempted_spot.grace_ends_at - t0).num_seconds(), 15);

    // max_concurrent = 1 blocks second request by capped
    let cap_second = store
        .request_lease(&pin_req("capped", "node-1", "1", 1800, Priority::Normal), t0)
        .unwrap();
    assert!(!cap_second.granted);
    assert!(cap_second.message.contains("quota"));

    // 3. max_contested_renew_hours = 0.5h (1800s) with ratio = 0.0 -> fixed 1800s cap
    let mut waiter_req = pin_req("overrun_u", "node-1", "0", 1800, Priority::Normal);
    waiter_req.wait_if_busy = true;
    let queued = store.request_lease(&waiter_req, t0 + Duration::seconds(1)).unwrap();
    assert!(queued.queued);
    // 1800s renew succeeds
    let renewed = store
        .renew_lease_detailed(&cap_lease.lease_id, 1800, None, t0 + Duration::seconds(2))
        .unwrap();
    assert_eq!(
        (renewed.lease.grace_ends_at - renewed.lease.expires_at).num_seconds(),
        120
    );
    // Any further contested renew fails (budget exhausted at 0.5h)
    let renew_err = store
        .renew_lease_detailed(&cap_lease.lease_id, 60, None, t0 + Duration::seconds(3))
        .unwrap_err();
    assert!(renew_err.to_string().contains("budget is exceeded"), "{renew_err}");

    // Clean up gpu 0 (including the preempted Spot lease)
    store.release_lease(&queued.lease.unwrap().lease_id).unwrap();
    store.release_lease(&cap_lease.lease_id).unwrap();
    store.release_lease(&spot_lease.lease_id).unwrap();

    // 4. allow_soft_overrun & soft_overrun_idle_secs = 120s
    let over_out = store
        .request_lease(&pin_req("overrun_u", "node-1", "0", 600, Priority::Normal), t0)
        .unwrap();
    let over_lease = over_out.lease.unwrap();

    // Verify max_queue_ttl_hours = 2.0 caps capped's queue TTL to 2h
    let mut ttl_req = pin_req("capped", "node-1", "0", 1800, Priority::Normal);
    ttl_req.wait_if_busy = true;
    ttl_req.queue_ttl_secs = Some(10 * 3600);
    let capped_q = store
        .request_lease(&ttl_req, t0 + Duration::seconds(5))
        .unwrap();
    assert!(capped_q.queued);
    let capped_q_lease = capped_q.lease.unwrap();
    assert_eq!(
        (capped_q_lease.expires_at - (t0 + Duration::seconds(5))).num_seconds(),
        2 * 3600
    );
    store.release_lease(&capped_q_lease.lease_id).unwrap();
    // At expiry (t0 + 600s) with busy GPU -> enters soft overrun (ExpiringSoon, not GracePeriod)
    let t_exp = t0 + Duration::seconds(600);
    store.record_node_heartbeat("node-1", t_exp).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&busy_telemetry()))
        .unwrap();
    let _ = store.tick(t_exp).unwrap();
    let st_over = store.get_lease(&over_lease.lease_id).unwrap().unwrap();
    assert_eq!(st_over.status, LeaseStatus::ExpiringSoon);

    // Become idle for 120s -> auto-released by custom soft_overrun_idle_secs = 120
    let t_idle_start = t_exp + Duration::seconds(10);
    store.record_node_heartbeat("node-1", t_idle_start).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_idle_start).unwrap();
    assert_eq!(
        store.get_lease(&over_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    let t_idle_done = t_idle_start + Duration::seconds(125);
    store.record_node_heartbeat("node-1", t_idle_done).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_idle_done).unwrap();
    assert_eq!(
        store.get_lease(&over_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::Released
    );

    // 5. reservation_noshow_secs = 180s
    let res_start = t_idle_done + Duration::minutes(10);
    let res = store
        .create_reservation(
            &CreateReservationParams {
                platform_user: "noshow_u".into(),
                node: "node-1".into(),
                kind: "gpu".into(),
                resource_ids: vec!["1".into()],
                share_mode: ShareMode::Exclusive,
                vram_gb: None,
                start_at: res_start,
                end_at: res_start + Duration::hours(1),
                task_name: "noshow-test".into(),
                reason: None,
            },
            t_idle_done,
        )
        .unwrap();
    // Activate reservation at res_start
    store.record_node_heartbeat("node-1", res_start).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "1", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(res_start).unwrap();
    let res_act = store.get_reservation(&res.reservation_id).unwrap().unwrap();
    let act_lease_id = res_act.lease_id.expect("reservation activated");

    // At +120s (< 180s), still active
    let t_ns_mid = res_start + Duration::seconds(120);
    store.record_node_heartbeat("node-1", t_ns_mid).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "1", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_ns_mid).unwrap();
    assert_eq!(
        store.get_lease(&act_lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );

    // At +185s (>= 180s), auto-released as no-show!
    let t_ns_end = res_start + Duration::seconds(185);
    store.record_node_heartbeat("node-1", t_ns_end).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "1", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_ns_end).unwrap();
    assert_eq!(
        store.get_lease(&act_lease_id).unwrap().unwrap().status,
        LeaseStatus::Released
    );
}

#[tokio::test]
async fn admin_policy_rest_endpoints_and_me_effective_policy() {
    let path = temp_policy_path("admin_rest");
    std::fs::write(
        &path,
        r#"
default_template = "normal"

[templates.normal]
max_lease_hours = 24.0
grace_period_secs = 300

[templates.admin]
max_lease_hours = 0.0

[users.alice]
template = "normal"
max_lease_hours = 12.0
"#,
    )
    .unwrap();

    let mut store = LeaseStore::open_in_memory().unwrap();
    let now = Utc::now();
    store.upsert_user("alice", "tok-alice", false, 0, None, now).unwrap();
    store.upsert_user("admin", "tok-admin", true, 0, None, now).unwrap();
    store.set_policy_manager(PolicyManager::from_file(path.clone()).unwrap());

    let app = build_router(AppState::new(store));

    // 1. /api/admin/policy requires auth (401) and admin (403)
    assert_eq!(
        send(&app, "GET", "/api/admin/policy", None, None).await.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&app, "GET", "/api/admin/policy", Some("Bearer tok-alice"), None)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(
            &app,
            "POST",
            "/api/admin/policy/reload",
            Some("Bearer tok-alice"),
            None
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );

    // 2. Admin GET /api/admin/policy -> 200 with full status
    let status_val = decode(
        send(&app, "GET", "/api/admin/policy", Some("Bearer tok-admin"), None).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(status_val["default_template"], "normal");
    assert_eq!(status_val["source_path"], path.display().to_string());
    assert!(status_val["loaded_at"].is_string());
    assert!(status_val["last_error"].is_null());

    // 3. GET /api/me includes effective_policy
    let alice_me = decode(
        send(&app, "GET", "/api/me", Some("Bearer tok-alice"), None).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(alice_me["effective_policy"]["max_lease_hours"], 12.0);
    assert_eq!(alice_me["effective_policy"]["grace_period_secs"], 300);

    let admin_me = decode(
        send(&app, "GET", "/api/me", Some("Bearer tok-admin"), None).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(admin_me["effective_policy"]["max_lease_hours"], 0.0);

    // 4. Update policy file with valid content -> POST /api/admin/policy/reload returns 200
    std::fs::write(
        &path,
        r#"
default_template = "normal"

[templates.normal]
max_lease_hours = 36.0
grace_period_secs = 450

[users.alice]
template = "normal"
max_lease_hours = 18.0
"#,
    )
    .unwrap();

    let reloaded = decode(
        send(
            &app,
            "POST",
            "/api/admin/policy/reload",
            Some("Bearer tok-admin"),
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert!(reloaded["last_error"].is_null());

    let alice_me_after = decode(
        send(&app, "GET", "/api/me", Some("Bearer tok-alice"), None).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(alice_me_after["effective_policy"]["max_lease_hours"], 18.0);
    assert_eq!(alice_me_after["effective_policy"]["grace_period_secs"], 450);

    // 5. Write invalid policy -> POST /api/admin/policy/reload returns 400 and preserves previous policy
    std::fs::write(&path, "[users.alice]\ntemplate = \"does_not_exist\"\n").unwrap();
    let bad = decode(
        send(
            &app,
            "POST",
            "/api/admin/policy/reload",
            Some("Bearer tok-admin"),
            None,
        )
        .await,
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(bad["error"].as_str().unwrap().contains("unknown template"));
    assert!(bad["status"]["last_error"].is_string());

    // Old policy is still active for alice!
    let alice_me_preserved = decode(
        send(&app, "GET", "/api/me", Some("Bearer tok-alice"), None).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(alice_me_preserved["effective_policy"]["max_lease_hours"], 18.0);

    let _ = std::fs::remove_file(&path);
}

#[test]
fn temp_override_lifecycle_date_and_rfc3339_and_grandfathered_lease() {
    let toml_str = r#"
default_template = "normal"

[templates.normal]
max_lease_hours = 12.0
high_weekly_quota = 1

[templates.sprint]
max_lease_hours = 72.0
high_weekly_quota = 5

[users.alice]
template = "normal"

[users.alice.temp]
until = "2026-12-28"
reason = "camera-ready experiments"
template = "sprint"
max_lease_hours = 96.0

[users.bob]
template = "normal"

[users.bob.temp]
until = "2026-12-28T10:00:00+08:00"
reason = "short boost"
max_lease_hours = 48.0
"#;
    let cfg = PolicyConfig::from_toml_str(toml_str).unwrap();
    let sp = SchedulerPolicy::default();

    // Date-only "2026-12-28" => 2026-12-28T23:59:59+08:00 == 2026-12-28T15:59:59Z
    let before_date_end = chrono::DateTime::parse_from_rfc3339("2026-12-28T23:59:58+08:00")
        .unwrap()
        .with_timezone(&Utc);
    let after_date_end = chrono::DateTime::parse_from_rfc3339("2026-12-29T00:00:01+08:00")
        .unwrap()
        .with_timezone(&Utc);

    let alice_active = cfg.resolve_user_at("alice", false, before_date_end, 0, &sp);
    assert!(alice_active.temp_active);
    assert_eq!(alice_active.max_lease_hours, 96.0);
    assert_eq!(alice_active.high_weekly_quota, 5);
    assert_eq!(
        alice_active.temp_reason.as_deref(),
        Some("camera-ready experiments")
    );
    assert!(alice_active.temp_until.is_some());

    let alice_expired = cfg.resolve_user_at("alice", false, after_date_end, 0, &sp);
    assert!(!alice_expired.temp_active);
    assert_eq!(alice_expired.max_lease_hours, 12.0);
    assert_eq!(alice_expired.high_weekly_quota, 1);
    assert!(alice_expired.temp_until.is_none());
    assert!(alice_expired.temp_reason.is_none());

    // RFC3339 exact timestamp for bob
    let bob_before = chrono::DateTime::parse_from_rfc3339("2026-12-28T09:59:59+08:00")
        .unwrap()
        .with_timezone(&Utc);
    let bob_after = chrono::DateTime::parse_from_rfc3339("2026-12-28T10:00:01+08:00")
        .unwrap()
        .with_timezone(&Utc);
    assert_eq!(
        cfg.resolve_user_at("bob", false, bob_before, 0, &sp)
            .max_lease_hours,
        48.0
    );
    assert_eq!(
        cfg.resolve_user_at("bob", false, bob_after, 0, &sp)
            .max_lease_hours,
        12.0
    );

    // End-to-end: Alice requests a 72h lease while temp is active; after temp expires,
    // her existing 72h lease stays ACTIVE and untouched by tick(), while new >12h requests are rejected.
    let mut store = LeaseStore::open_in_memory().unwrap();
    store
        .upsert_resource(&common::resource("node-1", "gpu", "0", "sw0"))
        .unwrap();
    store
        .upsert_resource(&common::resource("node-1", "gpu", "1", "sw0"))
        .unwrap();
    store.record_node_heartbeat("node-1", before_date_end).unwrap();
    store
        .upsert_user("alice", "tok-a", false, 0, None, before_date_end)
        .unwrap();
    store.set_policy_config(cfg);

    let long_out = store
        .request_lease(
            &pin_req("alice", "node-1", "0", 72 * 3600, Priority::Normal),
            before_date_end,
        )
        .unwrap();
    assert!(long_out.granted);
    let long_lease = long_out.lease.unwrap();

    // Advance past temp.until -> tick() does NOT truncate or kill the running 72h lease
    store.record_node_heartbeat("node-1", after_date_end).unwrap();
    let _ = store.tick(after_date_end).unwrap();
    let still_running = store.get_lease(&long_lease.lease_id).unwrap().unwrap();
    assert_eq!(still_running.status, LeaseStatus::Active);
    assert_eq!(still_running.expires_at, long_lease.expires_at);

    // New 24h request after expiry is rejected by reverted 12h permanent cap
    let err = store
        .request_lease(
            &pin_req("alice", "node-1", "1", 24 * 3600, Priority::Normal),
            after_date_end,
        )
        .unwrap_err();
    assert!(err.to_string().contains("policy maximum"), "{err}");
}

#[test]
fn temp_override_validation_rejects_bad_until_and_unknown_template() {
    for bad in [
        r#"
[users.alice.temp]
until = "not-a-date"
"#,
        r#"
[users.alice.temp]
until = "2026-02-30"
"#,
        r#"
[users.alice.temp]
until = ""
"#,
        r#"
[users.alice.temp]
until = "2026-12-31"
template = "nonexistent_tpl"
"#,
        r#"
[users.alice.temp]
until = "2026-12-31"
max_lease_hours = -5.0
"#,
        r#"
[defaults]
contested_renew_block_idle_secs = -1
"#,
    ] {
        assert!(
            PolicyConfig::from_toml_str(bad).is_err(),
            "expected validation error for:\n{bad}"
        );
    }
}

#[test]
fn sliding_window_renewal_cap_clamps_blocks_and_preserves_grandfathered_lease() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t0 = chrono::DateTime::parse_from_rfc3339("2026-12-20T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    store
        .upsert_resource(&common::resource("node-1", "gpu", "0", "sw0"))
        .unwrap();
    store.record_node_heartbeat("node-1", t0).unwrap();
    store.upsert_user("alice", "tok-a", false, 0, None, t0).unwrap();

    let cfg = PolicyConfig::from_toml_str(
        r#"
[templates.normal]
max_lease_hours = 4.0

[users.alice]
template = "normal"

[users.alice.temp]
until = "2026-12-20T11:00:00Z"
max_lease_hours = 24.0
"#,
    )
    .unwrap();
    store.set_policy_config(cfg);

    // Phase 1: After temp expires (at t1 = 12:00Z), alice has permanent max_lease_hours = 4.0
    let t1 = t0 + Duration::hours(2);
    store.record_node_heartbeat("node-1", t1).unwrap();
    let out = store
        .request_lease(&pin_req("alice", "node-1", "0", 4 * 3600, Priority::Normal), t1)
        .unwrap();
    let lease = out.lease.unwrap();

    // Immediately trying to renew at t1 (already at now + 4h) is rejected
    let err = store.renew_lease_detailed(&lease.lease_id, 3600, None, t1).unwrap_err();
    assert!(err.to_string().contains("sliding window cap"), "{err}");
    assert!(!store.can_renew_lease(&lease, t1).unwrap());

    // 1 hour later (t1 + 1h): remaining is 3h, sliding window cap is (t1 + 1h) + 4h = t1 + 5h.
    // Requesting +3h renewal is clamped to t1 + 5h (adds 1h instead of 3h).
    let t_plus_1h = t1 + Duration::hours(1);
    assert!(store.can_renew_lease(&lease, t_plus_1h).unwrap());
    let clamped = store
        .renew_lease_detailed(&lease.lease_id, 3 * 3600, None, t_plus_1h)
        .unwrap();
    assert_eq!(clamped.lease.expires_at, t_plus_1h + Duration::hours(4));
    assert!(
        clamped
            .next_actions
            .iter()
            .any(|a| a.contains("sliding window cap")),
        "{:?}",
        clamped.next_actions
    );

    // Release and test grandfathered lease: request 24h during temp (at t0), then after temp expires (t1)
    // lease.expires_at is t0 + 24h > t1 + 4h -> renew returns error and NEVER shortens expires_at.
    store.release_lease(&lease.lease_id).unwrap();
    let grand_out = store
        .request_lease(&pin_req("alice", "node-1", "0", 24 * 3600, Priority::Normal), t0)
        .unwrap();
    let grand = grand_out.lease.unwrap();
    let err = store
        .renew_lease_detailed(&grand.lease_id, 3600, None, t1)
        .unwrap_err();
    assert!(err.to_string().contains("sliding window cap"), "{err}");
    let unchanged = store.get_lease(&grand.lease_id).unwrap().unwrap();
    assert_eq!(unchanged.expires_at, grand.expires_at);
}

#[test]
fn contested_renew_block_idle_secs_guards_idle_contested_renewals() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t0 = Utc::now();
    store
        .upsert_resource(&common::resource("node-1", "gpu", "0", "sw0"))
        .unwrap();
    store.record_node_heartbeat("node-1", t0).unwrap();
    store.upsert_user("alice", "tok-a", false, 0, None, t0).unwrap();
    store.upsert_user("bob", "tok-b", false, 0, None, t0).unwrap();

    let cfg = PolicyConfig::from_toml_str(
        r#"
[defaults]
contested_renew_block_idle_secs = 300
"#,
    )
    .unwrap();
    store.set_policy_config(cfg);

    let a = store
        .request_lease(&pin_req("alice", "node-1", "0", 3600, Priority::Normal), t0)
        .unwrap()
        .lease
        .unwrap();

    // Mark GPU busy -> tick tracks activity (idle_since = None)
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&busy_telemetry()))
        .unwrap();
    let _ = store.tick(t0 + Duration::seconds(10)).unwrap();

    // Bob joins wait queue -> lease is now contested
    let mut bob_req = pin_req("bob", "node-1", "0", 1800, Priority::Normal);
    bob_req.wait_if_busy = true;
    let bob_q = store
        .request_lease(&bob_req, t0 + Duration::seconds(20))
        .unwrap();
    assert!(bob_q.queued);

    // 1. Contested renewal succeeds while GPU is active
    let active_renew = store
        .renew_lease_detailed(&a.lease_id, 600, None, t0 + Duration::seconds(30))
        .unwrap();
    assert!(active_renew.contested);

    // 2. GPU becomes idle at t_idle0; after 310s (>= 300s), contested auto-renewal is blocked
    let t_idle0 = t0 + Duration::seconds(60);
    store.record_node_heartbeat("node-1", t_idle0).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_idle0).unwrap();

    let t_idle_after = t_idle0 + Duration::seconds(310);
    store.record_node_heartbeat("node-1", t_idle_after).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_idle_after).unwrap();

    let latest_a = store.get_lease(&a.lease_id).unwrap().unwrap();
    assert!(!store.can_renew_lease(&latest_a, t_idle_after).unwrap());
    let err = store
        .renew_lease_detailed(&a.lease_id, 600, None, t_idle_after)
        .unwrap_err();
    assert!(err.to_string().contains("continuously idle"), "{err}");

    // 3. Explicit Web UI human override without a reason is rejected; with reason succeeds
    let reasonless_err = store
        .renew_lease_with_options(&a.lease_id, 600, None, true, t_idle_after)
        .unwrap_err();
    assert!(
        reasonless_err.to_string().contains("non-empty reason"),
        "{reasonless_err}"
    );
    let overridden = store
        .renew_lease_with_options(
            &a.lease_id,
            600,
            Some("loading next dataset shard"),
            true,
            t_idle_after,
        )
        .unwrap();
    assert!(overridden.lease.expires_at > latest_a.expires_at);

    // 4. Once Bob cancels his queue (uncontested), renewal succeeds even while idle
    store
        .release_lease(&bob_q.lease.unwrap().lease_id)
        .unwrap();
    let uncontested = store
        .renew_lease_detailed(&a.lease_id, 600, None, t_idle_after + Duration::seconds(5))
        .unwrap();
    assert!(!uncontested.contested);
}

#[test]
fn audit_p1_regressions_unknown_keys_bounds_override_and_same_len_reload() {
    // P1-4: Misspelled nested keys in defaults / templates / users / temp must be rejected
    for (label, bad_toml) in [
        ("defaults", "[defaults]\nmax_lease_hour = 2.0\n"),
        (
            "template",
            "[templates.normal]\nmax_lease_hour = 2.0\n",
        ),
        ("user", "[users.alice]\nmax_lease_hour = 2.0\n"),
        (
            "temp",
            "[users.alice.temp]\nuntil = \"2026-12-28\"\nmax_lease_hour = 2.0\n",
        ),
    ] {
        let err = PolicyConfig::from_toml_str(bad_toml).unwrap_err();
        assert!(
            err.to_string().contains("unknown field 'max_lease_hour'"),
            "{label}: {err}"
        );
    }

    // P1-3: Out-of-range duration/seconds must be rejected before activation
    assert!(
        PolicyConfig::from_toml_str("[defaults]\ngrace_period_secs = 9223372036854775807\n")
            .is_err()
    );
    assert!(PolicyConfig::from_toml_str("[defaults]\nmax_lease_hours = 1e12\n").is_err());
    // Sub-minute positive cap rejected
    assert!(PolicyConfig::from_toml_str("[defaults]\nmax_lease_hours = 0.005\n").is_err());

    // P2: default_template whitespace normalized consistently
    let ws_cfg = PolicyConfig::from_toml_str(
        "default_template = \" normal \"\n[templates.normal]\nmax_lease_hours = 4.0\n",
    )
    .unwrap();
    assert_eq!(ws_cfg.default_template.as_deref(), Some("normal"));

    // P1-1: force_contested=true must NOT bypass uncontested sliding-window cap
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t0 = Utc::now();
    store
        .upsert_user("alice", "tok-a", false, 0, None, t0)
        .unwrap();
    store
        .upsert_resource(&common::resource("node-1", "gpu", "0", "sw0"))
        .unwrap();
    store.record_node_heartbeat("node-1", t0).unwrap();
    store.set_policy_config(ws_cfg);
    let lease = store
        .request_lease(
            &pin_req("alice", "node-1", "0", 4 * 3600, Priority::Normal),
            t0,
        )
        .unwrap()
        .lease
        .unwrap();
    let err = store
        .renew_lease_with_options(
            &lease.lease_id,
            3600,
            Some("trying to bypass sliding cap"),
            true,
            t0,
        )
        .unwrap_err();
    assert!(err.to_string().contains("sliding window cap"), "{err}");
    // Even 10s later with force_contested=true, it clamps to now + 4h rather than adding +1h
    let clamped = store
        .renew_lease_with_options(
            &lease.lease_id,
            3600,
            Some("trying to bypass sliding cap"),
            true,
            t0 + Duration::seconds(10),
        )
        .unwrap();
    assert_eq!(clamped.lease.expires_at, t0 + Duration::seconds(10) + Duration::hours(4));

    // P1-5: Same-length content edit in hot-reload is detected
    let tmp_dir = std::env::temp_dir().join(format!(
        "gpu_lease_policy_audit_{}",
        std::process::id()
    ));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let path = tmp_dir.join("policies.toml");
    std::fs::write(&path, "[defaults]\nmax_lease_hours = 4.0\n").unwrap();
    let mut mgr = gpu_lease::policy::PolicyManager::from_file(path.clone()).unwrap();
    assert_eq!(mgr.config().defaults.max_lease_hours, Some(4.0));
    // Write exact same byte length ("4.0" -> "6.0") immediately
    std::fs::write(&path, "[defaults]\nmax_lease_hours = 6.0\n").unwrap();
    assert!(mgr.reload_if_changed());
    assert_eq!(mgr.config().defaults.max_lease_hours, Some(6.0));
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn zero_idle_thresholds_disable_noshow_and_soft_overrun_auto_release() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let t0 = Utc::now();
    store
        .upsert_resource(&common::resource("node-1", "gpu", "0", "z0"))
        .unwrap();
    store
        .upsert_resource(&common::resource("node-1", "gpu", "1", "z1"))
        .unwrap();
    store.record_node_heartbeat("node-1", t0).unwrap();
    store.upsert_user("alice", "tok-a", false, 0, None, t0).unwrap();
    store.upsert_user("bob", "tok-b", false, 0, None, t0).unwrap();

    let cfg = PolicyConfig::from_toml_str(
        r#"
[defaults]
allow_soft_overrun = true
soft_overrun_idle_secs = 0
reservation_noshow_secs = 0
"#,
    )
    .unwrap();
    store.set_policy_config(cfg);

    // 1. soft_overrun_idle_secs = 0 disables idle auto-release during soft overrun
    let over_lease = store
        .request_lease(&pin_req("alice", "node-1", "0", 600, Priority::Normal), t0)
        .unwrap()
        .lease
        .unwrap();
    let t_exp = t0 + Duration::seconds(600);
    store.record_node_heartbeat("node-1", t_exp).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_exp).unwrap();
    assert_eq!(
        store.get_lease(&over_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // Still idle 1 hour later -> must remain in soft overrun, never 0s auto-released
    let t_later = t_exp + Duration::hours(1);
    store.record_node_heartbeat("node-1", t_later).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "0", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_later).unwrap();
    assert_eq!(
        store.get_lease(&over_lease.lease_id).unwrap().unwrap().status,
        LeaseStatus::ExpiringSoon
    );

    // 2. reservation_noshow_secs = 0 disables no-show auto-release after activation
    let res_start = t_later + Duration::minutes(10);
    let res = store
        .create_reservation(
            &CreateReservationParams {
                platform_user: "bob".into(),
                node: "node-1".into(),
                kind: "gpu".into(),
                resource_ids: vec!["1".into()],
                share_mode: ShareMode::Exclusive,
                vram_gb: None,
                start_at: res_start,
                end_at: res_start + Duration::hours(2),
                task_name: "noshow-disabled-test".into(),
                reason: None,
            },
            t_later,
        )
        .unwrap();

    // Activate reservation with idle GPU
    store.record_node_heartbeat("node-1", res_start).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "1", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(res_start).unwrap();
    let res_act = store.get_reservation(&res.reservation_id).unwrap().unwrap();
    let act_lease_id = res_act.lease_id.expect("reservation activated");
    assert_eq!(
        store.get_lease(&act_lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );

    // Still idle 45 minutes later -> must remain Active, never 0s no-show released
    let t_ns_check = res_start + Duration::minutes(45);
    store.record_node_heartbeat("node-1", t_ns_check).unwrap();
    store
        .update_resource_telemetry("node-1", "gpu", "1", Some(&idle_telemetry()))
        .unwrap();
    let _ = store.tick(t_ns_check).unwrap();
    assert_eq!(
        store.get_lease(&act_lease_id).unwrap().unwrap().status,
        LeaseStatus::Active
    );
}

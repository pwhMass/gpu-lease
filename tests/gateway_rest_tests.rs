mod common;

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use chrono::{Duration, Utc};
use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::model::Priority;
use gpu_lease::store::LeaseStore;
use serde_json::{json, Value};
use tower::ServiceExt;

const ALICE: &str = "Bearer test-alice";
const BOB: &str = "Bearer test-bob";
const ADMIN: &str = "Bearer test-admin";
const LEASES: &str = "/api/leases/request";

fn store() -> LeaseStore {
    let store = LeaseStore::open_in_memory().unwrap();
    for (name, token, admin, quota) in [
        ("alice", "test-alice", false, 1),
        ("bob", "test-bob", false, 8),
        ("admin", "test-admin", true, 8),
    ] {
        store
            .upsert_user(name, token, admin, quota, None, Utc::now())
            .unwrap();
    }
    store
}

fn seed(store: &LeaseStore, node: &str, kind: &str, id: &str, group: &str) {
    store
        .upsert_resource(&common::resource(node, kind, id, group))
        .unwrap();
    store.record_node_heartbeat(node, Utc::now()).unwrap();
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

async fn get(app: &Router, path: &str, auth: &str) -> Value {
    decode(
        send(app, "GET", path, Some(auth), None).await,
        StatusCode::OK,
    )
    .await
}

async fn post(app: &Router, path: &str, auth: &str, body: Value, status: StatusCode) -> Value {
    decode(
        send(app, "POST", path, Some(auth), Some(&body.to_string())).await,
        status,
    )
    .await
}

#[tokio::test]
async fn forward_auth_returns_exact_identity_contract() {
    let app = build_router(AppState::new(store()));
    for (auth, user, admin) in [(ALICE, "alice", false), (ADMIN, "admin", true)] {
        let resp = send(&app, "GET", "/api/auth/verify", Some(auth), None).await;
        assert_eq!(resp.headers().get("x-lab-user").unwrap(), user);
        assert_eq!(resp.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(
            decode(resp, StatusCode::OK).await,
            json!({"ok": true, "platform_user": user, "is_admin": admin})
        );
    }

    for (auth, error) in [
        (None, "missing Authorization: Bearer <token>"),
        (
            Some("Basic test-alice"),
            "missing Authorization: Bearer <token>",
        ),
        (Some("Bearer invalid"), "invalid token"),
        (Some("Bearer "), "invalid token"),
    ] {
        let resp = send(&app, "GET", "/api/auth/verify", auth, None).await;
        assert!(!resp.headers().contains_key("x-lab-user"));
        assert_eq!(resp.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(
            decode(resp, StatusCode::UNAUTHORIZED).await,
            json!({"error": error})
        );
    }
}

#[tokio::test]
async fn admin_endpoints_enforce_auth_and_role() {
    let app = build_router(AppState::new(store()));
    for (path, body, success) in [
        (
            "/api/admin/users",
            json!({"platform_user":"carol","token":"test-carol"}),
            json!({"ok":true,"platform_user":"carol"}),
        ),
        (
            "/api/admin/bindings",
            json!({"platform_user":"carol","node":"alpha","linux_username":"local-carol"}),
            json!({"ok":true}),
        ),
        (
            "/api/node/sync",
            json!({"node":"alpha","resources":[]}),
            Value::Null,
        ),
    ] {
        assert_eq!(
            send(&app, "POST", path, None, Some(&body.to_string()))
                .await
                .status(),
            StatusCode::UNAUTHORIZED,
            "{path}"
        );
        assert_eq!(
            post(&app, path, ALICE, body.clone(), StatusCode::FORBIDDEN).await,
            json!({"error":"admin privilege required"})
        );
        let result = post(&app, path, ADMIN, body, StatusCode::OK).await;
        if path == "/api/node/sync" {
            assert_eq!(result["node"], "alpha");
        } else {
            assert_eq!(result, success);
        }
    }
    assert_eq!(
        get(&app, "/api/me", "Bearer test-carol").await["platform_user"],
        "carol"
    );
}

#[tokio::test]
async fn serves_web_ui_without_credentials() {
    let app = build_router(AppState::new(store()));
    let resp = send(&app, "GET", "/", None, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()[header::CONTENT_TYPE],
        "text/html; charset=utf-8"
    );
    let html = String::from_utf8(
        to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    for marker in ["<title>gpu-lease", "/api/overview", LEASES] {
        assert!(html.contains(marker), "{marker}");
    }
}

#[tokio::test]
async fn overview_reports_card_availability_and_filters_by_kind() {
    let mut store = store();
    for id in ["0", "1", "2"] {
        seed(&store, "alpha", "gpu", id, "switch");
    }
    seed(&store, "alpha", "npu", "0", "switch");
    seed(&store, "stale", "gpu", "0", "switch");
    store.record_node_heartbeat("stale", common::now()).unwrap();
    let mut spot = common::pin("bob", "alpha", &["1"]);
    spot.priority = Priority::Spot;
    for req in [spot, common::pin("alice", "alpha", &["2"])] {
        assert!(store.request_lease(&req, Utc::now()).unwrap().granted);
    }
    let app = build_router(AppState::new(store));
    assert_eq!(
        send(&app, "GET", "/api/overview", None, None)
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );

    let overview = get(&app, "/api/overview", ALICE).await;
    assert_eq!(overview["resources"].as_array().unwrap().len(), 5);
    assert_eq!(overview["active_leases"].as_array().unwrap().len(), 2);
    let nodes = overview["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0]["node"], "alpha");
    assert_eq!(nodes[0]["online"], true);
    for (i, id, availability, holder) in [
        (0, "0", "FREE", None),
        (1, "1", "PREEMPTIBLE_SPOT", Some("bob")),
        (2, "2", "BUSY", Some("alice")),
    ] {
        let card = &nodes[0]["resources"][i];
        assert_eq!(card["resource_id"], id);
        assert_eq!(card["availability"], availability);
        assert_eq!(card.get("held_by").and_then(Value::as_str), holder);
    }
    assert_eq!(nodes[1]["node"], "stale");
    assert_eq!(nodes[1]["online"], false);
    assert_eq!(nodes[1]["resources"][0]["availability"], "OFFLINE");

    let filtered = get(&app, "/api/overview?kind=npu", ALICE).await;
    let resources = filtered["resources"].as_array().unwrap();
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0]["kind"], "npu");
    assert_eq!(
        filtered["nodes"][0]["resources"].as_array().unwrap().len(),
        1
    );
    assert_eq!(filtered["nodes"][1]["resources"], json!([]));
}

#[tokio::test]
async fn auto_allocation_uses_model_and_topology_and_pinning_stays_on_node() {
    let store = store();
    for (id, group) in [("0", "a"), ("1", "b"), ("2", "b")] {
        seed(&store, "alpha", "gpu", id, group);
    }
    let mut other = common::resource("alpha", "gpu", "3", "a");
    other.labels.insert("model".into(), "Other model".into());
    store.upsert_resource(&other).unwrap();
    seed(&store, "beta", "gpu", "3", "a");
    let app = build_router(AppState::new(store));

    let auto = post(
        &app,
        LEASES,
        BOB,
        json!({"count":2,"label_selector":{"model":"example gpu"}}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(auto["granted"], true);
    assert_eq!(auto["lease"]["node"], "alpha");
    assert_eq!(auto["lease"]["resource_ids"], json!(["1", "2"]));

    let pinned = post(
        &app,
        LEASES,
        ALICE,
        json!({"preferred_node":"beta","resource_ids":["3"],"task_name":"pinned"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(pinned["granted"], true);
    assert_eq!(pinned["lease"]["node"], "beta");
    assert_eq!(pinned["lease"]["resource_ids"], json!(["3"]));
    assert_eq!(pinned["lease"]["platform_user"], "alice");
    assert_eq!(pinned["lease"]["task_name"], "pinned");

    let denied = post(
        &app,
        LEASES,
        BOB,
        json!({"preferred_node":"beta","resource_ids":["0"]}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(denied["granted"], false);
    assert!(denied["lease"].is_null());
}

#[tokio::test]
async fn spot_preemption_replay_and_quota_preserve_one_grant() {
    let store = store();
    seed(&store, "alpha", "gpu", "0", "a");
    seed(&store, "alpha", "gpu", "1", "a");
    let app = build_router(AppState::new(store));
    let spot = post(
        &app,
        LEASES,
        BOB,
        json!({"priority":"spot","preferred_node":"alpha","resource_ids":["0"]}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(spot["lease"]["priority"], "SPOT");
    let body =
        json!({"preferred_node":"alpha","resource_ids":["0"],"idempotency_key":"rest-grant"});
    let normal = post(&app, LEASES, ALICE, body.clone(), StatusCode::OK).await;
    assert_eq!(normal["granted"], true);
    assert_eq!(
        normal["preempted_lease_ids"],
        json!([spot["lease"]["lease_id"]])
    );
    let replay = post(&app, LEASES, ALICE, body, StatusCode::OK).await;
    assert_eq!(replay["lease"], normal["lease"]);
    assert_eq!(replay["preempted_lease_ids"], json!([]));

    let denied = post(
        &app,
        LEASES,
        ALICE,
        json!({"preferred_node":"alpha","resource_ids":["1"]}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(denied["granted"], false);
    assert_eq!(denied["message"], "Concurrent lease quota reached");
    assert_eq!(
        get(&app, "/api/leases/history?user=alice", ALICE).await["history"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        get(&app, "/api/leases/history?user=bob", BOB).await["history"][0]["status"],
        "PREEMPTED"
    );
}

#[tokio::test]
async fn lease_requests_reject_invalid_payloads_and_offline_nodes() {
    let store = store();
    seed(&store, "stale", "gpu", "0", "a");
    store.record_node_heartbeat("stale", common::now()).unwrap();
    let app = build_router(AppState::new(store));

    for (body, status) in [
        ("{", StatusCode::BAD_REQUEST),
        (r#"{"count":"1"}"#, StatusCode::UNPROCESSABLE_ENTITY),
        (r#"{"count":0}"#, StatusCode::BAD_REQUEST),
    ] {
        assert_eq!(
            send(&app, "POST", LEASES, Some(ALICE), Some(body))
                .await
                .status(),
            status
        );
    }
    for body in [
        json!({}),
        json!({"preferred_node":"stale","resource_ids":["0"]}),
    ] {
        let denied = post(&app, LEASES, ALICE, body, StatusCode::OK).await;
        assert_eq!(denied["granted"], false);
        assert!(denied["lease"].is_null());
    }
    assert_eq!(
        get(&app, "/api/leases/history", ALICE).await["history"],
        json!([])
    );
}

#[tokio::test]
async fn renewal_and_release_enforce_ownership_and_update_history() {
    let store = store();
    seed(&store, "alpha", "gpu", "0", "a");
    let app = build_router(AppState::new(store));
    let outcome = post(&app, LEASES, ALICE, json!({}), StatusCode::OK).await;
    let lease = &outcome["lease"];
    let id = lease["lease_id"].as_str().unwrap();
    let renew = format!("/api/leases/{id}/renew");
    let release = format!("/api/leases/{id}/release");

    for path in [&renew, &release] {
        assert_eq!(
            post(&app, path, BOB, json!({}), StatusCode::FORBIDDEN).await["error"],
            "not lease owner"
        );
    }
    let renewed = post(
        &app,
        &renew,
        ALICE,
        json!({"add_hours":0.5}),
        StatusCode::OK,
    )
    .await;
    let expiry = |lease: &Value| {
        lease["expires_at"]
            .as_str()
            .unwrap()
            .parse::<chrono::DateTime<Utc>>()
            .unwrap()
    };
    assert_eq!(expiry(&renewed) - expiry(lease), Duration::minutes(30));
    assert_eq!(
        post(&app, &release, ADMIN, json!({}), StatusCode::OK).await,
        json!({"lease_id":id,"released":true})
    );
    assert_eq!(
        post(&app, &release, ALICE, json!({}), StatusCode::OK).await["released"],
        false
    );
    post(&app, &renew, ALICE, json!({}), StatusCode::BAD_REQUEST).await;
    let history = get(
        &app,
        "/api/leases/history?user=alice&node=alpha&kind=gpu&limit=1",
        ALICE,
    )
    .await;
    assert_eq!(history["history"][0]["lease_id"], id);
    assert_eq!(history["history"][0]["status"], "RELEASED");
    assert_eq!(
        get(&app, "/api/leases/history?node=beta", ALICE).await["history"],
        json!([])
    );
}

#[tokio::test]
async fn node_sync_reports_only_local_leases_and_resolves_bindings() {
    let store = store();
    store
        .bind_user_node("alice", "alpha", "local-alice")
        .unwrap();
    seed(&store, "beta", "gpu", "0", "a");
    let app = build_router(AppState::new(store));
    let sync = json!({"node":"alpha","resources":[common::resource("alpha", "gpu", "0", "a")]});
    assert_eq!(
        post(&app, "/api/node/sync", ADMIN, sync.clone(), StatusCode::OK).await["active_leases"],
        json!([])
    );
    let alpha = post(
        &app,
        LEASES,
        ALICE,
        json!({"preferred_node":"alpha","resource_ids":["0"]}),
        StatusCode::OK,
    )
    .await;
    let beta = post(
        &app,
        LEASES,
        BOB,
        json!({"preferred_node":"beta","resource_ids":["0"]}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(beta["granted"], true);
    let response = post(&app, "/api/node/sync", ADMIN, sync, StatusCode::OK).await;
    assert_eq!(response["active_leases"], json!([alpha["lease"]]));
    assert_eq!(response["linux_user_map"], json!({"alice":"local-alice"}));
    assert!(response["server_time"]
        .as_str()
        .unwrap()
        .parse::<chrono::DateTime<Utc>>()
        .is_ok());
}

#[tokio::test]
async fn renew_supports_negative_hours_shortening_with_floor_and_status_update() {
    let store = store();
    seed(&store, "alpha", "gpu", "0", "a");
    let app = build_router(AppState::new(store));

    let created = post(
        &app,
        LEASES,
        ALICE,
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":3.0,"task_name":"shorten-test"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(created["granted"], true);
    let id = created["lease"]["lease_id"].as_str().unwrap();
    let orig_exp: chrono::DateTime<Utc> = created["lease"]["expires_at"].as_str().unwrap().parse().unwrap();

    // -1h -> 约剩 2h，仍为 ACTIVE
    let shorter = post(
        &app,
        &format!("/api/leases/{id}/renew"),
        ALICE,
        json!({"add_hours": -1.0}),
        StatusCode::OK,
    )
    .await;
    let exp1: chrono::DateTime<Utc> = shorter["expires_at"].as_str().unwrap().parse().unwrap();
    assert_eq!((orig_exp - exp1).num_seconds(), 3600);
    assert_eq!(shorter["status"], "ACTIVE");

    // 再 -3h -> 钳制到 >= now + 60s，并转为 EXPIRING_SOON
    let clamped = post(
        &app,
        &format!("/api/leases/{id}/renew"),
        ALICE,
        json!({"add_hours": -3.0}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(clamped["status"], "EXPIRING_SOON");

    // 剩余已 <= 1min，再次 -1h 报错提示直接释放
    let err = post(
        &app,
        &format!("/api/leases/{id}/renew"),
        ALICE,
        json!({"add_hours": -1.0}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(err["error"].as_str().unwrap().contains("release it directly"));
}

#[tokio::test]
async fn feedback_board_supports_create_list_and_author_or_admin_delete() {
    let app = build_router(AppState::new(store()));

    // 空内容拒绝
    let empty = post(
        &app,
        "/api/feedback",
        ALICE,
        json!({"category":"suggestion","content":"   "}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(empty["error"].as_str().unwrap().contains("empty"));

    // alice 与 bob 发表留言
    let m1 = post(
        &app,
        "/api/feedback",
        ALICE,
        json!({"category":"feature","content":"希望支持 -1h 快捷缩短时长"}),
        StatusCode::CREATED,
    )
    .await;
    let m1_id = m1["id"].as_i64().unwrap();
    assert_eq!(m1["platform_user"], "alice");
    assert_eq!(m1["category"], "feature");

    let m2 = post(
        &app,
        "/api/feedback",
        BOB,
        json!({"category":"bug","content":"移动端按钮间距可以更宽一点"}),
        StatusCode::CREATED,
    )
    .await;
    let m2_id = m2["id"].as_i64().unwrap();

    // 列表按最新倒序返回
    let list_req = Request::builder()
        .uri("/api/feedback?limit=10")
        .header("authorization", ALICE)
        .body(Body::empty())
        .unwrap();
    let list_res = app.clone().oneshot(list_req).await.unwrap();
    assert_eq!(list_res.status(), StatusCode::OK);
    let list_body: Value = serde_json::from_slice(
        &axum::body::to_bytes(list_res.into_body(), usize::MAX).await.unwrap(),
    )
    .unwrap();
    let msgs = list_body["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0]["id"], m2_id);
    assert_eq!(msgs[1]["id"], m1_id);

    // bob 删除 alice 留言 -> 403
    let del_forbid = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/feedback/{m1_id}"))
                .header("authorization", BOB)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_forbid.status(), StatusCode::FORBIDDEN);

    // alice 删除自己的留言 -> 200
    let del_self = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/feedback/{m1_id}"))
                .header("authorization", ALICE)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_self.status(), StatusCode::OK);

    // alice 回复 bob 的留言 m2_id -> 201
    let r1 = post(
        &app,
        "/api/feedback",
        ALICE,
        json!({"parent_id": m2_id, "content": "支持，排队功能目前已经够用了"}),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(r1["parent_id"], m2_id);
    assert_eq!(r1["category"], "reply");

    // 回复不存在的 parent_id -> 400
    let bad_parent = post(
        &app,
        "/api/feedback",
        BOB,
        json!({"parent_id": 999999, "content": "不存在的主贴"}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(bad_parent["error"].as_str().unwrap().contains("not found"));

    // admin 删除 bob 的留言 m2_id -> 200，并级联删除子回复
    let del_admin = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/feedback/{m2_id}"))
                .header("authorization", ADMIN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_admin.status(), StatusCode::OK);
    let after_del = get(&app, "/api/feedback?limit=50", ALICE).await;
    assert!(after_del["messages"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn human_contested_override_requires_reason_and_extends_waiter_ttl() {
    let st = store();
    let now = Utc::now();
    st.record_node_heartbeat("alpha", now).unwrap();
    seed(&st, "alpha", "gpu", "0", "sw0");
    let app = build_router(AppState::new(st));

    let a = post(
        &app,
        "/api/leases/request",
        ALICE,
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":2.0}),
        StatusCode::OK,
    )
    .await;
    let a_id = a["lease"]["lease_id"].as_str().unwrap();

    // Bob queues behind Alice
    let b = post(
        &app,
        "/api/leases/request",
        BOB,
        json!({"preferred_node":"alpha","resource_ids":["0"],"wait_if_busy":true,"queue_ttl_hours":4.0}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(b["queued"], true);

    // Alice uses full 2h automatic contested finishing budget
    let ok = post(
        &app,
        &format!("/api/leases/{a_id}/renew"),
        ALICE,
        json!({"add_hours": 2.0}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ok["contested"], true);
    assert_eq!(ok["contested_renew_remaining_hours"], 0.0);

    // Without force_contested -> 400
    let blocked = post(
        &app,
        &format!("/api/leases/{a_id}/renew"),
        ALICE,
        json!({"add_hours": 1.0}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(blocked["error"]
        .as_str()
        .unwrap()
        .contains("contested finishing budget is exceeded"));

    // force_contested without reason -> 400
    let missing_reason = post(
        &app,
        &format!("/api/leases/{a_id}/renew"),
        ALICE,
        json!({"add_hours": 1.0, "force_contested": true, "reason": "   "}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(missing_reason["error"]
        .as_str()
        .unwrap()
        .contains("requires a non-empty reason"));

    // force_contested with human reason -> 200 & waiter extended
    let overridden = post(
        &app,
        &format!("/api/leases/{a_id}/renew"),
        ALICE,
        json!({"add_hours": 1.0, "force_contested": true, "reason": "agreed with Bob, 95% done"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(overridden["contested"], true);
    assert_eq!(overridden["contested_renew_used_hours"], 3.0);
    assert_eq!(overridden["extended_waiters"], 1);
    assert_eq!(overridden["renew_reason"], "agreed with Bob, 95% done");
}

#[tokio::test]
async fn me_exposes_node_bindings_and_default_zero_quota_is_unlimited() {
    let store = store();
    for i in 0..5 {
        seed(&store, "alpha", "gpu", &i.to_string(), "a");
    }
    seed(&store, "beta", "gpu", "0", "a");
    let app = build_router(AppState::new(store));

    // Default user created via /api/admin/users has max_concurrent = 0 (unlimited)
    post(
        &app,
        "/api/admin/users",
        ADMIN,
        json!({"platform_user": "charlie", "token": "charlie-tok"}),
        StatusCode::OK,
    )
    .await;

    post(
        &app,
        "/api/admin/bindings",
        ADMIN,
        json!({"platform_user": "charlie", "node": "alpha", "linux_username": "charlie_linux"}),
        StatusCode::OK,
    )
    .await;

    let me = get(&app, "/api/me", "Bearer charlie-tok").await;
    assert_eq!(me["platform_user"], "charlie");
    assert_eq!(me["max_concurrent"], 0);
    assert_eq!(
        me["node_bindings"],
        json!([
            {"node": "alpha", "linux_username": "charlie_linux", "is_explicit": true},
            {"node": "beta", "linux_username": "charlie", "is_explicit": false}
        ])
    );

    let admin_bindings = get(&app, "/api/admin/bindings?user=charlie", ADMIN).await;
    assert_eq!(
        admin_bindings["bindings"],
        json!([
            {"platform_user": "charlie", "node": "alpha", "linux_username": "charlie_linux"}
        ])
    );

    // Charlie can hold 5 concurrent leases without hitting the old default 4-lease quota
    for i in 0..5 {
        let granted = post(
            &app,
            LEASES,
            "Bearer charlie-tok",
            json!({"preferred_node": "alpha", "resource_ids": [i.to_string()]}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(granted["granted"], true, "lease {i} should be granted");
    }
}

#[tokio::test]
async fn long_lease_dynamic_contested_budget_and_168h_queue_ttl() {
    let st = store();
    let now = Utc::now();
    st.record_node_heartbeat("alpha", now).unwrap();
    seed(&st, "alpha", "gpu", "0", "sw0");
    let app = build_router(AppState::new(st));

    // Alice requests a 24h lease -> dynamic contested budget = max(2h, 24h * 25%) = 6h
    let a = post(
        &app,
        "/api/leases/request",
        ALICE,
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":24.0}),
        StatusCode::OK,
    )
    .await;
    let a_id = a["lease"]["lease_id"].as_str().unwrap();

    // Queue TTL > 168h is rejected; 168h is accepted
    let too_long = post(
        &app,
        "/api/leases/request",
        BOB,
        json!({"preferred_node":"alpha","resource_ids":["0"],"wait_if_busy":true,"queue_ttl_hours":169.0}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(too_long["error"]
        .as_str()
        .unwrap()
        .contains("queue_ttl_hours must be <= 168"));

    let b = post(
        &app,
        "/api/leases/request",
        BOB,
        json!({"preferred_node":"alpha","resource_ids":["0"],"wait_if_busy":true,"queue_ttl_hours":168.0}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(b["queued"], true);

    // Alice renews +4h then +2h = 6h total (within dynamic 6h budget)
    let r1 = post(
        &app,
        &format!("/api/leases/{a_id}/renew"),
        ALICE,
        json!({"add_hours": 4.0}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(r1["contested"], true);
    assert_eq!(r1["contested_renew_used_hours"], 4.0);
    assert_eq!(r1["contested_renew_remaining_hours"], 2.0);
    assert_eq!(r1["extended_waiters"], 1);

    let r2 = post(
        &app,
        &format!("/api/leases/{a_id}/renew"),
        ALICE,
        json!({"add_hours": 2.0}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(r2["contested_renew_used_hours"], 6.0);
    assert_eq!(r2["contested_renew_remaining_hours"], 0.0);

    // Exceeding 6h without force_contested is rejected
    let blocked = post(
        &app,
        &format!("/api/leases/{a_id}/renew"),
        ALICE,
        json!({"add_hours": 1.0}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let err = blocked["error"].as_str().unwrap();
    assert!(err.contains("contested finishing budget is exceeded"));
    assert!(err.contains("6.00h max"));

    // Web UI human override with non-empty reason still works beyond 6h
    let overridden = post(
        &app,
        &format!("/api/leases/{a_id}/renew"),
        ALICE,
        json!({"add_hours": 2.0, "force_contested": true, "reason": "final epoch, synced with Bob"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(overridden["contested"], true);
    assert_eq!(overridden["contested_renew_used_hours"], 8.0);
    assert_eq!(overridden["contested_renew_remaining_hours"], 0.0);
    assert_eq!(overridden["extended_waiters"], 1);
}

#[tokio::test]
async fn api_renew_rejects_subsecond_add_hours_rounding_to_zero() {
    let store = store();
    seed(&store, "alpha", "gpu", "0", "a");
    let state = AppState::new(store);
    let app = build_router(state.clone());

    let created = post(
        &app,
        LEASES,
        ALICE,
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":2.0,"task_name":"zero-round-test"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(created["granted"], true);
    let id = created["lease"]["lease_id"].as_str().unwrap();
    let orig_exp: chrono::DateTime<Utc> = created["lease"]["expires_at"].as_str().unwrap().parse().unwrap();

    for tiny in [-0.0001_f64, 0.0, 0.0001] {
        let err = post(
            &app,
            &format!("/api/leases/{id}/renew"),
            ALICE,
            json!({"add_hours": tiny}),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(
            err["error"]
                .as_str()
                .unwrap_or_default()
                .contains("rounds to 0 seconds"),
            "unexpected error for add_hours={tiny}: {err}"
        );
    }

    // Verify expires_at was not modified or extended by +60s
    let after = state
        .store
        .lock()
        .unwrap()
        .get_lease(id)
        .unwrap()
        .expect("lease still present");
    assert_eq!(after.expires_at, orig_exp);
}

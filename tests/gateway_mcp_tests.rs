mod common;

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use chrono::{DateTime, Duration, Utc};
use gpu_lease::gateway::{build_router, AppState};
use gpu_lease::store::LeaseStore;
use serde_json::{json, Value};
use tower::ServiceExt;

const ALICE: &str = "Bearer test-alice";
const BOB: &str = "Bearer test-bob";
const ADMIN: &str = "Bearer test-admin";

fn app() -> Router {
    let store = LeaseStore::open_in_memory().unwrap();
    for (user, token, admin) in [
        ("alice", "test-alice", false),
        ("bob", "test-bob", false),
        ("admin", "test-admin", true),
    ] {
        store
            .upsert_user(user, token, admin, 4, None, Utc::now())
            .unwrap();
    }

    for (node, kind, id) in [
        ("alpha", "gpu", "0"),
        ("beta", "gpu", "0"),
        ("beta", "gpu", "1"),
        ("beta", "npu", "0"),
        ("stale", "gpu", "0"),
    ] {
        store
            .upsert_resource(&common::resource(node, kind, id, "switch"))
            .unwrap();
        let heartbeat = if node == "stale" {
            common::now()
        } else {
            Utc::now()
        };
        store.record_node_heartbeat(node, heartbeat).unwrap();
    }
    build_router(AppState::new(store))
}

async fn send(app: &Router, auth: Option<&str>, body: Value) -> Response {
    let mut request = Request::post("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream");
    if let Some(auth) = auth {
        request = request.header(header::AUTHORIZATION, auth);
    }
    app.clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap()
}

async fn read_json(response: Response, status: StatusCode) -> Value {
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let actual = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(actual, status, "{}", String::from_utf8_lossy(&bytes));
    serde_json::from_slice(&bytes).unwrap()
}

async fn rpc(app: &Router, auth: &str, method: &str, params: Value) -> Value {
    let id = "gateway-test";
    let response = send(
        app,
        Some(auth),
        json!({
            "jsonrpc": "2.0", "id": id, "method": method, "params": params
        }),
    )
    .await;
    let envelope = read_json(response, StatusCode::OK).await;
    assert_eq!(envelope["jsonrpc"], "2.0");
    assert_eq!(envelope["id"], id);
    assert_ne!(
        envelope.get("error").is_some(),
        envelope.get("result").is_some()
    );
    envelope
}

async fn call(app: &Router, auth: &str, name: &str, args: Value) -> Value {
    let envelope = rpc(
        app,
        auth,
        "tools/call",
        json!({"name":name,"arguments":args}),
    )
    .await;
    assert!(envelope.get("error").is_none(), "{envelope}");
    let result = &envelope["result"];
    assert_eq!(result["isError"], false);
    assert_eq!(result["content"].as_array().unwrap().len(), 1);
    assert_eq!(result["content"][0]["type"], "text");
    serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn initializes_accepts_notification_and_answers_ping() {
    let app = app();
    let result = rpc(
        &app,
        ALICE,
        "initialize",
        json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name":"integration test","version":"1"}
        }),
    )
    .await;
    assert_eq!(result["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(result["result"]["capabilities"], json!({"tools": {}}));
    assert_eq!(
        result["result"]["serverInfo"],
        json!({"name": "gpu-lease", "version": env!("CARGO_PKG_VERSION")})
    );
    let instructions = result["result"]["instructions"]
        .as_str()
        .expect("initialize should return MCP server instructions");
    assert!(instructions.contains("resource_overview"));
    assert!(instructions.contains("resource_request"));
    assert!(instructions.contains("defaults to `\"exclusive\"`"));
    assert!(instructions.contains("gpu-lease-wait"));
    assert!(instructions.contains("wait_if_busy"));
    assert!(instructions.contains("resource_release"));
    assert!(instructions.contains("--max-time"));
    assert!(instructions.contains("code 28"));
    let initialized = send(
        &app,
        Some(ALICE),
        json!({
            "jsonrpc":"2.0","method":"notifications/initialized"
        }),
    )
    .await;
    assert_eq!(initialized.status(), StatusCode::ACCEPTED);
    assert!(to_bytes(initialized.into_body(), 1024)
        .await
        .unwrap()
        .is_empty());

    let ping = send(
        &app,
        Some(ALICE),
        json!({"jsonrpc":"2.0","id":42,"method":"ping"}),
    )
    .await;
    assert_eq!(
        read_json(ping, StatusCode::OK).await,
        json!({"jsonrpc":"2.0","id":42,"result":{}})
    );
}

#[tokio::test]
async fn lists_every_tool_with_object_input_schemas() {
    let app = app();
    let envelope = rpc(&app, ALICE, "tools/list", json!({})).await;
    let tools = envelope["result"]["tools"].as_array().unwrap();
    let mut names: Vec<_> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "resource_cancel_reservation",
            "resource_history",
            "resource_overview",
            "resource_release",
            "resource_renew",
            "resource_request",
            "resource_reserve"
        ]
    );
    let req_tool = tools
        .iter()
        .find(|t| t["name"] == "resource_request")
        .unwrap();
    let wait_desc = req_tool["inputSchema"]["properties"]["wait_if_busy"]["description"]
        .as_str()
        .unwrap();
    assert!(wait_desc.contains("finishing budget of max(2h, 25% of initial duration)"));
    assert!(!wait_desc.contains("blocks another user's holder renewals"));
    assert_eq!(
        req_tool["inputSchema"]["properties"]["queue_ttl_hours"]["default"],
        json!(24.0)
    );
    let ttl_desc = req_tool["inputSchema"]["properties"]["queue_ttl_hours"]["description"]
        .as_str()
        .unwrap();
    assert!(ttl_desc.contains("default 24h, max 168h"));
    for tool in tools {
        assert_eq!(tool["inputSchema"]["type"], "object");
        assert!(tool["description"]
            .as_str()
            .is_some_and(|value| !value.is_empty()));
        match tool["name"].as_str().unwrap() {
            "resource_request" => {
                let props = &tool["inputSchema"]["properties"];
                assert_eq!(
                    props["priority"]["enum"],
                    json!(["normal", "spot", "high"])
                );
                assert_eq!(props["resource_ids"]["items"]["type"], "string");
            }
            "resource_renew" | "resource_release" => {
                assert_eq!(tool["inputSchema"]["required"], json!(["lease_id"]))
            }
            _ => {}
        }
    }
}

#[tokio::test]
async fn rejects_bad_bearer_credentials_and_invalid_rpc_requests() {
    let app = app();
    let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/list"});
    for (auth, error) in [
        (None, "missing Authorization: Bearer <token>"),
        (
            Some("Basic test-alice"),
            "missing Authorization: Bearer <token>",
        ),
        (Some("Bearer invalid"), "invalid token"),
        (Some("Bearer "), "invalid token"),
    ] {
        let response = send(&app, auth, request.clone()).await;
        assert_eq!(
            read_json(response, StatusCode::UNAUTHORIZED).await,
            json!({"error":error})
        );
    }

    for invalid in [
        json!({"jsonrpc":"1.0","id":1,"method":"ping"}),
        json!({"id":1,"method":"ping"}),
        json!({"jsonrpc":"2.0","id":[],"method":"ping"}),
    ] {
        let response = send(&app, Some(ALICE), invalid).await;
        let error = read_json(response, StatusCode::OK).await;
        assert_eq!(error["jsonrpc"], "2.0");
        assert_eq!(error.get("id"), Some(&Value::Null));
        assert_eq!(error["error"]["code"], -32600);
    }
}

#[tokio::test]
async fn rejects_unknown_methods_tools_and_invalid_argument_types() {
    let app = app();
    let method = rpc(&app, ALICE, "unsupported", json!({})).await;
    assert_eq!(method["error"]["code"], -32601);
    for params in [
        json!({}),
        json!({"name":"unsupported"}),
        json!({"name":"resource_request","arguments":[]}),
        json!({"name":"resource_request","arguments":{"count":-1}}),
        json!({"name":"resource_request","arguments":{"resource_ids":[0]}}),
        json!({"name":"resource_renew","arguments":{"lease_id":"x","add_hours":"1"}}),
        json!({"name":"resource_release","arguments":{}}),
        json!({"name":"resource_history","arguments":{"limit":"1"}}),
        json!({"name":"resource_overview","arguments":{"kind":1}}),
    ] {
        let response = rpc(&app, ALICE, "tools/call", params.clone()).await;
        assert_eq!(response["error"]["code"], -32602, "{params}: {response}");
    }
    let invalid_count = call(&app, ALICE, "resource_request", json!({"count":0})).await;
    assert_eq!(invalid_count["granted"], false);
    assert!(invalid_count["error"].as_str().unwrap().contains("count"));
    assert_eq!(
        call(&app, ALICE, "resource_history", json!({})).await["history"],
        json!([])
    );
}

#[tokio::test]
async fn overview_filters_resource_kind_and_reports_online_state() {
    let app = app();
    let overview = call(&app, ALICE, "resource_overview", json!({"kind":"npu"})).await;
    let nodes = overview["nodes"].as_array().unwrap();
    let beta = nodes.iter().find(|node| node["node"] == "beta").unwrap();
    let stale = nodes.iter().find(|node| node["node"] == "stale").unwrap();
    assert_eq!(beta["online"], true);
    assert_eq!(beta["resources"].as_array().unwrap().len(), 1);
    assert_eq!(beta["resources"][0]["kind"], "npu");
    assert_eq!(beta["resources"][0]["availability"], "FREE");
    assert_eq!(stale["online"], false);
    assert_eq!(stale["resources"], json!([]));
}

#[tokio::test]
async fn exact_pinning_preempts_spot_and_replay_returns_same_lease() {
    let app = app();
    let spot = call(
        &app,
        BOB,
        "resource_request",
        json!({
            "preferred_node":"beta","resource_ids":["0"],"priority":"spot"
        }),
    )
    .await;
    assert_eq!(spot["granted"], true);
    assert_eq!(spot["lease"]["priority"], "SPOT");

    let pin = json!({"preferred_node":"beta","resource_ids":["0"],"idempotency_key":"mcp-pin"});
    let normal = call(&app, ALICE, "resource_request", pin.clone()).await;
    assert_eq!(normal["granted"], true);
    assert_eq!(normal["lease"]["node"], "beta");
    assert_eq!(normal["lease"]["resource_ids"], json!(["0"]));
    assert_eq!(normal["lease"]["platform_user"], "alice");
    assert_eq!(
        normal["preempted_lease_ids"],
        json!([spot["lease"]["lease_id"]])
    );
    let replay = call(&app, ALICE, "resource_request", pin.clone()).await;
    assert_eq!(replay["lease"], normal["lease"]);
    assert_eq!(replay["preempted_lease_ids"], json!([]));
    let collision = call(&app, BOB, "resource_request", pin).await;
    assert_eq!(collision["granted"], false);
    assert!(collision["lease"].is_null());

    let history = call(
        &app,
        ALICE,
        "resource_history",
        json!({"user":"bob","node":"beta","kind":"gpu","limit":1}),
    )
    .await;
    assert_eq!(history["history"].as_array().unwrap().len(), 1);
    assert_eq!(history["history"][0]["status"], "PREEMPTED");
}

#[tokio::test]
async fn lease_mutations_enforce_ownership_and_allow_administrator() {
    let app = app();
    let grant = call(
        &app,
        ALICE,
        "resource_request",
        json!({"task_name":"mcp lifecycle"}),
    )
    .await;
    assert_eq!(grant["granted"], true);
    let lease = &grant["lease"];
    assert_eq!(lease["task_name"], "mcp lifecycle");
    let id = &lease["lease_id"];
    for tool in ["resource_renew", "resource_release"] {
        let response = rpc(
            &app,
            BOB,
            "tools/call",
            json!({"name":tool,"arguments":{"lease_id":id}}),
        )
        .await;
        assert_eq!(
            response["error"],
            json!({"code":-32000,"message":"not lease owner"})
        );
    }
    let before = call(&app, ALICE, "resource_history", json!({"user":"alice"})).await;
    assert_eq!(before["history"], json!([lease]));
    let renewed = call(
        &app,
        ALICE,
        "resource_renew",
        json!({"lease_id":id,"add_hours":0.5}),
    )
    .await;
    let expiry = |lease: &Value| {
        lease["expires_at"]
            .as_str()
            .unwrap()
            .parse::<DateTime<Utc>>()
            .unwrap()
    };
    assert_eq!(renewed["lease_id"], *id);
    assert_eq!(expiry(&renewed) - expiry(lease), Duration::minutes(30));

    let args = json!({"lease_id":id});
    assert_eq!(
        call(&app, ADMIN, "resource_release", args.clone()).await["released"],
        true
    );
    assert_eq!(
        call(&app, ALICE, "resource_release", args.clone()).await["released"],
        false
    );
    assert_eq!(
        call(&app, ALICE, "resource_renew", args).await["renewed"],
        false
    );
    let history = call(&app, ALICE, "resource_history", json!({"user":"alice"})).await;
    assert_eq!(history["history"][0]["status"], "RELEASED");
}

#[tokio::test]
async fn mcp_wait_queue_blocks_renewal_promotes_fifo_and_supports_cancel() {
    let app = app();
    // Alice holds alpha#0
    let a = call(
        &app,
        ALICE,
        "resource_request",
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":1.0,"task_name":"holder"}),
    )
    .await;
    assert_eq!(a["granted"], true);
    let a_id = a["lease"]["lease_id"].as_str().unwrap().to_string();

    // Spot cannot enter wait queue
    let spot_q = call(
        &app,
        BOB,
        "resource_request",
        json!({"preferred_node":"alpha","resource_ids":["0"],"priority":"spot","wait_if_busy":true}),
    )
    .await;
    assert_eq!(spot_q["granted"], false);
    assert!(spot_q.get("queued").is_none());

    // Bob queues for alpha#0 (with 0 new MCP tools!)
    let b = call(
        &app,
        BOB,
        "resource_request",
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":2.0,"wait_if_busy":true,"queue_ttl_hours":1.0,"task_name":"waiter-1"}),
    )
    .await;
    assert_eq!(b["granted"], false);
    assert_eq!(b["queued"], true);
    assert_eq!(b["lease"]["status"], "QUEUED");
    assert_eq!(b["queue_position"], 1);
    assert!(b["estimated_available_at"].as_str().is_some());
    let b_watch = b["watch_url"].as_str().unwrap();
    let b_actions = b["next_actions"].as_array().unwrap();
    assert!(b_actions[0]
        .as_str()
        .unwrap()
        .contains(&format!("curl -sSN \"{b_watch}&mode=stream\"")));
    assert!(!b_actions[0]
        .as_str()
        .unwrap()
        .contains("Poll resource_overview"));
    let b_id = b["lease"]["lease_id"].as_str().unwrap().to_string();
    assert!(b_actions[1]
        .as_str()
        .unwrap()
        .contains(&format!("resource_release(lease_id='{b_id}')")));

    // Overview shows queued_leases separately from active_leases
    let ov = call(&app, BOB, "resource_overview", json!({"kind":"gpu"})).await;
    assert_eq!(ov["queued_leases"].as_array().unwrap().len(), 1);
    assert_eq!(ov["queued_leases"][0]["lease_id"], b_id);
    let waiter_exp_before = ov["queued_leases"][0]["expires_at"]
        .as_str()
        .unwrap()
        .to_string();

    // Semi-voluntary contested renewal: Alice can extend up to 2h total with optional reason,
    // and Bob's queue TTL is auto-extended by the same duration.
    let contested_ok = call(
        &app,
        ALICE,
        "resource_renew",
        json!({"lease_id":a_id,"add_hours":1.5,"reason":"final eval ~60m"}),
    )
    .await;
    assert_eq!(contested_ok["lease_id"], a_id);
    assert_eq!(contested_ok["contested"], true);
    assert_eq!(contested_ok["contested_renew_used_hours"], 1.5);
    assert_eq!(contested_ok["contested_renew_remaining_hours"], 0.5);
    assert_eq!(contested_ok["extended_waiters"], 1);
    assert_eq!(contested_ok["renew_reason"], "final eval ~60m");

    let ov_after_extend = call(&app, BOB, "resource_overview", json!({"kind":"gpu"})).await;
    let waiter_exp_after = ov_after_extend["queued_leases"][0]["expires_at"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        waiter_exp_after > waiter_exp_before,
        "waiter queue_ttl should auto-extend when holder uses contested finishing extension"
    );
    assert_eq!(
        ov_after_extend["active_leases"][0]["contested_renew_hours"],
        1.5
    );
    assert_eq!(
        ov_after_extend["active_leases"][0]["renew_reason"],
        "final eval ~60m"
    );

    // Exceeding the 2h contested budget on MCP is rejected (must release or let human override on Web UI)
    let blocked_renew = call(
        &app,
        ALICE,
        "resource_renew",
        json!({"lease_id":a_id,"add_hours":1.0}),
    )
    .await;
    assert_eq!(blocked_renew["renewed"], false);
    assert!(blocked_renew["error"]
        .as_str()
        .unwrap()
        .contains("waiting in queue"));
    assert!(blocked_renew["error"]
        .as_str()
        .unwrap()
        .contains("Web UI"));

    // Alice releases -> Bob is automatically promoted to ACTIVE
    let rel = call(&app, ALICE, "resource_release", json!({"lease_id":a_id})).await;
    assert_eq!(rel["released"], true);
    assert_eq!(rel["promoted_lease_ids"], json!([b_id]));

    let ov2 = call(&app, BOB, "resource_overview", json!({"kind":"gpu"})).await;
    assert_eq!(ov2["queued_leases"].as_array().unwrap().len(), 0);
    assert_eq!(ov2["active_leases"].as_array().unwrap().len(), 1);
    assert_eq!(ov2["active_leases"][0]["lease_id"], b_id);
    assert_eq!(ov2["active_leases"][0]["status"], "ACTIVE");

    // Alice queues and cancels via resource_release
    let a_q = call(
        &app,
        ALICE,
        "resource_request",
        json!({"preferred_node":"alpha","resource_ids":["0"],"wait_if_busy":true}),
    )
    .await;
    assert_eq!(a_q["queued"], true);
    let a_qid = a_q["lease"]["lease_id"].as_str().unwrap().to_string();
    let cancel = call(&app, ALICE, "resource_release", json!({"lease_id":a_qid})).await;
    assert_eq!(cancel["released"], true);
    assert!(cancel.get("promoted_lease_ids").is_none());

    // Now Bob can renew freely since queue is empty
    let ok_renew = call(
        &app,
        BOB,
        "resource_renew",
        json!({"lease_id":b_id,"add_hours":1.0}),
    )
    .await;
    assert_eq!(ok_renew["lease_id"], b_id);
}

#[tokio::test]
async fn mcp_hardening_rejects_bad_json_ids_durations_priority_and_scopes_idempotency() {
    let app = app();

    // 1. Raw malformed JSON -> -32700 Parse error
    let raw_req = Request::post("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, ALICE)
        .body(Body::from("{not-valid-json"))
        .unwrap();
    let raw_resp = app.clone().oneshot(raw_req).await.unwrap();
    let parse_err = read_json(raw_resp, StatusCode::OK).await;
    assert_eq!(parse_err["error"]["code"], -32700);

    // 2. Explicit id:null, fractional id, or missing id on mutating tools/call -> -32600 and NO mutation
    for bad in [
        json!({"jsonrpc":"2.0","id":null,"method":"tools/call","params":{"name":"resource_request","arguments":{"preferred_node":"alpha","resource_ids":["0"]}}}),
        json!({"jsonrpc":"2.0","id":1.5,"method":"tools/call","params":{"name":"resource_request","arguments":{"preferred_node":"alpha","resource_ids":["0"]}}}),
        json!({"jsonrpc":"2.0","method":"tools/call","params":{"name":"resource_request","arguments":{"preferred_node":"alpha","resource_ids":["0"]}}}),
    ] {
        let resp = send(&app, Some(ALICE), bad).await;
        let body = read_json(resp, StatusCode::OK).await;
        assert_eq!(body["error"]["code"], -32600);
    }
    let ov = call(&app, ALICE, "resource_overview", json!({"kind":"gpu"})).await;
    assert_eq!(ov["active_leases"].as_array().unwrap().len(), 0);

    // 3. Invalid hours / add_hours / oversized task_name / priority typo -> -32602
    let spot = call(
        &app,
        BOB,
        "resource_request",
        json!({"preferred_node":"alpha","resource_ids":["0"],"priority":"spot"}),
    )
    .await;
    assert_eq!(spot["granted"], true);

    for bad_args in [
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":-1.0}),
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":0.0}),
        json!({"preferred_node":"alpha","resource_ids":["0"],"hours":200.0}),
        json!({"preferred_node":"alpha","resource_ids":["0"],"priority":"spott"}),
        json!({"preferred_node":"alpha","resource_ids":["0"],"task_name":"x".repeat(200)}),
    ] {
        let resp = rpc(
            &app,
            ALICE,
            "tools/call",
            json!({"name":"resource_request","arguments":bad_args}),
        )
        .await;
        assert_eq!(resp["error"]["code"], -32602, "{resp}");
    }
    // Spot lease must remain untouched after rejected requests
    let ov_after = call(&app, BOB, "resource_overview", json!({"kind":"gpu"})).await;
    assert_eq!(ov_after["active_leases"].as_array().unwrap().len(), 1);
    assert_eq!(ov_after["active_leases"][0]["status"], "ACTIVE");

    // Negative / zero / over-limit add_hours rejected
    let spot_id = spot["lease"]["lease_id"].as_str().unwrap();
    for bad_add in [-1.0, 0.0, 200.0] {
        let resp = rpc(
            &app,
            BOB,
            "tools/call",
            json!({"name":"resource_renew","arguments":{"lease_id":spot_id,"add_hours":bad_add}}),
        )
        .await;
        assert_eq!(resp["error"]["code"], -32602, "{resp}");
    }

    // 4. Per-user scoped idempotency_key: Alice and Bob can reuse the same key on different free GPUs
    let a_idem = call(
        &app,
        ALICE,
        "resource_request",
        json!({"preferred_node":"beta","resource_ids":["0"],"idempotency_key":"shared-key-1"}),
    )
    .await;
    let b_idem = call(
        &app,
        BOB,
        "resource_request",
        json!({"preferred_node":"beta","resource_ids":["1"],"idempotency_key":"shared-key-1"}),
    )
    .await;
    assert_eq!(a_idem["granted"], true);
    assert_eq!(b_idem["granted"], true);
    assert_ne!(a_idem["lease"]["lease_id"], b_idem["lease"]["lease_id"]);
}

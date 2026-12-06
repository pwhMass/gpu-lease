use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use crate::model::{
    NodeSyncRequest, NodeSyncResponse, Priority, RequestParams, ShareMode, UserRecord,
};
use crate::store::LeaseStore;

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Mutex<LeaseStore>>,
}

impl AppState {
    pub fn new(store: LeaseStore) -> Self {
        Self {
            store: Arc::new(Mutex::new(store)),
        }
    }
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index_html))
        .route("/health", get(health))
        .route("/api/me", get(api_me))
        // 供外部独立 LLM 网关 / Caddy forward_auth 复用同一把个人 Token
        .route("/api/auth/verify", get(api_auth_verify))
        // 租约控制 API
        .route("/api/overview", get(api_overview))
        .route("/api/leases/history", get(api_lease_history))
        .route("/api/leases/request", post(api_request_lease))
        .route("/api/leases/:id/renew", post(api_renew_lease))
        .route("/api/leases/:id/release", post(api_release_lease))
        // 服务优化留言板 API
        .route("/api/feedback", get(api_list_feedback).post(api_add_feedback))
        .route("/api/feedback/:id", delete(api_delete_feedback))
        // 节点 Pull-only 同步接口（上报资源 + 拉取本机期望状态）
        .route("/api/node/sync", post(api_node_sync))
        // 管理员 API（用户持久化、账号绑定）
        .route("/api/admin/users", post(api_admin_upsert_user))
        .route("/api/admin/bindings", post(api_admin_bind_user))
        // 极简标准 MCP Streamable HTTP (JSON-RPC 2.0)
        .route("/mcp", get(mcp_info).post(mcp_handler))
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn index_html() -> Html<&'static str> {
    Html(include_str!("web.html"))
}

async fn mcp_info() -> impl IntoResponse {
    Json(json!({
        "name": "gpu-lease",
        "transport": "streamable-http",
        "hint": "POST JSON-RPC 2.0 requests with Authorization: Bearer <token>"
    }))
}

async fn api_me(State(state): State<AppState>, headers: HeaderMap) -> Response {
    match authenticate(&state, &headers) {
        Ok(user) => Json(user).into_response(),
        Err(r) => r,
    }
}

async fn health() -> impl IntoResponse {
    Json(json!({"status": "ok"}))
}

fn extract_bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
        .map(str::trim)
}

fn authenticate(state: &AppState, headers: &HeaderMap) -> Result<UserRecord, Response> {
    let Some(token) = extract_bearer(headers) else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "missing Authorization: Bearer <token>"})),
        )
            .into_response());
    };
    let store = state.store.lock().expect("lock store");
    match store.auth_by_token(token) {
        Ok(Some(user)) => Ok(user),
        Ok(None) => Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "invalid token"})),
        )
            .into_response()),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response()),
    }
}

fn require_admin(state: &AppState, headers: &HeaderMap) -> Result<UserRecord, Response> {
    let user = authenticate(state, headers)?;
    if !user.is_admin {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({"error": "admin privilege required"})),
        )
            .into_response());
    }
    Ok(user)
}

// --- ForwardAuth / 外部独立网关鉴权复用 ---

async fn api_auth_verify(State(state): State<AppState>, headers: HeaderMap) -> Response {
    match authenticate(&state, &headers) {
        Ok(user) => (
            StatusCode::OK,
            [("X-Lab-User", user.platform_user.clone())],
            Json(json!({
                "ok": true,
                "platform_user": user.platform_user,
                "is_admin": user.is_admin
            })),
        )
            .into_response(),
        Err(r) => r,
    }
}

// --- 节点 Pull-only 同步 ---

async fn api_node_sync(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<NodeSyncRequest>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let store = state.store.lock().expect("lock store");
    let now = Utc::now();
    let _ = store.record_node_heartbeat(&req.node, now);
    for res in &req.resources {
        if let Err(e) = store.upsert_resource(res) {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": format!("upsert resource failed: {e}")})),
            )
                .into_response();
        }
        let tel = req
            .telemetry
            .get(&format!("{}:{}", res.kind, res.resource_id))
            .or_else(|| req.telemetry.get(&res.resource_id));
        if let Some(t) = tel {
            let _ = store.update_resource_telemetry(&res.node, &res.kind, &res.resource_id, Some(t));
        }
    }

    let _ = store.tick(now);

    let active_leases: Vec<_> = store
        .list_active_leases()
        .unwrap_or_default()
        .into_iter()
        .filter(|l| l.node == req.node)
        .collect();

    let mut linux_user_map = BTreeMap::new();
    for lease in &active_leases {
        if !linux_user_map.contains_key(&lease.platform_user) {
            let mapped = store
                .resolve_linux_user(&lease.platform_user, &req.node)
                .unwrap_or_else(|_| lease.platform_user.clone());
            linux_user_map.insert(lease.platform_user.clone(), mapped);
        }
    }

    Json(NodeSyncResponse {
        node: req.node,
        server_time: now,
        active_leases,
        linux_user_map,
    })
    .into_response()
}

// --- REST API ---

#[derive(Deserialize)]
struct OverviewQuery {
    kind: Option<String>,
}

async fn api_overview(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<OverviewQuery>,
) -> Response {
    let _user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let store = state.store.lock().expect("lock store");
    let now = Utc::now();
    let nodes = store
        .build_node_overviews(query.kind.as_deref(), now)
        .unwrap_or_default();
    let resources = store
        .list_resources(query.kind.as_deref())
        .unwrap_or_default();
    let leases = store.list_active_leases().unwrap_or_default();
    Json(json!({
        "nodes": nodes,
        "resources": resources,
        "active_leases": leases,
    }))
    .into_response()
}

#[derive(Deserialize)]
struct HistoryQuery {
    user: Option<String>,
    node: Option<String>,
    kind: Option<String>,
    limit: Option<usize>,
}

async fn api_lease_history(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HistoryQuery>,
) -> Response {
    let _user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let store = state.store.lock().expect("lock store");
    match store.list_lease_history(
        q.user.as_deref(),
        q.node.as_deref(),
        q.kind.as_deref(),
        q.limit.unwrap_or(50),
    ) {
        Ok(leases) => Json(json!({ "history": leases })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct ApiRequestBody {
    #[serde(default = "default_kind")]
    kind: String,
    #[serde(default)]
    count: Option<usize>,
    #[serde(default = "default_hours")]
    hours: f64,
    #[serde(default = "default_priority")]
    priority: String,
    task_name: Option<String>,
    #[serde(default)]
    label_selector: BTreeMap<String, String>,
    preferred_node: Option<String>,
    #[serde(default)]
    resource_ids: Option<Vec<String>>,
    #[serde(default)]
    share_mode: Option<String>,
    #[serde(default)]
    vram_gb: Option<u32>,
    idempotency_key: Option<String>,
}

impl ApiRequestBody {
    fn resolved_count(&self) -> usize {
        self.count.unwrap_or_else(|| {
            self.resource_ids
                .as_ref()
                .filter(|ids| !ids.is_empty())
                .map_or(1, Vec::len)
        })
    }

    fn resolved_share_mode(&self) -> Result<ShareMode, String> {
        match self.share_mode.as_deref() {
            None => Ok(ShareMode::Exclusive),
            Some(raw) => ShareMode::parse(raw).ok_or_else(|| {
                format!("invalid share_mode '{raw}': expected 'exclusive' or 'shared'")
            }),
        }
    }
}

fn default_kind() -> String {
    "gpu".into()
}
fn default_hours() -> f64 {
    2.0
}
fn default_priority() -> String {
    "normal".into()
}

async fn api_request_lease(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiRequestBody>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let share_mode = match body.resolved_share_mode() {
        Ok(m) => m,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response();
        }
    };
    let priority = Priority::parse(&body.priority);
    if priority == Priority::High && !user.is_admin {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "high priority requires admin role"})),
        )
            .into_response();
    }
    let count = body.resolved_count();
    let mut store = state.store.lock().expect("lock store");
    let res = store.request_lease(
        &RequestParams {
            platform_user: user.platform_user,
            kind: body.kind,
            count,
            duration_secs: (body.hours * 3600.0) as i64,
            priority,
            task_name: body.task_name.unwrap_or_else(|| "experiment".into()),
            label_selector: body.label_selector,
            preferred_node: body.preferred_node,
            resource_ids: body.resource_ids,
            share_mode,
            vram_gb: body.vram_gb,
            idempotency_key: body.idempotency_key,
        },
        Utc::now(),
    );
    match res {
        Ok(outcome) => Json(outcome).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
struct ApiRenewBody {
    #[serde(default = "default_add_hours")]
    add_hours: f64,
}
fn default_add_hours() -> f64 {
    1.0
}

async fn api_renew_lease(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<ApiRenewBody>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let store = state.store.lock().expect("lock store");
    if let Ok(Some(existing)) = store.get_lease(&id) {
        if existing.platform_user != user.platform_user && !user.is_admin {
            return (StatusCode::FORBIDDEN, Json(json!({"error": "not lease owner"})))
                .into_response();
        }
    }
    if !body.add_hours.is_finite() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "add_hours must be a finite number"})),
        )
            .into_response();
    }
    let delta_secs = (body.add_hours * 3600.0).round() as i64;
    let res = if body.add_hours < 0.0 {
        store.adjust_lease_duration(&id, delta_secs, Utc::now())
    } else {
        store.renew_lease(&id, delta_secs, Utc::now())
    };
    match res {
        Ok(lease) => Json(lease).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
struct FeedbackQuery {
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct FeedbackCreateBody {
    #[serde(default = "default_feedback_category")]
    category: String,
    content: String,
}

fn default_feedback_category() -> String {
    "suggestion".into()
}

async fn api_list_feedback(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<FeedbackQuery>,
) -> Response {
    if let Err(r) = authenticate(&state, &headers) {
        return r;
    }
    let store = state.store.lock().expect("lock store");
    match store.list_feedback(q.limit.unwrap_or(50)) {
        Ok(messages) => Json(json!({"messages": messages})).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn api_add_feedback(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<FeedbackCreateBody>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let store = state.store.lock().expect("lock store");
    match store.add_feedback(&user.platform_user, &body.category, &body.content, Utc::now()) {
        Ok(msg) => (StatusCode::CREATED, Json(msg)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

async fn api_delete_feedback(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let store = state.store.lock().expect("lock store");
    match store.delete_feedback(id, &user.platform_user, user.is_admin) {
        Ok(deleted) => Json(json!({"id": id, "deleted": deleted})).into_response(),
        Err(e) if e.to_string().contains("forbidden") => (
            StatusCode::FORBIDDEN,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

async fn api_release_lease(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let store = state.store.lock().expect("lock store");
    if let Ok(Some(existing)) = store.get_lease(&id) {
        if existing.platform_user != user.platform_user && !user.is_admin {
            return (StatusCode::FORBIDDEN, Json(json!({"error": "not lease owner"})))
                .into_response();
        }
    }
    match store.release_lease(&id) {
        Ok(released) => Json(json!({"lease_id": id, "released": released})).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
struct AdminUpsertUserBody {
    platform_user: String,
    token: String,
    #[serde(default)]
    is_admin: bool,
    #[serde(default = "default_max_concurrent")]
    max_concurrent: usize,
    webhook_url: Option<String>,
}
fn default_max_concurrent() -> usize {
    4
}

async fn api_admin_upsert_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<AdminUpsertUserBody>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let store = state.store.lock().expect("lock store");
    match store.upsert_user(
        &body.platform_user,
        &body.token,
        body.is_admin,
        body.max_concurrent,
        body.webhook_url.as_deref(),
        Utc::now(),
    ) {
        Ok(()) => Json(json!({"ok": true, "platform_user": body.platform_user})).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
struct AdminBindBody {
    platform_user: String,
    node: String,
    linux_username: String,
}

async fn api_admin_bind_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<AdminBindBody>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let store = state.store.lock().expect("lock store");
    match store.bind_user_node(&body.platform_user, &body.node, &body.linux_username) {
        Ok(()) => Json(json!({"ok": true})).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

// --- 极简标准 MCP Streamable HTTP (JSON-RPC 2.0) ---

#[derive(Deserialize)]
struct JsonRpcReq {
    jsonrpc: Option<String>,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Serialize)]
struct JsonRpcResp {
    jsonrpc: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Value>,
}

async fn mcp_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcReq>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };

    if req.jsonrpc.as_deref() != Some("2.0")
        || req
            .id
            .as_ref()
            .is_some_and(|id| !id.is_string() && !id.is_number())
    {
        return Json(json!({
            "jsonrpc": "2.0",
            "id": null,
            "error": {"code": -32600, "message": "invalid JSON-RPC request"}
        }))
        .into_response();
    }

    let result = match req.method.as_str() {
        "initialize" => Ok(json!({
            "protocolVersion": "2025-03-26",
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "gpu-lease", "version": env!("CARGO_PKG_VERSION") }
        })),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({
            "tools": [
                {
                    "name": "resource_overview",
                    "description": "Inspect all lab resources (GPUs, etc.) and active leases.",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "kind": { "type": "string", "description": "Optional filter, e.g. 'gpu'" } }
                    }
                },
                {
                    "name": "resource_request",
                    "description": "Request resource lease (supports exclusive or shared VRAM-budgeted mode, exact preferred_node + resource_ids targeting, or topology-aware auto allocation).",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "kind": { "type": "string", "default": "gpu" },
                            "count": { "type": "integer", "default": 1 },
                            "hours": { "type": "number", "default": 2.0 },
                            "priority": { "type": "string", "enum": ["normal", "spot"], "default": "normal", "description": "'normal' for regular usage, 'spot' for preemptible idle workloads" },
                            "share_mode": { "type": "string", "enum": ["exclusive", "shared"], "default": "exclusive", "description": "Use 'exclusive' for whole GPU ownership or 'shared' to co-share a GPU within VRAM budget & slot cap" },
                            "vram_gb": { "type": "integer", "minimum": 0, "description": "Optional estimated VRAM budget in GB when share_mode is 'shared'" },
                            "task_name": { "type": "string" },
                            "idempotency_key": { "type": "string" },
                            "preferred_node": { "type": "string", "description": "Pin to a specific machine, e.g. 'gpu-node-3'" },
                            "resource_ids": { "type": "array", "items": { "type": "string" }, "description": "Pin exact GPU IDs on preferred_node, e.g. ['0']" },
                            "label_selector": { "type": "object" }
                        }
                    }
                },
                {
                    "name": "resource_history",
                    "description": "Query lease history (active & released), filterable by user, node, and kind.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "user": { "type": "string" },
                            "node": { "type": "string" },
                            "kind": { "type": "string" },
                            "limit": { "type": "integer", "default": 20 }
                        }
                    }
                },
                {
                    "name": "resource_renew",
                    "description": "Renew an existing active or expiring lease.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "lease_id": { "type": "string" },
                            "add_hours": { "type": "number", "default": 1.0 }
                        },
                        "required": ["lease_id"]
                    }
                },
                {
                    "name": "resource_release",
                    "description": "Release a held lease immediately after workload finishes.",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "lease_id": { "type": "string" } },
                        "required": ["lease_id"]
                    }
                }
            ]
        })),
        "tools/call" => handle_mcp_tool_call(&state, &user, &req.params),
        other => Err(json!({"code": -32601, "message": format!("method not found: {other}")})),
    };

    if req.id.is_none() {
        return StatusCode::ACCEPTED.into_response();
    }

    let resp = match result {
        Ok(val) => JsonRpcResp {
            jsonrpc: "2.0",
            id: req.id,
            result: Some(val),
            error: None,
        },
        Err(err) => JsonRpcResp {
            jsonrpc: "2.0",
            id: req.id,
            result: None,
            error: Some(err),
        },
    };
    Json(resp).into_response()
}

#[derive(Deserialize)]
struct McpRenewArgs {
    lease_id: String,
    #[serde(default = "default_add_hours")]
    add_hours: f64,
}

#[derive(Deserialize)]
struct McpReleaseArgs {
    lease_id: String,
}

fn parse_mcp_arguments<T: serde::de::DeserializeOwned>(args: Value) -> Result<T, Value> {
    serde_json::from_value(args)
        .map_err(|e| json!({"code": -32602, "message": format!("invalid tool arguments: {e}")}))
}

fn check_mcp_lease_owner(store: &LeaseStore, user: &UserRecord, id: &str) -> Result<(), Value> {
    let lease = store
        .get_lease(id)
        .map_err(|_| json!({"code": -32603, "message": "failed to look up lease"}))?;
    if lease.is_some_and(|lease| lease.platform_user != user.platform_user && !user.is_admin) {
        return Err(json!({"code": -32000, "message": "not lease owner"}));
    }
    Ok(())
}

fn handle_mcp_tool_call(
    state: &AppState,
    user: &UserRecord,
    params: &Value,
) -> Result<Value, Value> {
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| json!({"code": -32602, "message": "missing tool name"}))?;
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if !args.is_object() {
        return Err(json!({"code": -32602, "message": "tool arguments must be an object"}));
    }

    let payload = match name {
        "resource_overview" => {
            let query: OverviewQuery = parse_mcp_arguments(args)?;
            let store = state.store.lock().expect("lock store");
            let now = Utc::now();
            let nodes = store
                .build_node_overviews(query.kind.as_deref(), now)
                .unwrap_or_default();
            let leases = store.list_active_leases().unwrap_or_default();
            json!({ "nodes": nodes, "active_leases": leases })
        }
        "resource_request" => {
            let body: ApiRequestBody = parse_mcp_arguments(args)?;
            let share_mode = body
                .resolved_share_mode()
                .map_err(|msg| json!({"code": -32602, "message": msg}))?;
            let priority = Priority::parse(&body.priority);
            if priority == Priority::High && !user.is_admin {
                return Err(json!({"code": -32000, "message": "high priority requires admin role"}));
            }
            let count = body.resolved_count();
            let mut store = state.store.lock().expect("lock store");
            match store.request_lease(
                &RequestParams {
                    platform_user: user.platform_user.clone(),
                    kind: body.kind,
                    count,
                    duration_secs: (body.hours * 3600.0) as i64,
                    priority,
                    task_name: body.task_name.unwrap_or_else(|| "agent-job".into()),
                    label_selector: body.label_selector,
                    preferred_node: body.preferred_node,
                    resource_ids: body.resource_ids,
                    share_mode,
                    vram_gb: body.vram_gb,
                    idempotency_key: body.idempotency_key,
                },
                Utc::now(),
            ) {
                Ok(out) => serde_json::to_value(out).unwrap_or(Value::Null),
                Err(e) => json!({"granted": false, "error": e.to_string()}),
            }
        }
        "resource_history" => {
            let query: HistoryQuery = parse_mcp_arguments(args)?;
            let store = state.store.lock().expect("lock store");
            let history = store
                .list_lease_history(
                    query.user.as_deref(),
                    query.node.as_deref(),
                    query.kind.as_deref(),
                    query.limit.unwrap_or(20),
                )
                .unwrap_or_default();
            json!({ "history": history })
        }
        "resource_renew" => {
            let args: McpRenewArgs = parse_mcp_arguments(args)?;
            let store = state.store.lock().expect("lock store");
            check_mcp_lease_owner(&store, user, &args.lease_id)?;
            match store.renew_lease(&args.lease_id, (args.add_hours * 3600.0) as i64, Utc::now()) {
                Ok(lease) => serde_json::to_value(lease).unwrap_or(Value::Null),
                Err(e) => json!({"renewed": false, "error": e.to_string()}),
            }
        }
        "resource_release" => {
            let args: McpReleaseArgs = parse_mcp_arguments(args)?;
            let store = state.store.lock().expect("lock store");
            check_mcp_lease_owner(&store, user, &args.lease_id)?;
            match store.release_lease(&args.lease_id) {
                Ok(released) => json!({"lease_id": args.lease_id, "released": released}),
                Err(e) => json!({"released": false, "error": e.to_string()}),
            }
        }
        other => {
            return Err(json!({"code": -32602, "message": format!("unknown tool: {other}")}));
        }
    };

    Ok(json!({
        "isError": false,
        "content": [{
            "type": "text",
            "text": serde_json::to_string_pretty(&payload).unwrap_or_default()
        }]
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Resource;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn test_mcp_and_node_sync_and_auth_verify() {
        let store = LeaseStore::open_in_memory().unwrap();
        let now = Utc::now();
        store
            .upsert_user("admin-node", "sk-node-admin", true, 16, None, now)
            .unwrap();
        store
            .upsert_user("zhangsan", "sk-lab-zs", false, 4, None, now)
            .unwrap();

        let app = build_router(AppState::new(store));

        // 1. Node Agent 通过 /api/node/sync 上报 GPU 0
        let mut labels = BTreeMap::new();
        labels.insert("model".into(), "RTX-PRO-6000".into());
        let sync_req = NodeSyncRequest {
            node: "node-a".into(),
            resources: vec![Resource {
                node: "node-a".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels,
                topo_group: "sw0".into(),
            }],
            telemetry: BTreeMap::new(),
        };
        let sync_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/node/sync")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-node-admin")
                    .body(Body::from(serde_json::to_string(&sync_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sync_resp.status(), StatusCode::OK);

        // 2. 外部网关通过 /api/auth/verify 复用鉴权
        let verify = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/auth/verify")
                    .header("authorization", "Bearer sk-lab-zs")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(verify.status(), StatusCode::OK);
        assert_eq!(verify.headers().get("X-Lab-User").unwrap(), "zhangsan");

        // 3. MCP resource_request 成功拿到 GPU 0
        let call_body = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "resource_request",
                "arguments": {
                    "kind": "gpu",
                    "count": 1,
                    "hours": 1.0,
                    "task_name": "mcp-test"
                }
            }
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-lab-zs")
                    .body(Body::from(call_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        let text = v["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains(r#""granted": true"#));
        assert!(text.contains(r#""platform_user": "zhangsan""#));
    }
}

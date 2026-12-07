use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Notify;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use crate::model::{
    ActionPayload, LeaseStatus, NodeSyncRequest, NodeSyncResponse, Priority, RequestParams,
    ShareMode, UserRecord,
};
use crate::store::{
    LeaseStore, MAX_LEASE_DURATION_SECS, MAX_QUEUE_TTL_SECS, MAX_TASK_NAME_CHARS,
};

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Mutex<LeaseStore>>,
    pub lease_events: Arc<Notify>,
}

impl AppState {
    pub fn new(store: LeaseStore) -> Self {
        Self {
            store: Arc::new(Mutex::new(store)),
            lease_events: Arc::new(Notify::new()),
        }
    }

    pub fn notify_lease_change(&self) {
        self.lease_events.notify_waiters();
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
        .route("/api/leases/:id/wait", get(api_wait_lease))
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

    if let Err(e) = store.tick(now) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("lease tick failed: {e}")})),
        )
            .into_response();
    }

    let all_active = match store.list_active_leases() {
        Ok(list) => list,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": format!("list active leases failed: {e}")})),
            )
                .into_response();
        }
    };
    let active_leases: Vec<_> = all_active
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
    let queued_leases = store.list_queued_leases().unwrap_or_default();
    let idle_lease_ids = LeaseStore::find_idle_lease_ids(&nodes, &leases, now);
    let contested_meta = store.list_contested_renew_meta().unwrap_or_default();
    let enriched_leases = enrich_active_leases(&leases, &idle_lease_ids, &contested_meta);
    Json(json!({
        "nodes": nodes,
        "resources": resources,
        "active_leases": enriched_leases,
        "queued_leases": queued_leases,
        "idle_lease_ids": idle_lease_ids,
    }))
    .into_response()
}

fn enrich_wake_hint(
    val: &mut Value,
    lease: &crate::model::Lease,
    now: chrono::DateTime<Utc>,
    earliest_blocker_exp: Option<chrono::DateTime<Utc>>,
) {
    let wake_at = match lease.status {
        LeaseStatus::Active | LeaseStatus::ExpiringSoon => {
            let lead = chrono::Duration::seconds(600);
            if lease.expires_at - now > lead {
                lease.expires_at - lead
            } else {
                lease.expires_at
            }
        }
        LeaseStatus::Queued => {
            let default_check = now + chrono::Duration::seconds(300);
            let max_check = now + chrono::Duration::seconds(900);
            let target = match earliest_blocker_exp {
                Some(exp) if exp > now + chrono::Duration::seconds(60) => exp.min(max_check),
                _ => default_check,
            };
            target.min(lease.expires_at)
        }
        _ => return,
    };
    let after_secs = (wake_at - now).num_seconds().max(0);
    if let Some(obj) = val.as_object_mut() {
        obj.insert("recommended_wake_at".into(), json!(wake_at.to_rfc3339()));
        obj.insert("recommended_wake_after_seconds".into(), json!(after_secs));
    }
}

fn find_earliest_blocker_expiry(
    store: &LeaseStore,
    queued: &crate::model::Lease,
    now: chrono::DateTime<Utc>,
) -> Option<chrono::DateTime<Utc>> {
    store
        .list_active_leases()
        .ok()?
        .into_iter()
        .filter(|l| {
            l.kind == queued.kind
                && l.expires_at > now
                && (queued.node.is_empty() || l.node == queued.node)
        })
        .map(|l| l.expires_at)
        .min()
}

fn enrich_active_leases(
    leases: &[crate::model::Lease],
    idle_lease_ids: &[String],
    contested_meta: &BTreeMap<String, (i64, Option<String>)>,
) -> Vec<Value> {
    leases
        .iter()
        .map(|l| {
            let mut val = serde_json::to_value(l).unwrap_or(Value::Null);
            if let Some(obj) = val.as_object_mut() {
                if let Some((secs, reason)) = contested_meta.get(&l.lease_id) {
                    if *secs > 0 {
                        obj.insert(
                            "contested_renew_hours".into(),
                            json!(((*secs as f64) / 3600.0 * 100.0).round() / 100.0),
                        );
                    }
                    if let Some(r) = reason {
                        obj.insert("renew_reason".into(), json!(r));
                    }
                }
                if idle_lease_ids.iter().any(|id| id == &l.lease_id) {
                    obj.insert("idle_warning".into(), json!(true));
                }
            }
            val
        })
        .collect()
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
    #[serde(default)]
    wait_if_busy: bool,
    #[serde(default)]
    queue_ttl_hours: Option<f64>,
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

    fn resolved_priority(&self) -> Result<Priority, String> {
        Priority::parse_strict(&self.priority).ok_or_else(|| {
            format!(
                "invalid priority '{}': expected 'normal', 'spot', or 'high'",
                self.priority
            )
        })
    }

    fn resolved_duration_secs(&self) -> Result<i64, String> {
        if !self.hours.is_finite() || self.hours <= 0.0 {
            return Err("hours must be a finite positive number".into());
        }
        let max_hours = (MAX_LEASE_DURATION_SECS / 3600) as f64;
        if self.hours > max_hours {
            return Err(format!("hours must be <= {max_hours}"));
        }
        Ok((self.hours * 3600.0).round() as i64)
    }

    fn resolved_queue_ttl_secs(&self) -> Result<Option<i64>, String> {
        let Some(ttl_h) = self.queue_ttl_hours else {
            return Ok(None);
        };
        if !ttl_h.is_finite() || ttl_h <= 0.0 {
            return Err("queue_ttl_hours must be a finite positive number".into());
        }
        let max_h = (MAX_QUEUE_TTL_SECS / 3600) as f64;
        if ttl_h > max_h {
            return Err(format!("queue_ttl_hours must be <= {max_h}"));
        }
        Ok(Some((ttl_h * 3600.0).round() as i64))
    }

    fn validated_task_name(&self, default: &str) -> Result<String, String> {
        let name = self.task_name.clone().unwrap_or_else(|| default.into());
        if name.chars().count() > MAX_TASK_NAME_CHARS {
            return Err(format!(
                "task_name exceeds maximum length of {MAX_TASK_NAME_CHARS} characters"
            ));
        }
        Ok(name)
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
    let priority = match body.resolved_priority() {
        Ok(p) => p,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response();
        }
    };
    if priority == Priority::High && !user.is_admin {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "high priority requires admin role"})),
        )
            .into_response();
    }
    let duration_secs = match body.resolved_duration_secs() {
        Ok(s) => s,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response();
        }
    };
    let queue_ttl_secs = match body.resolved_queue_ttl_secs() {
        Ok(s) => s,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response();
        }
    };
    let task_name = match body.validated_task_name("experiment") {
        Ok(t) => t,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response();
        }
    };
    let count = body.resolved_count();
    let mut store = state.store.lock().expect("lock store");
    let now = Utc::now();
    let res = store.request_lease(
        &RequestParams {
            platform_user: user.platform_user,
            kind: body.kind,
            count,
            duration_secs,
            priority,
            task_name,
            label_selector: body.label_selector,
            preferred_node: body.preferred_node,
            resource_ids: body.resource_ids,
            share_mode,
            vram_gb: body.vram_gb,
            idempotency_key: body.idempotency_key,
            wait_if_busy: body.wait_if_busy,
            queue_ttl_secs,
        },
        now,
    );
    match res {
        Ok(outcome) => {
            if outcome.granted || outcome.queued || !outcome.preempted_lease_ids.is_empty() {
                state.notify_lease_change();
            }
            let mut val = serde_json::to_value(&outcome).unwrap_or(Value::Null);
            if let Some(lease) = outcome.lease.as_ref() {
                let blocker = if lease.status == LeaseStatus::Queued {
                    find_earliest_blocker_expiry(&store, lease, now)
                } else {
                    None
                };
                enrich_wake_hint(&mut val, lease, now, blocker);
            }
            Json(val).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
struct ApiRenewBody {
    #[serde(default = "default_add_hours")]
    add_hours: f64,
    #[serde(default)]
    reason: Option<String>,
    /// 仅限 Web 面板人类操作（MCP 不暴露）：超过 2h 排队收尾封顶时需配合必填 reason 手动确认
    #[serde(default)]
    force_contested: bool,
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
    let now = Utc::now();
    let res = if body.add_hours < 0.0 {
        store.adjust_lease_duration_detailed(&id, delta_secs, body.reason.as_deref(), now)
    } else {
        store.renew_lease_with_options(
            &id,
            delta_secs,
            body.reason.as_deref(),
            body.force_contested,
            now,
        )
    };
    match res {
        Ok(outcome) => {
            state.notify_lease_change();
            let mut val = serde_json::to_value(&outcome).unwrap_or(Value::Null);
            enrich_wake_hint(&mut val, &outcome.lease, now, None);
            Json(val).into_response()
        }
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
    #[serde(default)]
    parent_id: Option<i64>,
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
    match store.add_feedback_with_parent(
        &user.platform_user,
        &body.category,
        &body.content,
        body.parent_id,
        Utc::now(),
    ) {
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
    match store.release_lease_and_promote(&id, Utc::now()) {
        Ok((released, promoted)) => {
            if released || !promoted.is_empty() {
                state.notify_lease_change();
            }
            let mut body = json!({"lease_id": id, "released": released});
            if !promoted.is_empty() {
                body["promoted_lease_ids"] = json!(promoted
                    .into_iter()
                    .map(|l| l.lease_id)
                    .collect::<Vec<_>>());
            }
            Json(body).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
struct WaitLeaseQuery {
    /// 单次长轮询超时秒数（默认 30，限制 1..=60）
    timeout: Option<u64>,
    /// 客户端若先前观察到该租约处于 QUEUED，续挂时传 true 以便晋升为 ACTIVE 时立即唤醒
    #[serde(default)]
    was_queued: bool,
}

async fn api_wait_lease(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<WaitLeaseQuery>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let timeout_secs = query.timeout.unwrap_or(30).clamp(1, 60);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    let mut seen_queued = query.was_queued;

    loop {
        let notified = state.lease_events.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let step = {
            let store = state.store.lock().expect("lock store");
            let now = Utc::now();
            match store.get_lease(&id) {
                Ok(None) => {
                    return (
                        StatusCode::NOT_FOUND,
                        Json(json!({"error": format!("lease '{}' not found", id)})),
                    )
                        .into_response();
                }
                Ok(Some(lease)) => {
                    if lease.platform_user != user.platform_user && !user.is_admin {
                        return (
                            StatusCode::FORBIDDEN,
                            Json(json!({"error": "not lease owner"})),
                        )
                            .into_response();
                    }
                    if lease.status.requires_agent_attention() {
                        let can_renew = store.can_renew_lease(&lease, now).unwrap_or(false);
                        Some(ActionPayload::from_lease(&lease, now, can_renew))
                    } else if seen_queued && lease.status == LeaseStatus::Active {
                        let can_renew = store.can_renew_lease(&lease, now).unwrap_or(true);
                        let mut payload = ActionPayload::from_lease(&lease, now, can_renew);
                        payload.next_actions = vec![
                            "Queued request promoted to ACTIVE; you can start your workload now"
                                .into(),
                        ];
                        Some(payload)
                    } else {
                        if lease.status == LeaseStatus::Queued {
                            seen_queued = true;
                        }
                        None
                    }
                }
                Err(e) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"error": e.to_string()})),
                    )
                        .into_response();
                }
            }
        };

        if let Some(payload) = step {
            return Json(payload).into_response();
        }

        let last_status = if seen_queued { "QUEUED" } else { "ACTIVE" };
        tokio::select! {
            _ = notified.as_mut() => continue,
            _ = tokio::time::sleep_until(deadline) => {
                return (
                    StatusCode::NO_CONTENT,
                    [("X-Lease-Status", last_status)],
                )
                    .into_response();
            }
        }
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

fn is_valid_jsonrpc_id(id: &Value) -> bool {
    match id {
        Value::String(_) => true,
        Value::Number(n) => n.is_i64() || n.is_u64(),
        _ => false,
    }
}

const MCP_SERVER_INSTRUCTIONS: &str = "\
Lab GPU & resource lease scheduler (gpu-lease). Follow this workflow:
1. Inspect first: call `resource_overview` before requesting to check nodes, GPU models (`labels.model`), VRAM, utilization, `UNREGISTERED_BUSY` warnings, `active_leases`, and `queued_leases`. Avoid GPUs marked `UNREGISTERED_BUSY`.
2. Request before use: call `resource_request` before running any GPU job. `share_mode` defaults to `\"exclusive\"` (whole-GPU ownership — just omit `share_mode` for normal use); only pass optional `share_mode=\"shared\"` with `vram_gb` when explicitly co-sharing a GPU for light debugging or small inference. Use `priority=\"normal\"` for regular jobs or `\"spot\"` for preemptible idle jobs. Pass a stable `idempotency_key` when retrying.
3. Targeting: filter by GPU model with `label_selector` (e.g. `{\"model\": \"RTX PRO 6000\"}`) or pin exact GPUs with `preferred_node` + `resource_ids`.
4. Wait queue: if matching GPUs are busy, set `wait_if_busy=true` (optional `queue_ttl_hours`, default 6h, max 24h, auto-cleans abandoned queues) to enter the FIFO queue. A queued response returns `granted=false` with `queued=true` (`lease.status=\"QUEUED\"`), so check `queued` or `lease.status` rather than only `granted`. Waiting caps another user's holder renewals to a 2h finishing budget (auto-extending waiters' queue TTL when used) and auto-promotes on release; check status via `resource_overview` or cancel via `resource_release(lease_id)`.
5. Lifecycle & wake-up (no extra local binary needed): `resource_request` and `resource_renew` return `recommended_wake_at` and `recommended_wake_after_seconds` (10 min before expiry for active leases, or next check point for queued requests). For long leases or queued waits, schedule a one-shot wake-up with your host's timer/scheduler at `recommended_wake_at` instead of polling or installing local tools; on wake-up, check `resource_overview`, then either `resource_renew` (free when nobody is waiting; up to 2h cumulative finishing extension with optional `reason` when another user is queued) or stop your workload and call `resource_release(lease_id)` immediately when done. (On GPU nodes with `/run/gpu-leases/$USER.json`, optional `gpu-lease-wait` is also available for local scripts.)";

async fn mcp_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };

    let parsed: Value = match serde_json::from_slice(&raw_body) {
        Ok(v) => v,
        Err(_) => {
            return Json(json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": {"code": -32700, "message": "parse error: invalid JSON"}
            }))
            .into_response();
        }
    };

    let Some(obj) = parsed.as_object() else {
        return Json(json!({
            "jsonrpc": "2.0",
            "id": null,
            "error": {"code": -32600, "message": "invalid JSON-RPC request"}
        }))
        .into_response();
    };

    let jsonrpc_ok = obj.get("jsonrpc").and_then(Value::as_str) == Some("2.0");
    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return Json(json!({
            "jsonrpc": "2.0",
            "id": null,
            "error": {"code": -32600, "message": "invalid JSON-RPC request: missing method"}
        }))
        .into_response();
    };

    if !jsonrpc_ok {
        return Json(json!({
            "jsonrpc": "2.0",
            "id": null,
            "error": {"code": -32600, "message": "invalid JSON-RPC request"}
        }))
        .into_response();
    }

    // 区分合法通知（method 以 notifications/ 开头且省略 id）与非法 id（显式 null、小数、缺失 id 的非通知调用）
    let req_id = match obj.get("id") {
        None => {
            if method.starts_with("notifications/") {
                return StatusCode::ACCEPTED.into_response();
            }
            return Json(json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": {"code": -32600, "message": "invalid JSON-RPC request: missing id"}
            }))
            .into_response();
        }
        Some(id_val) => {
            if !is_valid_jsonrpc_id(id_val) {
                return Json(json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": {"code": -32600, "message": "invalid JSON-RPC request: invalid id"}
                }))
                .into_response();
            }
            id_val.clone()
        }
    };

    let params = obj.get("params").cloned().unwrap_or(Value::Null);

    let result = match method {
        "initialize" => Ok(json!({
            "protocolVersion": "2025-03-26",
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "gpu-lease", "version": env!("CARGO_PKG_VERSION") },
            "instructions": MCP_SERVER_INSTRUCTIONS
        })),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({
            "tools": [
                {
                    "name": "resource_overview",
                    "description": "Inspect all lab nodes and resources (GPU model, VRAM, utilization, UNREGISTERED_BUSY status), active leases, and queued wait-list requests.",
                    "annotations": {
                        "readOnlyHint": true,
                        "destructiveHint": false,
                        "idempotentHint": true,
                        "openWorldHint": false
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": { "kind": { "type": "string", "description": "Optional resource kind filter, e.g. 'gpu'" } }
                    }
                },
                {
                    "name": "resource_request",
                    "description": "Request a resource lease (supports exclusive or shared VRAM-budgeted mode, label_selector GPU model filtering, exact preferred_node + resource_ids targeting, topology-aware auto allocation, and optional FIFO wait queue via wait_if_busy).",
                    "annotations": {
                        "readOnlyHint": false,
                        "destructiveHint": false,
                        "idempotentHint": false,
                        "openWorldHint": false
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "kind": { "type": "string", "default": "gpu", "description": "Resource kind (default 'gpu')" },
                            "count": { "type": "integer", "default": 1, "minimum": 1, "description": "Number of GPUs/resources to request (default 1)" },
                            "hours": { "type": "number", "default": 2.0, "description": "Lease duration in hours (default 2.0, max 168h per request; cumulative remaining duration capped at 336h with renewals)" },
                            "priority": { "type": "string", "enum": ["normal", "spot"], "default": "normal", "description": "'normal' for regular usage, 'spot' for preemptible idle workloads" },
                            "share_mode": { "type": "string", "enum": ["exclusive", "shared"], "default": "exclusive", "description": "Default 'exclusive' (whole GPU ownership, omit for normal use); optional 'shared' to co-share a GPU within VRAM budget & slot cap" },
                            "vram_gb": { "type": "integer", "minimum": 0, "description": "Optional estimated VRAM budget as an integer in GB when share_mode is 'shared' (note: resource_overview labels.vram_gb is a string label, pass an integer here)" },
                            "task_name": { "type": "string", "description": "Short human-readable job label (max 128 chars)" },
                            "idempotency_key": { "type": "string", "description": "Optional stable client key to safely retry without creating duplicate leases" },
                            "preferred_node": { "type": "string", "description": "Pin to a specific machine, e.g. 'gpu-node-3'" },
                            "resource_ids": { "type": "array", "items": { "type": "string" }, "description": "Pin exact GPU IDs on preferred_node, e.g. ['0']" },
                            "label_selector": { "type": "object", "description": "Optional key-value label filter, e.g. {\"model\": \"RTX PRO 6000\"}" },
                            "wait_if_busy": { "type": "boolean", "default": false, "description": "If true and no matching resource is free now, enter FIFO wait queue (blocks another user's holder renewals and auto-promotes on release)" },
                            "queue_ttl_hours": { "type": "number", "default": 6.0, "description": "Optional max hours to stay in wait queue before auto-expiring (default 6h, max 24h)" }
                        }
                    }
                },
                {
                    "name": "resource_history",
                    "description": "Query lease history (active, queued & released) ordered newest-first, filterable by user, node, and kind.",
                    "annotations": {
                        "readOnlyHint": true,
                        "destructiveHint": false,
                        "idempotentHint": true,
                        "openWorldHint": false
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "user": { "type": "string", "description": "Optional platform username filter" },
                            "node": { "type": "string", "description": "Optional node name filter" },
                            "kind": { "type": "string", "description": "Optional resource kind filter, e.g. 'gpu'" },
                            "limit": { "type": "integer", "default": 20, "description": "Max records to return (default 20, max 500)" }
                        }
                    }
                },
                {
                    "name": "resource_renew",
                    "description": "Renew an existing active or expiring lease. Free when no other user is waiting; when another user is queued, allows up to 2h cumulative finishing extension (auto-extending waiters' queue TTL) with optional `reason`.",
                    "annotations": {
                        "readOnlyHint": false,
                        "destructiveHint": false,
                        "idempotentHint": false,
                        "openWorldHint": false
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "lease_id": { "type": "string", "description": "Target active lease ID to extend" },
                            "add_hours": { "type": "number", "default": 1.0, "description": "Hours to add per call in (0, 168]; capped at 2h total while another user is waiting in queue" },
                            "reason": { "type": "string", "description": "Optional short note shown in overview/UI (e.g. 'final eval ~40min', max 128 chars)" }
                        },
                        "required": ["lease_id"]
                    }
                },
                {
                    "name": "resource_release",
                    "description": "Release a held lease (or cancel a queued request) and immediately promote the next waiting request if any.",
                    "annotations": {
                        "readOnlyHint": false,
                        "destructiveHint": true,
                        "idempotentHint": true,
                        "openWorldHint": false
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": { "lease_id": { "type": "string", "description": "Lease ID to release or queued request ID to cancel" } },
                        "required": ["lease_id"]
                    }
                }
            ]
        })),
        "tools/call" => handle_mcp_tool_call(&state, &user, &params),
        other => Err(json!({"code": -32601, "message": format!("method not found: {other}")})),
    };

    let resp = match result {
        Ok(val) => JsonRpcResp {
            jsonrpc: "2.0",
            id: Some(req_id),
            result: Some(val),
            error: None,
        },
        Err(err) => JsonRpcResp {
            jsonrpc: "2.0",
            id: Some(req_id),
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
    #[serde(default)]
    reason: Option<String>,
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
                .map_err(|e| json!({"code": -32603, "message": format!("overview query failed: {e}")}))?;
            let leases = store
                .list_active_leases()
                .map_err(|e| json!({"code": -32603, "message": format!("active leases query failed: {e}")}))?;
            let queued = store
                .list_queued_leases()
                .map_err(|e| json!({"code": -32603, "message": format!("queued leases query failed: {e}")}))?;
            let idle_lease_ids = LeaseStore::find_idle_lease_ids(&nodes, &leases, now);
            let contested_meta = store.list_contested_renew_meta().unwrap_or_default();
            let enriched_leases = enrich_active_leases(&leases, &idle_lease_ids, &contested_meta);
            let mut out = json!({
                "nodes": nodes,
                "active_leases": enriched_leases,
                "queued_leases": queued,
            });
            if !idle_lease_ids.is_empty() {
                out["idle_lease_ids"] = json!(idle_lease_ids);
            }
            out
        }
        "resource_request" => {
            let body: ApiRequestBody = parse_mcp_arguments(args)?;
            let share_mode = body
                .resolved_share_mode()
                .map_err(|msg| json!({"code": -32602, "message": msg}))?;
            let priority = body
                .resolved_priority()
                .map_err(|msg| json!({"code": -32602, "message": msg}))?;
            if priority == Priority::High && !user.is_admin {
                return Err(json!({"code": -32000, "message": "high priority requires admin role"}));
            }
            let duration_secs = body
                .resolved_duration_secs()
                .map_err(|msg| json!({"code": -32602, "message": msg}))?;
            let queue_ttl_secs = body
                .resolved_queue_ttl_secs()
                .map_err(|msg| json!({"code": -32602, "message": msg}))?;
            let task_name = body
                .validated_task_name("agent-job")
                .map_err(|msg| json!({"code": -32602, "message": msg}))?;
            let count = body.resolved_count();
            let mut store = state.store.lock().expect("lock store");
            let now = Utc::now();
            match store.request_lease(
                &RequestParams {
                    platform_user: user.platform_user.clone(),
                    kind: body.kind,
                    count,
                    duration_secs,
                    priority,
                    task_name,
                    label_selector: body.label_selector,
                    preferred_node: body.preferred_node,
                    resource_ids: body.resource_ids,
                    share_mode,
                    vram_gb: body.vram_gb,
                    idempotency_key: body.idempotency_key,
                    wait_if_busy: body.wait_if_busy,
                    queue_ttl_secs,
                },
                now,
            ) {
                Ok(out) => {
                    if out.granted || out.queued || !out.preempted_lease_ids.is_empty() {
                        state.notify_lease_change();
                    }
                    let mut val = serde_json::to_value(&out).unwrap_or(Value::Null);
                    if let Some(lease) = out.lease.as_ref() {
                        let blocker = if lease.status == LeaseStatus::Queued {
                            find_earliest_blocker_expiry(&store, lease, now)
                        } else {
                            None
                        };
                        enrich_wake_hint(&mut val, lease, now, blocker);
                    }
                    val
                }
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
                .map_err(|e| json!({"code": -32603, "message": format!("history query failed: {e}")}))?;
            json!({ "history": history })
        }
        "resource_renew" => {
            let args: McpRenewArgs = parse_mcp_arguments(args)?;
            let max_hours = (MAX_LEASE_DURATION_SECS / 3600) as f64;
            if !args.add_hours.is_finite() || args.add_hours <= 0.0 || args.add_hours > max_hours {
                return Err(json!({
                    "code": -32602,
                    "message": format!("add_hours must be a finite number in (0, {max_hours}]")
                }));
            }
            let store = state.store.lock().expect("lock store");
            check_mcp_lease_owner(&store, user, &args.lease_id)?;
            let now = Utc::now();
            match store.renew_lease_detailed(
                &args.lease_id,
                (args.add_hours * 3600.0).round() as i64,
                args.reason.as_deref(),
                now,
            ) {
                Ok(outcome) => {
                    state.notify_lease_change();
                    let mut val = serde_json::to_value(&outcome).unwrap_or(Value::Null);
                    enrich_wake_hint(&mut val, &outcome.lease, now, None);
                    val
                }
                Err(e) => json!({"renewed": false, "error": e.to_string()}),
            }
        }
        "resource_release" => {
            let args: McpReleaseArgs = parse_mcp_arguments(args)?;
            let store = state.store.lock().expect("lock store");
            check_mcp_lease_owner(&store, user, &args.lease_id)?;
            match store.release_lease_and_promote(&args.lease_id, Utc::now()) {
                Ok((released, promoted)) => {
                    if released || !promoted.is_empty() {
                        state.notify_lease_change();
                    }
                    let mut out = json!({
                        "lease_id": args.lease_id,
                        "released": released,
                    });
                    if !promoted.is_empty() {
                        out["promoted_lease_ids"] = json!(promoted
                            .into_iter()
                            .map(|l| l.lease_id)
                            .collect::<Vec<_>>());
                    }
                    out
                }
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
        assert!(text.contains(r#""recommended_wake_at""#));
        assert!(text.contains(r#""recommended_wake_after_seconds""#));
    }

    #[tokio::test]
    async fn test_lease_wait_long_poll_and_queue_promotion() {
        let store = LeaseStore::open_in_memory().unwrap();
        let now = Utc::now();
        store
            .upsert_user("alice", "sk-alice", false, 4, None, now)
            .unwrap();
        store
            .upsert_user("bob", "sk-bob", false, 4, None, now)
            .unwrap();
        store
            .upsert_resource(&Resource {
                node: "node-1".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                topo_group: "sw0".into(),
                labels: BTreeMap::from([("vram_gb".into(), "16".into())]),
            })
            .unwrap();

        let state = AppState::new(store);
        let app = build_router(state.clone());

        // 1. Alice gets exclusive lease
        let req_a = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/leases/request")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-alice")
                    .body(Body::from(
                        json!({"kind":"gpu","count":1,"hours":1.0,"task_name":"a"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(req_a.status(), StatusCode::OK);
        let a_json: Value = serde_json::from_slice(
            &axum::body::to_bytes(req_a.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        let lease_a = a_json["lease"]["lease_id"].as_str().unwrap().to_string();

        // 2. Bob cannot wait on Alice's lease -> 403
        let forb = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/leases/{lease_a}/wait?timeout=1"))
                    .header("authorization", "Bearer sk-bob")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(forb.status(), StatusCode::FORBIDDEN);

        // 3. Unknown lease -> 404
        let not_found = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/leases/ls_missing/wait?timeout=1")
                    .header("authorization", "Bearer sk-alice")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

        // 4. Active lease wait with timeout=1 -> 204 No Content + X-Lease-Status: ACTIVE
        let poll_active = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/leases/{lease_a}/wait?timeout=1"))
                    .header("authorization", "Bearer sk-alice")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(poll_active.status(), StatusCode::NO_CONTENT);
        assert_eq!(poll_active.headers().get("X-Lease-Status").unwrap(), "ACTIVE");

        // 5. Bob enters FIFO queue behind Alice
        let req_b = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/leases/request")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-bob")
                    .body(Body::from(
                        json!({"kind":"gpu","count":1,"hours":1.0,"wait_if_busy":true}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let b_json: Value = serde_json::from_slice(
            &axum::body::to_bytes(req_b.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(b_json["queued"], true);
        let lease_b = b_json["lease"]["lease_id"].as_str().unwrap().to_string();

        // 6. Spawn Bob's long-poll wait AND Alice's long-poll wait concurrently; release Alice after 100ms
        let app_wait_a = app.clone();
        let la_clone = lease_a.clone();
        let wait_a_task = tokio::spawn(async move {
            app_wait_a
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(format!("/api/leases/{la_clone}/wait?timeout=10"))
                        .header("authorization", "Bearer sk-alice")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
        });

        let app_wait_b = app.clone();
        let lb_clone = lease_b.clone();
        let wait_b_task = tokio::spawn(async move {
            app_wait_b
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(format!("/api/leases/{lb_clone}/wait?timeout=10"))
                        .header("authorization", "Bearer sk-bob")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
        });

        tokio::time::sleep(Duration::from_millis(120)).await;
        let rel = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/leases/{lease_a}/release"))
                    .header("authorization", "Bearer sk-alice")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rel.status(), StatusCode::OK);

        // Both waiters wake immediately via Notify!
        let resp_a = tokio::time::timeout(Duration::from_secs(3), wait_a_task)
            .await
            .expect("alice wait should wake immediately")
            .unwrap();
        assert_eq!(resp_a.status(), StatusCode::OK);
        let body_a: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp_a.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body_a["event"], "RELEASED");

        let resp_b = tokio::time::timeout(Duration::from_secs(3), wait_b_task)
            .await
            .expect("bob wait should wake immediately on promotion")
            .unwrap();
        assert_eq!(resp_b.status(), StatusCode::OK);
        let body_b: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp_b.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body_b["event"], "ACTIVE");
        assert!(body_b["next_actions"][0]
            .as_str()
            .unwrap()
            .contains("promoted"));
    }
}

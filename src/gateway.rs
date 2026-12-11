use std::collections::BTreeMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::Utc;
use futures_core::Stream;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, Notify};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use crate::model::{
    ActionPayload, AnalyticsRange, CreateReservationParams, LeaseStatus, NodeSyncRequest,
    NodeSyncResponse, Priority, RequestParams, ShareMode, UserRecord,
};
use crate::policy::EffectiveUserPolicy;
use crate::store::{
    LeaseStore, MAX_LEASE_DURATION_SECS, MAX_QUEUE_TTL_SECS, MAX_TASK_NAME_CHARS,
};

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Mutex<LeaseStore>>,
    pub lease_events: Arc<Notify>,
    watch_secret: Arc<[u8; 32]>,
}

impl AppState {
    pub fn new(store: LeaseStore) -> Self {
        Self {
            store: Arc::new(Mutex::new(store)),
            lease_events: Arc::new(Notify::new()),
            watch_secret: Arc::new(init_watch_secret()),
        }
    }

    pub fn notify_lease_change(&self) {
        self.lease_events.notify_waiters();
    }

    fn sign_watch_token(&self, lease_id: &str, expires_at_unix: i64) -> String {
        let mac = hmac_sha256_hex16(
            &self.watch_secret,
            format!("watch:v1:{lease_id}:{expires_at_unix}").as_bytes(),
        );
        format!("{expires_at_unix}.{mac}")
    }

    fn verify_watch_token(&self, lease_id: &str, token: &str, now_unix: i64) -> bool {
        let Some((exp_str, mac_hex)) = token.split_once('.') else {
            return false;
        };
        let Ok(exp_unix) = exp_str.parse::<i64>() else {
            return false;
        };
        if exp_unix < now_unix {
            return false;
        }
        let expected = hmac_sha256_hex16(
            &self.watch_secret,
            format!("watch:v1:{lease_id}:{exp_unix}").as_bytes(),
        );
        constant_time_eq(mac_hex.as_bytes(), expected.as_bytes())
    }
}

fn init_watch_secret() -> [u8; 32] {
    if let Ok(raw) = std::env::var("GPU_LEASE_WATCH_SECRET") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let digest = Sha256::digest(trimmed.as_bytes());
            let mut out = [0u8; 32];
            out.copy_from_slice(&digest);
            return out;
        }
    }
    #[cfg(unix)]
    if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
        use std::io::Read;
        let mut buf = [0u8; 32];
        if file.read_exact(&mut buf).is_ok() {
            return buf;
        }
    }
    let mut hasher = Sha256::new();
    hasher.update(std::process::id().to_le_bytes());
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    hasher.update(nanos.to_le_bytes());
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

fn hmac_sha256_hex16(key: &[u8; 32], msg: &[u8]) -> String {
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..32 {
        ipad[i] ^= key[i];
        opad[i] ^= key[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(msg);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    let full = outer.finalize();

    let mut hex = String::with_capacity(32);
    for b in &full[..16] {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

struct MpscByteStream {
    rx: mpsc::Receiver<Result<Bytes, Infallible>>,
}

impl Stream for MpscByteStream {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index_html))
        .route("/admin/analytics", get(admin_analytics_html))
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
        // L2 半硬预约 API
        .route(
            "/api/reservations",
            get(api_list_reservations).post(api_create_reservation),
        )
        .route("/api/reservations/:id", delete(api_cancel_reservation))
        // 服务优化留言板 API
        .route("/api/feedback", get(api_list_feedback).post(api_add_feedback))
        .route("/api/feedback/:id", delete(api_delete_feedback))
        // 节点 Pull-only 同步接口（上报资源 + 拉取本机期望状态）
        .route("/api/node/sync", post(api_node_sync))
        // 管理员 API（用户持久化、账号绑定、GPU 利用效率看板）
        .route("/api/admin/users", post(api_admin_upsert_user))
        .route(
            "/api/admin/bindings",
            get(api_admin_list_bindings).post(api_admin_bind_user),
        )
        .route(
            "/api/admin/analytics/utilization",
            get(api_admin_analytics_utilization),
        )
        .route(
            "/api/admin/analytics/leases/:lease_id/timeseries",
            get(api_admin_analytics_lease_timeseries),
        )
        .route("/api/admin/policy", get(api_admin_get_policy))
        .route("/api/admin/policy/reload", post(api_admin_reload_policy))
        // 极简标准 MCP Streamable HTTP (JSON-RPC 2.0)
        .route("/mcp", get(mcp_info).post(mcp_handler))
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn index_html() -> Html<&'static str> {
    Html(include_str!("web.html"))
}

async fn admin_analytics_html() -> Html<&'static str> {
    Html(include_str!("admin_analytics.html"))
}

async fn mcp_info() -> impl IntoResponse {
    Json(json!({
        "name": "gpu-lease",
        "transport": "streamable-http",
        "hint": "POST JSON-RPC 2.0 requests with Authorization: Bearer <token>"
    }))
}

#[derive(Serialize)]
struct MeResponse {
    #[serde(flatten)]
    user: UserRecord,
    node_bindings: Vec<crate::model::NodeBindingStatus>,
    effective_policy: EffectiveUserPolicy,
}

async fn api_me(State(state): State<AppState>, headers: HeaderMap) -> Response {
    match authenticate(&state, &headers) {
        Ok(user) => {
            let store = state.store.lock().expect("lock store");
            let node_bindings = store
                .list_effective_node_bindings(&user.platform_user)
                .unwrap_or_default();
            let effective_policy = store.effective_policy_for(&user.platform_user, user.is_admin);
            Json(MeResponse {
                user,
                node_bindings,
                effective_policy,
            })
            .into_response()
        }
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

    let moved = match store.tick(now) {
        Ok(moved) => moved,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": format!("lease tick failed: {e}")})),
            )
                .into_response();
        }
    };

    // Best-effort 采样写入：绝不阻断节点心跳与活跃租约同步主链路
    if !req.telemetry.is_empty() {
        if let Err(e) = store.record_telemetry_samples(&req.node, &req.telemetry, now) {
            tracing::warn!(
                node = %req.node,
                error = %e,
                "best-effort record_telemetry_samples failed; continuing node sync"
            );
        }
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
    drop(store);
    if !moved.is_empty() {
        state.notify_lease_change();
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
    let reservations = store
        .list_active_reservations(query.kind.as_deref(), now)
        .unwrap_or_default();
    let idle_lease_ids = store
        .find_continuously_idle_lease_ids(&leases, now)
        .unwrap_or_default();
    let contested_meta = store.list_contested_renew_meta().unwrap_or_default();
    let priority_reasons = store.list_lease_priority_reasons().unwrap_or_default();
    let enriched_leases = enrich_active_leases(
        &store,
        &leases,
        &idle_lease_ids,
        &contested_meta,
        &priority_reasons,
        now,
    );
    let enriched_queued = enrich_queued_leases(&queued_leases, &priority_reasons);
    Json(json!({
        "nodes": nodes,
        "resources": resources,
        "active_leases": enriched_leases,
        "queued_leases": enriched_queued,
        "reservations": reservations,
        "idle_lease_ids": idle_lease_ids,
    }))
    .into_response()
}

#[derive(Deserialize)]
struct ApiCreateReservationBody {
    node: String,
    #[serde(default = "default_kind")]
    kind: String,
    resource_ids: Vec<String>,
    start_at: String,
    #[serde(default)]
    end_at: Option<String>,
    #[serde(default)]
    hours: Option<f64>,
    #[serde(default)]
    share_mode: Option<String>,
    #[serde(default)]
    vram_gb: Option<u32>,
    #[serde(default)]
    task_name: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

impl ApiCreateReservationBody {
    fn into_params(
        self,
        platform_user: String,
        default_task: &str,
    ) -> Result<CreateReservationParams, String> {
        let start_at = chrono::DateTime::parse_from_rfc3339(self.start_at.trim())
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|e| format!("invalid start_at RFC3339 timestamp: {e}"))?;
        let end_at = match (self.end_at.as_deref(), self.hours) {
            (Some(raw), _) if !raw.trim().is_empty() => {
                chrono::DateTime::parse_from_rfc3339(raw.trim())
                    .map(|dt| dt.with_timezone(&Utc))
                    .map_err(|e| format!("invalid end_at RFC3339 timestamp: {e}"))?
            }
            (_, Some(h)) => {
                if !h.is_finite() || h <= 0.0 {
                    return Err("hours must be a finite positive number".into());
                }
                let max_hours = (MAX_LEASE_DURATION_SECS / 3600) as f64;
                if h > max_hours {
                    return Err(format!("hours must be <= {max_hours}"));
                }
                let secs = (h * 3600.0).round() as i64;
                start_at
                    .checked_add_signed(chrono::Duration::seconds(secs))
                    .ok_or_else(|| "reservation end_at overflows timestamp range".to_string())?
            }
            _ => return Err("either end_at or hours is required".into()),
        };
        let share_mode = match self.share_mode.as_deref() {
            None => ShareMode::Exclusive,
            Some(raw) => ShareMode::parse(raw).ok_or_else(|| {
                format!("invalid share_mode '{raw}': expected 'exclusive' or 'shared'")
            })?,
        };
        let task_name = self.task_name.unwrap_or_else(|| default_task.to_string());
        if task_name.chars().count() > MAX_TASK_NAME_CHARS {
            return Err(format!(
                "task_name exceeds maximum length of {MAX_TASK_NAME_CHARS} characters"
            ));
        }
        Ok(CreateReservationParams {
            platform_user,
            node: self.node,
            kind: self.kind,
            resource_ids: self.resource_ids,
            share_mode,
            vram_gb: self.vram_gb,
            start_at,
            end_at,
            task_name,
            reason: self.reason,
        })
    }
}

async fn api_list_reservations(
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
    match store.list_active_reservations(query.kind.as_deref(), now) {
        Ok(reservations) => Json(json!({ "reservations": reservations })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn api_create_reservation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiCreateReservationBody>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let params = match body.into_params(user.platform_user, "reserved-exp") {
        Ok(p) => p,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({"error": msg}))).into_response();
        }
    };
    let store = state.store.lock().expect("lock store");
    let now = Utc::now();
    match store.create_reservation(&params, now) {
        Ok(reservation) => {
            state.notify_lease_change();
            Json(json!({ "reservation": reservation })).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

async fn api_cancel_reservation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let user = match authenticate(&state, &headers) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let store = state.store.lock().expect("lock store");
    match store.cancel_reservation(&id, &user.platform_user, user.is_admin) {
        Ok(true) => {
            state.notify_lease_change();
            Json(json!({ "cancelled": true, "reservation_id": id })).into_response()
        }
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": format!("reservation '{}' not found", id)})),
        )
            .into_response(),
        Err(e) => {
            let msg = e.to_string();
            let status = if msg.contains("forbidden") {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::BAD_REQUEST
            };
            (status, Json(json!({"error": msg}))).into_response()
        }
    }
}

fn extract_request_origin(headers: &HeaderMap) -> Option<String> {
    let host_raw = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(header::HOST))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)?;
    let host = host_raw.split(',').next().unwrap_or("").trim();
    if host.is_empty()
        || host
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control() || matches!(b, b'/' | b'?' | b'#'))
    {
        return None;
    }
    let proto_raw = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().to_ascii_lowercase());
    let proto = match proto_raw.as_deref() {
        Some("https") => "https",
        _ => "http",
    };
    Some(format!("{proto}://{host}"))
}

fn build_watch_url(
    state: &AppState,
    headers: &HeaderMap,
    lease: &crate::model::Lease,
    now: chrono::DateTime<Utc>,
) -> String {
    let token_exp = (lease.expires_at.timestamp() + 3600).max(now.timestamp() + 3600);
    let token = state.sign_watch_token(&lease.lease_id, token_exp);
    let queued_suffix = if lease.status == LeaseStatus::Queued {
        "&was_queued=true"
    } else {
        ""
    };
    let path = format!(
        "/api/leases/{}/wait?watch_token={}{}",
        lease.lease_id, token, queued_suffix
    );
    match extract_request_origin(headers) {
        Some(origin) => format!("{origin}{path}"),
        None => path,
    }
}

fn compute_wake_hint(
    lease: &crate::model::Lease,
    now: chrono::DateTime<Utc>,
    earliest_blocker_exp: Option<chrono::DateTime<Utc>>,
) -> Option<(chrono::DateTime<Utc>, i64)> {
    let wake_at = match lease.status {
        LeaseStatus::Active | LeaseStatus::ExpiringSoon => {
            let total_secs = (lease.expires_at - lease.created_at).num_seconds().max(0);
            let lead = chrono::Duration::seconds(600.min(total_secs / 3));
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
        _ => return None,
    };
    let after_secs = (wake_at - now).num_seconds().max(0);
    Some((wake_at, after_secs))
}

fn enrich_wake_hint(
    state: &AppState,
    headers: &HeaderMap,
    val: &mut Value,
    lease: &crate::model::Lease,
    now: chrono::DateTime<Utc>,
    earliest_blocker_exp: Option<chrono::DateTime<Utc>>,
) {
    let Some((wake_at, after_secs)) = compute_wake_hint(lease, now, earliest_blocker_exp) else {
        return;
    };
    let watch_url = build_watch_url(state, headers, lease, now);
    if let Some(obj) = val.as_object_mut() {
        obj.insert("recommended_wake_at".into(), json!(wake_at.to_rfc3339()));
        obj.insert("recommended_wake_after_seconds".into(), json!(after_secs));
        obj.insert("watch_url".into(), json!(&watch_url));
        if lease.status == LeaseStatus::Queued && obj.contains_key("next_actions") {
            let mut actions = vec![
                format!(
                    "Run `curl -sSN \"{watch_url}&mode=stream\"` to block until this queued request promotes to ACTIVE"
                ),
                format!(
                    "Call resource_release(lease_id='{}') to cancel queued request",
                    lease.lease_id
                ),
            ];
            if let Some(warn) = obj
                .get("high_contention_warning")
                .and_then(Value::as_str)
                .map(str::to_string)
            {
                actions.push(warn);
            }
            obj.insert("next_actions".into(), json!(actions));
        }
    }
}

fn enrich_active_leases(
    store: &LeaseStore,
    leases: &[crate::model::Lease],
    idle_lease_ids: &[String],
    contested_meta: &BTreeMap<String, (i64, Option<String>)>,
    priority_reasons: &BTreeMap<String, String>,
    now: chrono::DateTime<Utc>,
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
                if let Some(pr) = priority_reasons.get(&l.lease_id) {
                    obj.insert("priority_reason".into(), json!(pr));
                }
                if idle_lease_ids.iter().any(|id| id == &l.lease_id) {
                    obj.insert("idle_warning".into(), json!(true));
                }
                let owner_soft_overrun = store
                    .effective_policy_for_username_at(&l.platform_user, now)
                    .allow_soft_overrun;
                if owner_soft_overrun
                    && l.priority != Priority::Spot
                    && l.status == LeaseStatus::ExpiringSoon
                    && now >= l.expires_at
                {
                    obj.insert("soft_overrun".into(), json!(true));
                }
            }
            val
        })
        .collect()
}

fn enrich_queued_leases(
    queued: &[crate::model::Lease],
    priority_reasons: &BTreeMap<String, String>,
) -> Vec<Value> {
    queued
        .iter()
        .map(|l| {
            let mut val = serde_json::to_value(l).unwrap_or(Value::Null);
            if let Some(obj) = val.as_object_mut() {
                if let Some(pr) = priority_reasons.get(&l.lease_id) {
                    obj.insert("priority_reason".into(), json!(pr));
                }
            }
            val
        })
        .collect()
}

fn validate_high_priority_request(
    store: &LeaseStore,
    user: &UserRecord,
    hours: f64,
    reason: Option<&str>,
    now: chrono::DateTime<Utc>,
) -> Result<(), (StatusCode, i32, String)> {
    if user.is_admin {
        return Ok(());
    }
    let policy = store.effective_policy_for_at(&user.platform_user, user.is_admin, now);
    if !policy.allowed_priorities.contains(&Priority::High) {
        return Err((
            StatusCode::FORBIDDEN,
            -32000,
            "priority HIGH is not allowed by your user policy".into(),
        ));
    }
    if policy.high_weekly_quota == 0 {
        return Err((
            StatusCode::FORBIDDEN,
            -32000,
            "high priority requires admin role".into(),
        ));
    }
    let cleaned_reason = reason.map(str::trim).filter(|s| !s.is_empty());
    if cleaned_reason.is_none() {
        return Err((
            StatusCode::BAD_REQUEST,
            -32602,
            "self-service HIGH priority requires a non-empty reason".into(),
        ));
    }
    if hours > policy.high_max_hours {
        return Err((
            StatusCode::BAD_REQUEST,
            -32602,
            format!(
                "self-service HIGH priority duration ({:.2}h) exceeds maximum allowed ({:.1}h)",
                hours, policy.high_max_hours
            ),
        ));
    }
    if let Some(existing) = store
        .find_active_self_service_high_lease(&user.platform_user, now)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, -32603, e.to_string()))?
    {
        return Err((
            StatusCode::FORBIDDEN,
            -32000,
            format!(
                "self-service HIGH priority allows at most 1 active/queued lease at a time; you already have {} ({}) — wait for it to finish or release/cancel it first",
                existing.lease_id,
                existing.status.as_str()
            ),
        ));
    }
    let used = store
        .count_recent_self_service_high_leases(&user.platform_user, now)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, -32603, e.to_string()))?;
    if used >= policy.high_weekly_quota {
        return Err((
            StatusCode::FORBIDDEN,
            -32000,
            format!(
                "weekly self-service HIGH priority quota reached ({}/{})",
                used, policy.high_weekly_quota
            ),
        ));
    }
    Ok(())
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
    #[serde(default)]
    reason: Option<String>,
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
    if priority == Priority::High {
        let is_idempotent_replay = match body.idempotency_key.as_deref() {
            Some(key) => match store.has_idempotent_lease(&user.platform_user, key) {
                Ok(hit) => hit,
                Err(e) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"error": e.to_string()})),
                    )
                        .into_response();
                }
            },
            None => false,
        };
        if !is_idempotent_replay {
            if let Err((status, _, msg)) = validate_high_priority_request(
                &store,
                &user,
                body.hours,
                body.reason.as_deref(),
                now,
            ) {
                return (status, Json(json!({"error": msg}))).into_response();
            }
        }
    }
    let res = store.request_lease_with_reason(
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
        body.reason.as_deref(),
        now,
    );
    match res {
        Ok(outcome) => {
            if outcome.granted
                || outcome.queued
                || !outcome.preempted_lease_ids.is_empty()
                || outcome.soft_overrun_grace_triggered
            {
                state.notify_lease_change();
            }
            let mut val = serde_json::to_value(&outcome).unwrap_or(Value::Null);
            if let Some(lease) = outcome.lease.as_ref() {
                enrich_wake_hint(
                    &state,
                    &headers,
                    &mut val,
                    lease,
                    now,
                    outcome.estimated_available_at,
                );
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
    /// 仅限 Web 面板人类操作（MCP 不暴露）：超过排队收尾自动额度（max(2h, 原租期×25%)）时需配合必填 reason 手动确认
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
    if delta_secs == 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "add_hours is too small and rounds to 0 seconds; provide a non-zero adjustment"
            })),
        )
            .into_response();
    }
    let now = Utc::now();
    let res = if delta_secs < 0 {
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
            enrich_wake_hint(&state, &headers, &mut val, &outcome.lease, now, None);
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
    /// 单次长轮询超时秒数（默认 30，限制 1..=60；mode=stream 时忽略）
    timeout: Option<u64>,
    /// 客户端若先前观察到该租约处于 QUEUED，续挂时传 true 以便晋升为 ACTIVE 时立即唤醒
    #[serde(default)]
    was_queued: bool,
    /// 可选：单租约只读签名令牌（免 Bearer Header，供 curl 等通用工具直接订阅）
    watch_token: Option<String>,
    /// 可选：传 "stream" 启用单连接流式阻塞（25s 空白保活，事件发生时输出完整 JSON 并退出）
    mode: Option<String>,
    /// 可选：忽略已处理的非终态告警状态（逗号分隔，如 "EXPIRING_SOON"），继续阻塞直到下一个状态变化（RELEASED 永不忽略）
    ignore_status: Option<String>,
}

fn parse_ignored_statuses(raw: Option<&str>) -> Vec<LeaseStatus> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    raw.split(',')
        .filter_map(|part| {
            let st = LeaseStatus::parse(&part.trim().to_ascii_uppercase())?;
            if st == LeaseStatus::Released {
                None
            } else {
                Some(st)
            }
        })
        .collect()
}

enum WaitCheck {
    Ready(ActionPayload),
    Pending {
        seen_queued: bool,
        last_status: &'static str,
    },
    NotFound,
    Forbidden,
    Internal(String),
}

fn evaluate_wait_step(
    state: &AppState,
    headers: &HeaderMap,
    lease_id: &str,
    auth_user: Option<&UserRecord>,
    mut seen_queued: bool,
    ignored: &[LeaseStatus],
) -> WaitCheck {
    let store = state.store.lock().expect("lock store");
    let now = Utc::now();
    match store.get_lease(lease_id) {
        Ok(None) => WaitCheck::NotFound,
        Ok(Some(lease)) => {
            if let Some(user) = auth_user {
                if lease.platform_user != user.platform_user && !user.is_admin {
                    return WaitCheck::Forbidden;
                }
            }
            if lease.status.requires_agent_attention() && !ignored.contains(&lease.status) {
                let can_renew = store.can_renew_lease(&lease, now).unwrap_or(false);
                WaitCheck::Ready(ActionPayload::from_lease(&lease, now, can_renew))
            } else if seen_queued && lease.status == LeaseStatus::Active {
                let can_renew = store.can_renew_lease(&lease, now).unwrap_or(true);
                let mut payload = ActionPayload::from_lease(&lease, now, can_renew);
                let watch_url = build_watch_url(state, headers, &lease, now);
                payload.expires_at = Some(lease.expires_at);
                payload.watch_url = Some(watch_url.clone());
                let mut next_actions = vec![
                    "Queued request promoted to ACTIVE; you can start your workload now".into(),
                ];
                if let Some((wake_at, after_secs)) = compute_wake_hint(&lease, now, None) {
                    payload.recommended_wake_at = Some(wake_at);
                    payload.recommended_wake_after_seconds = Some(after_secs);
                    next_actions.push(format!(
                        "Schedule a one-shot wake-up at {} (or watch `curl -sSN \"{watch_url}&mode=stream\"` for EXPIRING_SOON/PREEMPTED)",
                        wake_at.to_rfc3339()
                    ));
                } else {
                    next_actions.push(format!(
                        "Watch `curl -sSN \"{watch_url}&mode=stream\"` for EXPIRING_SOON/PREEMPTED events"
                    ));
                }
                next_actions.push(format!(
                    "Call resource_release(lease_id='{}') immediately when done",
                    lease.lease_id
                ));
                payload.next_actions = next_actions;
                WaitCheck::Ready(payload)
            } else {
                if lease.status == LeaseStatus::Queued {
                    seen_queued = true;
                }
                WaitCheck::Pending {
                    seen_queued,
                    last_status: lease.status.as_str(),
                }
            }
        }
        Err(e) => WaitCheck::Internal(e.to_string()),
    }
}

async fn api_wait_lease(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<WaitLeaseQuery>,
) -> Response {
    let auth_user = if let Some(ref token) = query.watch_token {
        if !state.verify_watch_token(&id, token, Utc::now().timestamp()) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "invalid or expired watch_token"})),
            )
                .into_response();
        }
        None
    } else {
        match authenticate(&state, &headers) {
            Ok(u) => Some(u),
            Err(r) => return r,
        }
    };

    let mut seen_queued = query.was_queued;
    let ignored = parse_ignored_statuses(query.ignore_status.as_deref());

    // stream 模式：先同步校验存在性与权限，再进入单连接空白保活流
    if query.mode.as_deref() == Some("stream") {
        match evaluate_wait_step(
            &state,
            &headers,
            &id,
            auth_user.as_ref(),
            seen_queued,
            &ignored,
        ) {
            WaitCheck::NotFound => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({"error": format!("lease '{}' not found", id)})),
                )
                    .into_response();
            }
            WaitCheck::Forbidden => {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({"error": "not lease owner"})),
                )
                    .into_response();
            }
            WaitCheck::Internal(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": e})),
                )
                    .into_response();
            }
            WaitCheck::Ready(payload) => return Json(payload).into_response(),
            WaitCheck::Pending {
                seen_queued: sq, ..
            } => {
                seen_queued = sq;
            }
        }

        let (tx, rx) = mpsc::channel::<Result<Bytes, Infallible>>(8);
        let state_bg = state.clone();
        let headers_bg = headers.clone();
        let id_bg = id.clone();
        tokio::spawn(async move {
            let keepalive = Duration::from_secs(25);
            loop {
                let notified = state_bg.lease_events.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();

                match evaluate_wait_step(
                    &state_bg,
                    &headers_bg,
                    &id_bg,
                    auth_user.as_ref(),
                    seen_queued,
                    &ignored,
                ) {
                    WaitCheck::Ready(payload) => {
                        if let Ok(mut bytes) = serde_json::to_vec(&payload) {
                            bytes.push(b'\n');
                            let _ = tx.send(Ok(Bytes::from(bytes))).await;
                        }
                        break;
                    }
                    WaitCheck::Pending {
                        seen_queued: sq, ..
                    } => {
                        seen_queued = sq;
                    }
                    WaitCheck::NotFound => {
                        let msg = json!({"event": "NOT_FOUND", "lease_id": id_bg});
                        if let Ok(mut bytes) = serde_json::to_vec(&msg) {
                            bytes.push(b'\n');
                            let _ = tx.send(Ok(Bytes::from(bytes))).await;
                        }
                        break;
                    }
                    WaitCheck::Forbidden | WaitCheck::Internal(_) => break,
                }

                tokio::select! {
                    _ = notified.as_mut() => continue,
                    _ = tx.closed() => break,
                    _ = tokio::time::sleep(keepalive) => {
                        if tx.send(Ok(Bytes::from_static(b" "))).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        return Response::builder()
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json; charset=utf-8"),
            )
            .header(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-cache, no-transform"),
            )
            .header("X-Accel-Buffering", HeaderValue::from_static("no"))
            .body(Body::from_stream(MpscByteStream { rx }))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    let timeout_secs = query.timeout.unwrap_or(30).clamp(1, 60);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);

    loop {
        let notified = state.lease_events.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let last_status = match evaluate_wait_step(
            &state,
            &headers,
            &id,
            auth_user.as_ref(),
            seen_queued,
            &ignored,
        ) {
                WaitCheck::NotFound => {
                    return (
                        StatusCode::NOT_FOUND,
                        Json(json!({"error": format!("lease '{}' not found", id)})),
                    )
                        .into_response();
                }
                WaitCheck::Forbidden => {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({"error": "not lease owner"})),
                    )
                        .into_response();
                }
                WaitCheck::Internal(e) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"error": e})),
                    )
                        .into_response();
                }
                WaitCheck::Ready(payload) => return Json(payload).into_response(),
                WaitCheck::Pending {
                    seen_queued: sq,
                    last_status,
                } => {
                    seen_queued = sq;
                    last_status
                }
            };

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
    0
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

#[derive(Deserialize)]
struct AdminListBindingsQuery {
    user: Option<String>,
}

#[derive(Deserialize, Default)]
struct AdminAnalyticsQuery {
    range: Option<String>,
    node: Option<String>,
    user: Option<String>,
}

async fn api_admin_analytics_utilization(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<AdminAnalyticsQuery>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let range = match q
        .range
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => AnalyticsRange::Day,
        Some(raw) => match AnalyticsRange::parse(raw) {
            Some(r) => r,
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": "invalid range; expected day, week, or month"})),
                )
                    .into_response();
            }
        },
    };
    let node = q.node.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let user = q.user.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let store = state.store.lock().expect("lock store");
    match store.query_utilization_analytics(range, node, user, Utc::now()) {
        Ok(report) => Json(report).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn api_admin_analytics_lease_timeseries(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(lease_id): Path<String>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let store = state.store.lock().expect("lock store");
    match store.query_lease_timeseries(&lease_id, Utc::now()) {
        Ok(Some(series)) => Json(series).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": format!("lease {} not found", lease_id)})),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn api_admin_list_bindings(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<AdminListBindingsQuery>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let store = state.store.lock().expect("lock store");
    match store.list_user_node_bindings(q.user.as_deref()) {
        Ok(bindings) => Json(json!({ "bindings": bindings })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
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

async fn api_admin_get_policy(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let store = state.store.lock().expect("lock store");
    Json(store.policy_status()).into_response()
}

async fn api_admin_reload_policy(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let mut store = state.store.lock().expect("lock store");
    match store.reload_policy() {
        Ok(_) => Json(store.policy_status()).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!("{e:#}"),
                "status": store.policy_status()
            })),
        )
            .into_response(),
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
1. Inspect first: call `resource_overview` before requesting to check nodes, GPU models (`labels.model`), VRAM, utilization, `UNREGISTERED_BUSY` warnings, `active_leases`, `queued_leases`, and upcoming `reservations`. Avoid GPUs marked `UNREGISTERED_BUSY`.
2. Request before use: call `resource_request` before running any GPU job. `share_mode` defaults to `\"exclusive\"` (whole-GPU ownership — just omit `share_mode` for normal use); only pass optional `share_mode=\"shared\"` with `vram_gb` when explicitly co-sharing a GPU for light debugging or small inference. Use `priority=\"normal\"` for regular jobs or `\"spot\"` for preemptible idle jobs. Pass a stable `idempotency_key` when retrying.
3. Targeting: filter by GPU model with `label_selector` (e.g. `{\"model\": \"RTX PRO 6000\"}`) or pin exact GPUs with `preferred_node` + `resource_ids`.
4. Wait queue: if matching GPUs are busy, set `wait_if_busy=true` (optional `queue_ttl_hours`, default 24h, max 168h, auto-cleans abandoned queues) to enter the priority-aware wait queue (`HIGH` ahead of `NORMAL`, FIFO within the same priority). A queued response returns `granted=false` with `queued=true` (`lease.status=\"QUEUED\"`), so check `queued` or `lease.status` rather than only `granted`. Waiting caps another user's holder renewals to a finishing budget of `max(2h, 25% of initial lease duration)` (auto-extending waiters' queue TTL when used) and auto-promotes on release; check status via `resource_overview` or cancel via `resource_release(lease_id)`.
5. L2 semi-hard reservations: use `resource_reserve` / `resource_cancel_reservation` to book future GPU slots (up to 30 days ahead, 60s–7d duration). Soft avoidance protects upcoming reservations: auto-selection avoids cards with imminent reservations; pinned `NORMAL` requests overlapping another user's reservation are auto-truncated to `start_at` (if >= 10 min gap) or blocked/queued (if < 10 min); renewals cannot cross another user's reservation `start_at` without Web UI human override. At `start_at`, reservations auto-activate (preempting `SPOT` if needed) or join the queue head as `HIGH` priority without force-killing overtime `NORMAL` jobs.
6. Lifecycle & wake-up (no extra local binary needed): `resource_request` and `resource_renew` return `recommended_wake_at`, `recommended_wake_after_seconds`, and a signed read-only single-lease `watch_url` (no Bearer header required). Default wake-up rule: (a) when `lease.status == \"QUEUED\"`, `lease.priority == \"SPOT\"`, or your host has no timer tool, default directly to `curl -sSN \"${watch_url}&mode=stream\"` (blocks with 25s whitespace keepalive until the next event, outputs JSON and exits 0; after handling `EXPIRING_SOON`, append `&ignore_status=EXPIRING_SOON` if you want to keep waiting for expiry/preemption; on flaky networks omit `&mode=stream` for 30s long-polling returning 204/200; if your harness requires `--max-time` and `curl` exits with code 28 on timeout, the same signed `watch_url` remains valid across reconnects until token expiry — simply re-run it or check `resource_overview`); (b) for regular `NORMAL` leases when your host provides a one-shot timer/scheduler, default to scheduling a wake-up at `recommended_wake_at` instead of holding a long connection. Never poll in a `sleep` loop. On wake-up, check `resource_overview`, then either `resource_renew` (free when nobody is waiting; up to `max(2h, 25% of initial duration)` cumulative finishing extension with optional `reason` when another user is queued) or stop your workload and call `resource_release(lease_id)` immediately when done. (On GPU nodes with `/run/gpu-leases/$USER.json`, optional `gpu-lease-wait` is also available for local scripts.)";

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
                    "description": "Inspect all lab nodes and resources (GPU model, VRAM, utilization, UNREGISTERED_BUSY status, upcoming reservations), active leases, queued wait-list requests, and L2 reservations.",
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
                    "description": "Request a resource lease (supports exclusive or shared VRAM-budgeted mode, label_selector GPU model filtering, exact preferred_node + resource_ids targeting, topology-aware auto allocation, and optional FIFO wait queue via wait_if_busy). Returns `recommended_wake_at` for host timers and a signed read-only `watch_url` for zero-binary `curl -sSN \"${watch_url}&mode=stream\"` event blocking.",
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
                            "priority": { "type": "string", "enum": ["normal", "spot", "high"], "default": "normal", "description": "'normal' for regular usage, 'spot' for preemptible idle workloads, 'high' for queue-head priority (never force-kills running NORMAL; self-service requires non-empty 'reason' and is subject to weekly quota & max-hours cap unless admin)" },
                            "reason": { "type": "string", "description": "Optional reason shown in overview/Web UI (required for non-admin self-service priority='high', max 128 chars)" },
                            "share_mode": { "type": "string", "enum": ["exclusive", "shared"], "default": "exclusive", "description": "Default 'exclusive' (whole GPU ownership, omit for normal use); optional 'shared' to co-share a GPU within VRAM budget & slot cap" },
                            "vram_gb": { "type": "integer", "minimum": 0, "description": "Optional estimated VRAM budget as an integer in GB when share_mode is 'shared' (note: resource_overview labels.vram_gb is a string label, pass an integer here)" },
                            "task_name": { "type": "string", "description": "Short human-readable job label (max 128 chars)" },
                            "idempotency_key": { "type": "string", "description": "Optional stable client key to safely retry without creating duplicate leases" },
                            "preferred_node": { "type": "string", "description": "Pin to a specific machine, e.g. 'gpu-node-3'" },
                            "resource_ids": { "type": "array", "items": { "type": "string" }, "description": "Pin exact GPU IDs on preferred_node, e.g. ['0']" },
                            "label_selector": { "type": "object", "description": "Optional key-value label filter, e.g. {\"model\": \"RTX PRO 6000\"}" },
                            "wait_if_busy": { "type": "boolean", "default": false, "description": "If true and no matching resource is free now, enter FIFO wait queue (caps another user's holder renewals to a finishing budget of max(2h, 25% of initial duration) and auto-promotes on release)" },
                            "queue_ttl_hours": { "type": "number", "default": 24.0, "description": "Optional max hours to stay in wait queue before auto-expiring (default 24h, max 168h)" }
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
                    "description": "Renew an existing active or expiring lease. Free when no other user is waiting; when another user is queued, allows up to max(2h, 25% of initial duration) cumulative finishing extension (auto-extending waiters' queue TTL) with optional `reason`. Returns refreshed `recommended_wake_at` and `watch_url`.",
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
                            "add_hours": { "type": "number", "default": 1.0, "description": "Hours to add per call in (0, 168]; capped at max(2h, 25% of initial duration) total while another user is waiting in queue" },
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
                },
                {
                    "name": "resource_reserve",
                    "description": "Create an L2 semi-hard reservation for specific resource(s) on a node in a future time window (soft-avoided by new leases/renewals, auto-activates or joins HIGH queue head at start_at without force-killing running jobs).",
                    "annotations": {
                        "readOnlyHint": false,
                        "destructiveHint": false,
                        "idempotentHint": false,
                        "openWorldHint": false
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "node": { "type": "string", "description": "Target node name, e.g. 'gpu-node-3'" },
                            "kind": { "type": "string", "default": "gpu", "description": "Resource kind (default 'gpu')" },
                            "resource_ids": { "type": "array", "items": { "type": "string" }, "description": "Exact GPU/resource IDs to reserve, e.g. ['0']" },
                            "start_at": { "type": "string", "description": "Reservation start time in RFC3339 format (must be within 30 days)" },
                            "end_at": { "type": "string", "description": "Reservation end time in RFC3339 format (optional if hours is provided; duration 60s..168h)" },
                            "hours": { "type": "number", "description": "Duration in hours from start_at (optional if end_at is provided)" },
                            "share_mode": { "type": "string", "enum": ["exclusive", "shared"], "default": "exclusive", "description": "Default 'exclusive'; optional 'shared'" },
                            "vram_gb": { "type": "integer", "minimum": 0, "description": "Optional VRAM budget in GB when share_mode is 'shared'" },
                            "task_name": { "type": "string", "description": "Short human-readable job label (max 128 chars)" },
                            "reason": { "type": "string", "description": "Optional note/reason for the reservation (max 256 chars)" }
                        },
                        "required": ["node", "resource_ids", "start_at"]
                    }
                },
                {
                    "name": "resource_cancel_reservation",
                    "description": "Cancel a SCHEDULED L2 reservation (only the reservation owner or an admin can cancel).",
                    "annotations": {
                        "readOnlyHint": false,
                        "destructiveHint": true,
                        "idempotentHint": true,
                        "openWorldHint": false
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "reservation_id": { "type": "string", "description": "Reservation ID to cancel" }
                        },
                        "required": ["reservation_id"]
                    }
                }
            ]
        })),
        "tools/call" => handle_mcp_tool_call(&state, &headers, &user, &params),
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

#[derive(Deserialize)]
struct McpCancelReservationArgs {
    reservation_id: String,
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
    headers: &HeaderMap,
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
            let reservations = store
                .list_active_reservations(query.kind.as_deref(), now)
                .map_err(|e| json!({"code": -32603, "message": format!("reservations query failed: {e}")}))?;
            let idle_lease_ids = store
                .find_continuously_idle_lease_ids(&leases, now)
                .unwrap_or_default();
            let contested_meta = store.list_contested_renew_meta().unwrap_or_default();
            let priority_reasons = store.list_lease_priority_reasons().unwrap_or_default();
            let enriched_leases = enrich_active_leases(
                &store,
                &leases,
                &idle_lease_ids,
                &contested_meta,
                &priority_reasons,
                now,
            );
            let enriched_queued = enrich_queued_leases(&queued, &priority_reasons);
            let mut out = json!({
                "nodes": nodes,
                "active_leases": enriched_leases,
                "queued_leases": enriched_queued,
                "reservations": reservations,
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
            if priority == Priority::High {
                let is_idempotent_replay = match body.idempotency_key.as_deref() {
                    Some(key) => store
                        .has_idempotent_lease(&user.platform_user, key)
                        .map_err(|e| json!({"code": -32603, "message": e.to_string()}))?,
                    None => false,
                };
                if !is_idempotent_replay {
                    if let Err((_, code, msg)) = validate_high_priority_request(
                        &store,
                        user,
                        body.hours,
                        body.reason.as_deref(),
                        now,
                    ) {
                        return Err(json!({"code": code, "message": msg}));
                    }
                }
            }
            match store.request_lease_with_reason(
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
                body.reason.as_deref(),
                now,
            ) {
                Ok(out) => {
                    if out.granted
                        || out.queued
                        || !out.preempted_lease_ids.is_empty()
                        || out.soft_overrun_grace_triggered
                    {
                        state.notify_lease_change();
                    }
                    let mut val = serde_json::to_value(&out).unwrap_or(Value::Null);
                    if let Some(lease) = out.lease.as_ref() {
                        enrich_wake_hint(
                            &state,
                            &headers,
                            &mut val,
                            lease,
                            now,
                            out.estimated_available_at,
                        );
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
                    enrich_wake_hint(&state, &headers, &mut val, &outcome.lease, now, None);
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
        "resource_reserve" => {
            let body: ApiCreateReservationBody = parse_mcp_arguments(args)?;
            let params = body
                .into_params(user.platform_user.clone(), "reserved-agent-job")
                .map_err(|msg| json!({"code": -32602, "message": msg}))?;
            let store = state.store.lock().expect("lock store");
            let now = Utc::now();
            match store.create_reservation(&params, now) {
                Ok(reservation) => {
                    state.notify_lease_change();
                    json!({
                        "reserved": true,
                        "reservation": reservation,
                    })
                }
                Err(e) => json!({"reserved": false, "error": e.to_string()}),
            }
        }
        "resource_cancel_reservation" => {
            let args: McpCancelReservationArgs = parse_mcp_arguments(args)?;
            let store = state.store.lock().expect("lock store");
            match store.cancel_reservation(&args.reservation_id, &user.platform_user, user.is_admin) {
                Ok(cancelled) => {
                    if cancelled {
                        state.notify_lease_change();
                    }
                    json!({
                        "reservation_id": args.reservation_id,
                        "cancelled": cancelled,
                    })
                }
                Err(e) => {
                    let msg = e.to_string();
                    if msg.contains("forbidden") {
                        return Err(json!({"code": -32000, "message": msg}));
                    }
                    json!({"reservation_id": args.reservation_id, "cancelled": false, "error": msg})
                }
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
        assert!(body_b["expires_at"].as_str().is_some());
        assert!(body_b["recommended_wake_at"].as_str().is_some());
        assert!(body_b["recommended_wake_after_seconds"].as_i64().is_some());
        let promoted_watch_b = body_b["watch_url"].as_str().unwrap();
        assert!(promoted_watch_b.starts_with(&format!("/api/leases/{lease_b}/wait?watch_token=")));
        assert!(!promoted_watch_b.contains("was_queued=true"));
        assert!(body_b["next_actions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s.as_str().unwrap_or("").contains("resource_release")));
        assert!(body_b["next_actions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s.as_str().unwrap_or("").contains("wake-up")));
    }

    #[tokio::test]
    async fn test_watch_url_token_auth_and_stream_mode() {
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
                labels: BTreeMap::from([("model".into(), "RTX 5060 Ti".into())]),
                topo_group: "pcie-0".into(),
            })
            .unwrap();

        let state = AppState::new(store);
        let app = build_router(state.clone());

        // 1. Alice requests GPU with Host + X-Forwarded-Proto headers -> watch_url uses https origin
        let req_a = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/leases/request")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-alice")
                    .header("host", "lease.example.test")
                    .header("x-forwarded-proto", "https")
                    .body(Body::from(
                        json!({"kind":"gpu","count":1,"hours":2.0}).to_string(),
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
        let watch_url_a = a_json["watch_url"].as_str().unwrap().to_string();
        assert!(
            watch_url_a.starts_with(&format!(
                "https://lease.example.test/api/leases/{lease_a}/wait?watch_token="
            )),
            "unexpected watch_url_a: {watch_url_a}"
        );
        assert!(!watch_url_a.contains("was_queued=true"));

        // 2. Bob queues behind Alice -> watch_url includes &was_queued=true
        let req_b = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/leases/request")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-bob")
                    .header("host", "127.0.0.1:8787")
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
        let lease_b = b_json["lease"]["lease_id"].as_str().unwrap().to_string();
        let watch_url_b = b_json["watch_url"].as_str().unwrap().to_string();
        assert!(
            watch_url_b.starts_with(&format!(
                "http://127.0.0.1:8787/api/leases/{lease_b}/wait?watch_token="
            )),
            "unexpected watch_url_b: {watch_url_b}"
        );
        assert!(watch_url_b.ends_with("&was_queued=true"));
        assert_eq!(b_json["queue_position"], 1);
        assert!(b_json["estimated_available_at"].as_str().is_some());
        let queued_actions = b_json["next_actions"].as_array().unwrap();
        assert!(queued_actions[0]
            .as_str()
            .unwrap()
            .contains(&format!("curl -sSN \"{watch_url_b}&mode=stream\"")));
        assert!(!queued_actions[0]
            .as_str()
            .unwrap()
            .contains("Poll resource_overview"));
        assert!(queued_actions[1]
            .as_str()
            .unwrap()
            .contains(&format!("resource_release(lease_id='{lease_b}')")));

        let path_a = watch_url_a.strip_prefix("https://lease.example.test").unwrap();
        let path_b = watch_url_b.strip_prefix("http://127.0.0.1:8787").unwrap();
        let token_a = path_a.split("watch_token=").nth(1).unwrap();

        // 3. Tampered or cross-lease watch_token is rejected with 401 without Bearer header
        let bad_tok = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/leases/{lease_a}/wait?watch_token=9999999999.deadbeef&mode=stream"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_tok.status(), StatusCode::UNAUTHORIZED);

        let cross_lease = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/leases/{lease_b}/wait?watch_token={token_a}&mode=stream"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cross_lease.status(), StatusCode::UNAUTHORIZED);

        // Expired token check
        let expired_tok = state.sign_watch_token(&lease_a, now.timestamp() - 10);
        assert!(!state.verify_watch_token(&lease_a, &expired_tok, now.timestamp()));

        // 4. Long-poll with watch_token (no Bearer header) -> 204 No Content
        let lp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("{path_a}&timeout=1"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lp.status(), StatusCode::NO_CONTENT);

        // 5. Stream mode with watch_token (no Bearer header) blocks until Alice releases, then outputs valid JSON & closes
        let app_stream = app.clone();
        let stream_uri = format!("{path_b}&mode=stream");
        let stream_task = tokio::spawn(async move {
            let resp = app_stream
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(stream_uri)
                        .header("host", "127.0.0.1:8787")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            axum::body::to_bytes(resp.into_body(), 1024 * 1024)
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

        let stream_bytes = tokio::time::timeout(Duration::from_secs(3), stream_task)
            .await
            .expect("stream should resolve immediately on promotion")
            .unwrap();
        let stream_json: Value = serde_json::from_slice(&stream_bytes).unwrap();
        assert_eq!(stream_json["event"], "ACTIVE");
        assert_eq!(stream_json["lease_id"], lease_b);
        assert!(stream_json["next_actions"][0]
            .as_str()
            .unwrap()
            .contains("promoted"));
        assert!(stream_json["expires_at"].as_str().is_some());
        assert!(stream_json["recommended_wake_at"].as_str().is_some());
        assert!(stream_json["recommended_wake_after_seconds"].as_i64().is_some());
        let promoted_watch = stream_json["watch_url"].as_str().unwrap();
        assert!(
            promoted_watch.starts_with(&format!(
                "http://127.0.0.1:8787/api/leases/{lease_b}/wait?watch_token="
            )),
            "unexpected promoted watch_url: {promoted_watch}"
        );
        assert!(!promoted_watch.contains("was_queued=true"));
        let promoted_actions = stream_json["next_actions"].as_array().unwrap();
        assert!(promoted_actions
            .iter()
            .any(|s| s.as_str().unwrap_or("").contains(promoted_watch)));
        assert!(promoted_actions
            .iter()
            .any(|s| s.as_str().unwrap_or("").contains(&format!("resource_release(lease_id='{lease_b}')"))));

        // Verify refreshed watch_url from ACTIVE promotion is accepted without Bearer auth
        let promoted_path = promoted_watch.strip_prefix("http://127.0.0.1:8787").unwrap();
        let lp_promoted = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("{promoted_path}&timeout=1"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lp_promoted.status(), StatusCode::NO_CONTENT);

        // 6. MCP resource_renew also returns refreshed watch_url
        let mcp_renew = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-bob")
                    .header("host", "10.0.0.2:8787")
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 42,
                            "method": "tools/call",
                            "params": {
                                "name": "resource_renew",
                                "arguments": { "lease_id": lease_b, "add_hours": 1.0 }
                            }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(mcp_renew.status(), StatusCode::OK);
        let renew_rpc: Value = serde_json::from_slice(
            &axum::body::to_bytes(mcp_renew.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        let renew_text = renew_rpc["result"]["content"][0]["text"].as_str().unwrap();
        let renew_payload: Value = serde_json::from_str(renew_text).unwrap();
        let renewed_watch = renew_payload["watch_url"].as_str().unwrap();
        assert!(renewed_watch.starts_with(&format!(
            "http://10.0.0.2:8787/api/leases/{lease_b}/wait?watch_token="
        )));

        // 7. ignore_status=EXPIRING_SOON skips EXPIRING_SOON and blocks until RELEASED
        let path_b_renewed = renewed_watch.strip_prefix("http://10.0.0.2:8787").unwrap();
        {
            let store = state.store.lock().unwrap();
            let future = Utc::now() + chrono::Duration::seconds(7200 - 300);
            let moved = store.tick(future).unwrap();
            assert!(moved.iter().any(|l| l.lease_id == lease_b && l.status == LeaseStatus::ExpiringSoon));
        }
        // Without ignore_status, returns EXPIRING_SOON immediately
        let immediate = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("{path_b_renewed}&mode=stream"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(immediate.status(), StatusCode::OK);
        let imm_json: Value = serde_json::from_slice(
            &axum::body::to_bytes(immediate.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(imm_json["event"], "EXPIRING_SOON");

        // With ignore_status=EXPIRING_SOON, blocks until Bob releases, then returns RELEASED
        let app_ign = app.clone();
        let ign_uri = format!("{path_b_renewed}&mode=stream&ignore_status=EXPIRING_SOON");
        let ign_task = tokio::spawn(async move {
            let resp = app_ign
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(ign_uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap()
        });

        tokio::time::sleep(Duration::from_millis(120)).await;
        let rel_b = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/leases/{lease_b}/release"))
                    .header("authorization", "Bearer sk-bob")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rel_b.status(), StatusCode::OK);

        let ign_bytes = tokio::time::timeout(Duration::from_secs(3), ign_task)
            .await
            .expect("ignore_status stream should wake on RELEASED")
            .unwrap();
        let ign_json: Value = serde_json::from_slice(&ign_bytes).unwrap();
        assert_eq!(ign_json["event"], "RELEASED");
    }

    #[tokio::test]
    async fn test_node_sync_notifies_waiters_when_tick_transitions_leases() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        let past = Utc::now() - chrono::Duration::hours(2);
        store
            .upsert_user("admin", "sk-admin", true, 4, None, past)
            .unwrap();
        store
            .upsert_user("alice", "sk-alice", false, 4, None, past)
            .unwrap();
        store
            .upsert_user("bob", "sk-bob", false, 4, None, past)
            .unwrap();
        store
            .upsert_resource(&Resource {
                node: "node-1".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: BTreeMap::from([("vram_gb".into(), "48".into())]),
                topo_group: "sw0".into(),
            })
            .unwrap();
        store.record_node_heartbeat("node-1", past).unwrap();

        // Alice gets a 1h lease starting 2h ago (so by Utc::now() its grace period has elapsed)
        let a_out = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "expired-job".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-1".into()),
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                past,
            )
            .unwrap();
        assert!(a_out.granted);

        // Bob queues behind Alice (queue TTL 6h so still valid at Utc::now())
        let b_out = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "queued-job".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-1".into()),
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: Some(6 * 3600),
                },
                past + chrono::Duration::seconds(5),
            )
            .unwrap();
        assert!(b_out.queued);
        let lease_b = b_out.lease.unwrap().lease_id;

        let state = AppState::new(store);
        let app = build_router(state.clone());

        // Start Bob's long-poll wait BEFORE api_node_sync runs tick()
        let app_wait = app.clone();
        let wait_uri = format!("/api/leases/{lease_b}/wait?timeout=15&was_queued=true");
        let wait_task = tokio::spawn(async move {
            app_wait
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(wait_uri)
                        .header("authorization", "Bearer sk-bob")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
        });

        tokio::time::sleep(Duration::from_millis(120)).await;

        // Trigger api_node_sync: store.tick(now) releases Alice and promotes Bob, and MUST notify waiters
        let sync_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/node/sync")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-admin")
                    .body(Body::from(
                        json!({"node": "node-1", "resources": []}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sync_resp.status(), StatusCode::OK);

        // Waiter must wake up immediately (< 3s, well before 15s long-poll timeout)
        let resp_b = tokio::time::timeout(Duration::from_secs(3), wait_task)
            .await
            .expect("api_node_sync should notify waiting long-pollers")
            .unwrap();
        assert_eq!(resp_b.status(), StatusCode::OK);
        let body_b: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp_b.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body_b["event"], "ACTIVE");
        assert_eq!(body_b["lease_id"], lease_b);
    }

    #[tokio::test]
    async fn test_soft_overrun_non_queuing_request_notifies_waiters_rest_and_mcp() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        store.set_soft_overrun_when_uncontested(true);
        let now = Utc::now();
        let past = now - chrono::Duration::minutes(70);
        store
            .upsert_user("alice", "sk-alice", false, 4, None, past)
            .unwrap();
        store
            .upsert_user("bob", "sk-bob", false, 4, None, past)
            .unwrap();
        for node in ["node-rest", "node-mcp"] {
            store
                .upsert_resource(&Resource {
                    node: node.into(),
                    kind: "gpu".into(),
                    resource_id: "0".into(),
                    labels: BTreeMap::from([("vram_gb".into(), "48".into())]),
                    topo_group: "sw0".into(),
                })
                .unwrap();
            store.record_node_heartbeat(node, now).unwrap();
        }

        // Alice holds two expired (soft-overrun) 1h leases starting 70m ago
        let alice_rest = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "soft-rest".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-rest".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                past,
            )
            .unwrap()
            .lease
            .unwrap();
        let alice_mcp = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "soft-mcp".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-mcp".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                past,
            )
            .unwrap()
            .lease
            .unwrap();
        store.tick(now).unwrap();
        assert_eq!(
            store.get_lease(&alice_rest.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon
        );
        assert_eq!(
            store.get_lease(&alice_mcp.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon
        );

        let state = AppState::new(store);
        let app = build_router(state.clone());

        // 1. REST api_request_lease with wait_if_busy=false must wake Alice's waiter and omit internal field
        let app_wait_rest = app.clone();
        let rest_wait_uri = format!(
            "/api/leases/{}/wait?timeout=15&ignore_status=EXPIRING_SOON",
            alice_rest.lease_id
        );
        let rest_wait_task = tokio::spawn(async move {
            app_wait_rest
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(rest_wait_uri)
                        .header("authorization", "Bearer sk-alice")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(120)).await;

        let bob_rest_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/leases/request")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-bob")
                    .body(Body::from(
                        json!({
                            "kind": "gpu",
                            "count": 1,
                            "hours": 1.0,
                            "preferred_node": "node-rest",
                            "wait_if_busy": false
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bob_rest_resp.status(), StatusCode::OK);
        let bob_rest_json: Value = serde_json::from_slice(
            &axum::body::to_bytes(bob_rest_resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(bob_rest_json["granted"], false);
        assert!(bob_rest_json.get("soft_overrun_grace_triggered").is_none());

        let alice_rest_woke = tokio::time::timeout(Duration::from_secs(3), rest_wait_task)
            .await
            .expect("REST soft-overrun transition must wake long-poll waiter")
            .unwrap();
        assert_eq!(alice_rest_woke.status(), StatusCode::OK);
        let alice_rest_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(alice_rest_woke.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(alice_rest_body["event"], "GRACE_PERIOD");

        // 2. MCP resource_request with wait_if_busy=false must also wake Alice's waiter
        let app_wait_mcp = app.clone();
        let mcp_wait_uri = format!(
            "/api/leases/{}/wait?timeout=15&ignore_status=EXPIRING_SOON",
            alice_mcp.lease_id
        );
        let mcp_wait_task = tokio::spawn(async move {
            app_wait_mcp
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(mcp_wait_uri)
                        .header("authorization", "Bearer sk-alice")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(120)).await;

        let bob_mcp_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer sk-bob")
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 99,
                            "method": "tools/call",
                            "params": {
                                "name": "resource_request",
                                "arguments": {
                                    "kind": "gpu",
                                    "count": 1,
                                    "hours": 1.0,
                                    "preferred_node": "node-mcp",
                                    "wait_if_busy": false
                                }
                            }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bob_mcp_resp.status(), StatusCode::OK);

        let alice_mcp_woke = tokio::time::timeout(Duration::from_secs(3), mcp_wait_task)
            .await
            .expect("MCP soft-overrun transition must wake long-poll waiter")
            .unwrap();
        assert_eq!(alice_mcp_woke.status(), StatusCode::OK);
        let alice_mcp_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(alice_mcp_woke.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(alice_mcp_body["event"], "GRACE_PERIOD");
    }
}

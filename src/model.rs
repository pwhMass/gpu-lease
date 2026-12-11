use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// 租约优先级：Spot(闲置利用/可抢占) < Normal(正常使用) < High(隐藏管理员派发档)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Priority {
    Spot = 0,
    Normal = 10,
    High = 20,
}

impl Priority {
    pub fn as_i64(self) -> i64 {
        self as i64
    }

    pub fn from_i64(v: i64) -> Self {
        match v {
            x if x >= 20 => Self::High,
            x if x >= 10 => Self::Normal,
            _ => Self::Spot,
        }
    }

    pub fn parse(s: &str) -> Self {
        Self::parse_strict(s).unwrap_or(Self::Normal)
    }

    pub fn parse_strict(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "spot" => Some(Self::Spot),
            "normal" => Some(Self::Normal),
            "high" => Some(Self::High),
            _ => None,
        }
    }
}

/// 资源占用模式：Exclusive（整卡独占，默认）或 Shared（按显存预算与并发名额共享同卡）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ShareMode {
    #[default]
    Exclusive,
    Shared,
}

impl ShareMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exclusive => "EXCLUSIVE",
            Self::Shared => "SHARED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "exclusive" => Some(Self::Exclusive),
            "shared" => Some(Self::Shared),
            _ => None,
        }
    }
}

fn is_exclusive_mode(mode: &ShareMode) -> bool {
    *mode == ShareMode::Exclusive
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// 租约生命周期状态机
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LeaseStatus {
    Queued,
    Active,
    ExpiringSoon,
    GracePeriod,
    Preempted,
    Released,
}

impl LeaseStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "QUEUED",
            Self::Active => "ACTIVE",
            Self::ExpiringSoon => "EXPIRING_SOON",
            Self::GracePeriod => "GRACE_PERIOD",
            Self::Preempted => "PREEMPTED",
            Self::Released => "RELEASED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "QUEUED" => Some(Self::Queued),
            "ACTIVE" => Some(Self::Active),
            "EXPIRING_SOON" => Some(Self::ExpiringSoon),
            "GRACE_PERIOD" => Some(Self::GracePeriod),
            "PREEMPTED" => Some(Self::Preempted),
            "RELEASED" => Some(Self::Released),
            _ => None,
        }
    }

    /// 是否允许 cgroups 放行新进程打开资源
    pub fn allows_new_open(self) -> bool {
        matches!(self, Self::Active | Self::ExpiringSoon)
    }

    /// 是否需要唤醒 Agent 做决策
    pub fn requires_agent_attention(self) -> bool {
        matches!(
            self,
            Self::ExpiringSoon | Self::GracePeriod | Self::Preempted | Self::Released
        )
    }
}

/// L2 半硬预约状态机
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReservationStatus {
    Scheduled,
    Activated,
    Queued,
    Cancelled,
    Expired,
}

impl ReservationStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "SCHEDULED",
            Self::Activated => "ACTIVATED",
            Self::Queued => "QUEUED",
            Self::Cancelled => "CANCELLED",
            Self::Expired => "EXPIRED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "SCHEDULED" => Some(Self::Scheduled),
            "ACTIVATED" => Some(Self::Activated),
            "QUEUED" => Some(Self::Queued),
            "CANCELLED" => Some(Self::Cancelled),
            "EXPIRED" => Some(Self::Expired),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reservation {
    pub reservation_id: String,
    pub platform_user: String,
    pub node: String,
    pub kind: String,
    pub resource_ids: Vec<String>,
    #[serde(default)]
    pub share_mode: ShareMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_gb: Option<u32>,
    pub start_at: DateTime<Utc>,
    pub end_at: DateTime<Utc>,
    pub task_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub status: ReservationStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateReservationParams {
    pub platform_user: String,
    pub node: String,
    pub kind: String,
    pub resource_ids: Vec<String>,
    #[serde(default)]
    pub share_mode: ShareMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_gb: Option<u32>,
    pub start_at: DateTime<Utc>,
    pub end_at: DateTime<Utc>,
    pub task_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// 通用可调度资源：既可以是 GPU（kind="gpu", resource_id="0"），也可以是 CPU 池/开发板/NPU 等
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Resource {
    pub node: String,
    pub kind: String,
    pub resource_id: String,
    pub labels: BTreeMap<String, String>,
    /// 拓扑亲和组（如 "sw0", "sw1", "numa0"）
    pub topo_group: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserRecord {
    pub platform_user: String,
    pub is_admin: bool,
    pub max_concurrent: usize,
    pub webhook_url: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UserNodeBinding {
    pub platform_user: String,
    pub node: String,
    pub linux_username: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeBindingStatus {
    pub node: String,
    pub linux_username: String,
    pub is_explicit: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lease {
    pub lease_id: String,
    pub platform_user: String,
    pub node: String,
    pub kind: String,
    pub resource_ids: Vec<String>,
    pub priority: Priority,
    #[serde(default)]
    pub share_mode: ShareMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_gb: Option<u32>,
    pub status: LeaseStatus,
    pub task_name: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub grace_ends_at: DateTime<Utc>,
}

/// 返回给 AI Agent 或写入 `/run/gpu-leases/<user>.json` 的可行动决策载荷
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionPayload {
    pub event: LeaseStatus,
    pub lease_id: String,
    pub node: String,
    pub kind: String,
    pub resource_ids: Vec<String>,
    pub priority: Priority,
    pub remaining_seconds: i64,
    pub grace_remaining_seconds: i64,
    pub can_renew: bool,
    pub next_actions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended_wake_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended_wake_after_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watch_url: Option<String>,
}

impl ActionPayload {
    pub fn from_lease(lease: &Lease, now: DateTime<Utc>, can_renew: bool) -> Self {
        let remaining_seconds = (lease.expires_at - now).num_seconds().max(0);
        let grace_remaining_seconds = (lease.grace_ends_at - now).num_seconds().max(0);

        let next_actions = match lease.status {
            LeaseStatus::Queued => vec![
                "Queued for resource; wait for promotion via watch_url (curl -sSN \"${watch_url}&mode=stream\") instead of polling".into(),
                format!(
                    "Call resource_release(lease_id='{}') to cancel queued request",
                    lease.lease_id
                ),
            ],
            LeaseStatus::Active => vec![],
            LeaseStatus::ExpiringSoon => {
                if can_renew {
                    vec![
                        format!(
                            "Call resource_renew(lease_id='{}') if workload needs more time",
                            lease.lease_id
                        ),
                        "Or save checkpoint and call resource_release when done".into(),
                    ]
                } else {
                    vec![
                        "Cannot renew due to waiting queue; send SIGUSR1 to save checkpoint".into(),
                        format!(
                            "Call resource_release(lease_id='{}') once checkpoint is written",
                            lease.lease_id
                        ),
                    ]
                }
            }
            LeaseStatus::GracePeriod => vec![
                "Grace period active: new device opens are blocked, existing process still running"
                    .into(),
                "Save checkpoint immediately; hard kill will run when grace_remaining_seconds == 0"
                    .into(),
                format!(
                    "Call resource_release(lease_id='{}') after exit",
                    lease.lease_id
                ),
            ],
            LeaseStatus::Preempted => vec![
                "Preempted by higher-priority workload: drain gateway and sleep/exit immediately"
                    .into(),
                format!(
                    "Call resource_release(lease_id='{}') within grace window",
                    lease.lease_id
                ),
            ],
            LeaseStatus::Released => vec!["Lease released; no further action required".into()],
        };

        Self {
            event: lease.status,
            lease_id: lease.lease_id.clone(),
            node: lease.node.clone(),
            kind: lease.kind.clone(),
            resource_ids: lease.resource_ids.clone(),
            priority: lease.priority,
            remaining_seconds,
            grace_remaining_seconds,
            can_renew,
            next_actions,
            expires_at: None,
            recommended_wake_at: None,
            recommended_wake_after_seconds: None,
            watch_url: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestParams {
    pub platform_user: String,
    pub kind: String,
    pub count: usize,
    pub duration_secs: i64,
    pub priority: Priority,
    pub task_name: String,
    #[serde(default)]
    pub label_selector: BTreeMap<String, String>,
    pub preferred_node: Option<String>,
    /// 可选精确指定该节点上的具体资源 ID（如 ["0"] 或 ["2", "3"]），不跨机漂移
    #[serde(default)]
    pub resource_ids: Option<Vec<String>>,
    /// 资源占用模式（默认 Exclusive 整卡独占；Shared 允许按显存预算与并发名额拼卡）
    #[serde(default, skip_serializing_if = "is_exclusive_mode")]
    pub share_mode: ShareMode,
    /// Shared 模式下的预计显存预算（GB，可选；未填按轻量 0 GB 计入名额）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_gb: Option<u32>,
    pub idempotency_key: Option<String>,
    /// 无空闲资源时是否进入轻量化 FIFO 排队队列（默认 false，立即返回）
    #[serde(default, skip_serializing_if = "is_false")]
    pub wait_if_busy: bool,
    /// 排队最大等待 TTL（秒，可选；默认 24 小时，上限 168 小时 / 7 天，超时自动失效防幽灵占卡）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_ttl_secs: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestOutcome {
    pub granted: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub queued: bool,
    pub lease: Option<Lease>,
    pub preempted_lease_ids: Vec<String>,
    pub message: String,
    pub next_actions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_position: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_available_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_contention_warning: Option<String>,
    /// 内部标记：本次请求是否将软超期持卡人转入 GRACE_PERIOD（不对外序列化，供网关唤醒长连接）
    #[serde(skip)]
    pub soft_overrun_grace_triggered: bool,
}

/// 续租响应：兼容平铺的 Lease 字段，并在有竞争排队时附带简洁的半自觉加时预算与顺延信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenewOutcome {
    #[serde(flatten)]
    pub lease: Lease,
    #[serde(default, skip_serializing_if = "is_false")]
    pub contested: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contested_renew_used_hours: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contested_renew_remaining_hours: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extended_waiters: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub next_actions: Vec<String>,
}

/// 节点上报的单张卡实机只读观测（显存占用、GPU 利用率与计算进程）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceProcessView {
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    pub used_mem_mib: u32,
    pub process_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ResourceTelemetry {
    pub mem_used_mib: u32,
    pub mem_total_mib: u32,
    pub gpu_util_pct: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_gpu_util_pct: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_util_pct: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_mem_util_pct: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_samples: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub processes: Vec<ResourceProcessView>,
}

impl ResourceTelemetry {
    /// 窗口内有效峰值 GPU 算力（兼容老版本 Agent 未上报 max_gpu_util_pct 的场景）
    pub fn effective_peak_gpu_util_pct(&self) -> u32 {
        self.max_gpu_util_pct
            .unwrap_or(self.gpu_util_pct)
            .max(self.gpu_util_pct)
            .min(100)
    }

    /// 窗口内有效峰值显存控制器带宽利用率（未上报时为 0）
    pub fn effective_peak_mem_util_pct(&self) -> u32 {
        self.max_mem_util_pct
            .or(self.mem_util_pct)
            .unwrap_or(0)
            .min(100)
    }

    /// 判断本周期是否存在有效计算活动（显存达标且算力峰值或显存带宽峰值达标）
    pub fn is_compute_active(&self, vram_threshold_mib: u32, util_threshold_pct: u32) -> bool {
        self.mem_used_mib >= vram_threshold_mib
            && (self.effective_peak_gpu_util_pct() >= util_threshold_pct
                || self.effective_peak_mem_util_pct() >= util_threshold_pct)
    }
}

/// 节点定时向中心上报自身资源，并在同一次响应里拉取本机期望状态（Pull-only）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSyncRequest {
    pub node: String,
    pub resources: Vec<Resource>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub telemetry: BTreeMap<String, ResourceTelemetry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSyncResponse {
    pub node: String,
    pub server_time: DateTime<Utc>,
    pub active_leases: Vec<Lease>,
    pub linux_user_map: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResourceAvailability {
    Free,
    SharedAvailable,
    PreemptibleSpot,
    UnregisteredBusy,
    Busy,
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharedHolderView {
    pub lease_id: String,
    pub held_by: String,
    pub task_name: String,
    pub priority: Priority,
    #[serde(default)]
    pub share_mode: ShareMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_gb: Option<u32>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceStatusView {
    pub kind: String,
    pub resource_id: String,
    pub labels: BTreeMap<String, String>,
    pub topo_group: String,
    pub availability: ResourceAvailability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub held_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share_mode: Option<ShareMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocated_vram_gb: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_vram_gb: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_slots_used: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_slots_max: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_holders: Vec<SharedHolderView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<ResourceTelemetry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upcoming_reservations: Vec<Reservation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeOverview {
    pub node: String,
    pub online: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seen_at: Option<DateTime<Utc>>,
    pub resources: Vec<ResourceStatusView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeedbackMessage {
    pub id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<i64>,
    pub platform_user: String,
    pub category: String,
    pub content: String,
    pub created_at: DateTime<Utc>,
}

/// Admin GPU 利用率看板统计窗口
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AnalyticsRange {
    #[default]
    Day,
    Week,
    Month,
}

impl AnalyticsRange {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "day" | "24h" => Some(Self::Day),
            "week" | "7d" => Some(Self::Week),
            "month" | "30d" => Some(Self::Month),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
        }
    }

    pub fn bucket_granularity(self) -> &'static str {
        match self {
            Self::Day => "hour",
            Self::Week | Self::Month => "day",
        }
    }
}

/// 租期 GPU 利用效率评级
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EfficiencyGrade {
    NoData,
    High,
    Medium,
    VramIdle,
    LowIdle,
}

impl EfficiencyGrade {
    pub fn classify(
        sample_count: u64,
        active_compute_rate_pct: f64,
        vram_held_idle_rate_pct: f64,
    ) -> Self {
        if sample_count == 0 {
            Self::NoData
        } else if active_compute_rate_pct >= 50.0 {
            Self::High
        } else if active_compute_rate_pct >= 20.0 {
            Self::Medium
        } else if vram_held_idle_rate_pct >= 50.0 {
            Self::VramIdle
        } else {
            Self::LowIdle
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UtilizationSummary {
    pub total_samples: u64,
    pub sampled_gpu_hours: f64,
    pub leased_rate_pct: f64,
    pub vram_occupied_rate_pct: f64,
    pub active_compute_rate_pct: f64,
    pub vram_held_idle_rate_pct: f64,
    #[serde(default)]
    pub leased_vram_held_idle_rate_pct: f64,
    #[serde(default)]
    pub spot_or_unleased_vram_idle_rate_pct: f64,
    pub empty_idle_rate_pct: f64,
    pub leased_waste_rate_pct: f64,
    pub avg_gpu_util_pct: f64,
    pub avg_vram_util_pct: f64,
    pub lease_count: usize,
    pub low_efficiency_lease_count: usize,
    pub insights: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UtilizationTrendPoint {
    pub label: String,
    pub bucket_start: DateTime<Utc>,
    pub samples: u64,
    pub leased_rate_pct: f64,
    pub vram_occupied_rate_pct: f64,
    pub active_compute_rate_pct: f64,
    pub vram_held_idle_rate_pct: f64,
    pub avg_gpu_util_pct: f64,
    pub avg_vram_util_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HourlyHeatmapBucket {
    pub hour: u32,
    pub samples: u64,
    pub leased_rate_pct: f64,
    pub vram_occupied_rate_pct: f64,
    pub active_compute_rate_pct: f64,
    pub avg_gpu_util_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpuUtilizationRow {
    pub node: String,
    pub kind: String,
    pub resource_id: String,
    pub model: String,
    pub samples: u64,
    pub sampled_gpu_hours: f64,
    pub leased_rate_pct: f64,
    pub vram_occupied_rate_pct: f64,
    pub active_compute_rate_pct: f64,
    pub vram_held_idle_rate_pct: f64,
    #[serde(default)]
    pub leased_vram_held_idle_rate_pct: f64,
    #[serde(default)]
    pub spot_or_unleased_vram_idle_rate_pct: f64,
    pub avg_gpu_util_pct: f64,
    pub avg_vram_util_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserUtilizationRow {
    pub platform_user: String,
    pub lease_count: usize,
    pub sampled_gpu_hours: f64,
    pub vram_occupied_rate_pct: f64,
    pub active_compute_rate_pct: f64,
    pub vram_held_idle_rate_pct: f64,
    pub empty_idle_rate_pct: f64,
    pub avg_gpu_util_pct: f64,
    pub avg_vram_util_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseUtilizationRow {
    pub lease_id: String,
    pub platform_user: String,
    pub node: String,
    pub kind: String,
    pub resource_ids: Vec<String>,
    pub share_mode: ShareMode,
    pub priority: Priority,
    pub status: LeaseStatus,
    pub task_name: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub sample_count: u64,
    pub sampled_minutes: u64,
    pub vram_occupied_rate_pct: f64,
    pub active_compute_rate_pct: f64,
    pub vram_held_idle_rate_pct: f64,
    pub empty_idle_rate_pct: f64,
    pub avg_gpu_util_pct: f64,
    pub max_gpu_util_pct: u32,
    pub avg_vram_util_pct: f64,
    pub max_vram_used_mib: u32,
    pub mem_total_mib: u32,
    pub efficiency_grade: EfficiencyGrade,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UtilizationAnalyticsResponse {
    pub range: String,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub generated_at: DateTime<Utc>,
    pub bucket_granularity: String,
    pub summary: UtilizationSummary,
    pub trend: Vec<UtilizationTrendPoint>,
    pub hourly_heatmap: Vec<HourlyHeatmapBucket>,
    pub by_gpu: Vec<GpuUtilizationRow>,
    pub by_user: Vec<UserUtilizationRow>,
    pub lease_breakdown: Vec<LeaseUtilizationRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseTimeseriesPoint {
    pub bucket_start: DateTime<Utc>,
    pub samples: u64,
    pub avg_gpu_util_pct: f64,
    pub max_gpu_util_pct: u32,
    pub avg_vram_util_pct: f64,
    pub avg_vram_used_mib: u32,
    pub max_vram_used_mib: u32,
    pub mem_total_mib: u32,
    pub active_compute_rate_pct: f64,
    pub vram_occupied_rate_pct: f64,
    #[serde(default)]
    pub vram_held_idle_rate_pct: f64,
    pub avg_process_count: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseTimeseriesResponse {
    pub lease: LeaseUtilizationRow,
    pub bucket_secs: i64,
    pub total_samples: u64,
    pub first_sample_at: Option<DateTime<Utc>>,
    pub last_sample_at: Option<DateTime<Utc>>,
    pub points: Vec<LeaseTimeseriesPoint>,
}

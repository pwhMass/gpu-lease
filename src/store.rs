use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use sha2::{Digest, Sha256};

use crate::model::{
    CreateReservationParams, FeedbackMessage, Lease, LeaseStatus, NodeBindingStatus, NodeOverview,
    Priority, RenewOutcome, RequestOutcome, RequestParams, Reservation, ReservationStatus,
    Resource, ResourceAvailability, ResourceStatusView, ResourceTelemetry, ShareMode,
    SharedHolderView, UserNodeBinding, UserRecord,
};
use crate::policy::{EffectiveUserPolicy, PolicyConfig, PolicyManager, PolicyStatus};

const DEFAULT_WARN_SECS: i64 = 15 * 60;

fn effective_warn_secs(created_at: DateTime<Utc>, expires_at: DateTime<Utc>) -> i64 {
    let total_secs = (expires_at - created_at).num_seconds().max(0);
    DEFAULT_WARN_SECS.min(total_secs / 3)
}
const DEFAULT_SPOT_PREEMPT_GRACE_SECS: i64 = 5;
pub const NODE_OFFLINE_SECS: i64 = 30;
pub const DEFAULT_MAX_SHARED_PER_RESOURCE: usize = 4;
pub const MAX_LEASE_DURATION_SECS: i64 = 7 * 24 * 3600;
pub const MAX_LEASE_TOTAL_REMAINING_SECS: i64 = 14 * 24 * 3600;
pub const MAX_TASK_NAME_CHARS: usize = 128;
pub const DEFAULT_QUEUE_TTL_SECS: i64 = 24 * 3600;
pub const MAX_QUEUE_TTL_SECS: i64 = 7 * 24 * 3600;
/// 半自觉模式：有其他用户排队等待时，当前持卡人自动“收尾加时”额度的最低保底（2 小时），
/// 实际额度按 `contested_renew_budget_secs` 计算为 `max(2h, 原租期 × 25%)`
pub const MAX_CONTESTED_RENEW_SECS: i64 = 2 * 3600;
pub const MAX_RENEW_REASON_CHARS: usize = 128;

/// 计算有竞争排队时的自动收尾加时额度：`max(2h, 原租期 × 25%)`
pub fn contested_renew_budget_secs(initial_duration_secs: i64) -> i64 {
    MAX_CONTESTED_RENEW_SECS.max(initial_duration_secs.max(0) / 4)
}
/// 活跃租约连续空转满 10 分钟且实机显存 < 512 MiB、计算进程为 0 时在面板/API 标记为疑似空转
pub const IDLE_WARNING_THRESHOLD_SECS: i64 = 10 * 60;
/// 预约防爽约与软超期自动回收的连续空转阈值（30 分钟，保守防误杀）
pub const IDLE_LEASE_THRESHOLD_SECS: i64 = 30 * 60;
pub const IDLE_VRAM_THRESHOLD_MIB: u32 = 512;
/// L2 半硬预约：最长提前 30 天预约，单次 60s ~ 7 天；空档 < 10 分钟时不发跨界常规租约
pub const MAX_RESERVATION_LEAD_SECS: i64 = 30 * 24 * 3600;
pub const MIN_RESERVATION_DURATION_SECS: i64 = 60;
pub const MIN_RESERVATION_GAP_SECS: i64 = 10 * 60;
pub const MAX_RESERVATION_REASON_CHARS: usize = 256;

pub fn hash_token(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub const DEFAULT_HIGH_SELF_SERVICE_WEEKLY_QUOTA: usize = 2;
pub const DEFAULT_HIGH_SELF_SERVICE_MAX_HOURS: f64 = 6.0;

#[derive(Debug, Clone)]
pub struct SchedulerPolicy {
    /// 无人排队/无即将触发的他人预约/非空转时，非 Spot 租约到期暂不强停（软超期）；
    /// 一旦有他人申卡或排队立刻切 10 分钟宽限期。
    pub soft_overrun_when_uncontested: bool,
    /// 普通用户每 7 天可自助发起 HIGH 优先插队的次数上限（0 = 退化为仅管理员可用 HIGH）
    pub high_self_service_weekly_quota: usize,
    /// 普通用户自助 HIGH 单次最大时长（小时）
    pub high_self_service_max_hours: f64,
}

impl Default for SchedulerPolicy {
    fn default() -> Self {
        Self {
            soft_overrun_when_uncontested: false,
            high_self_service_weekly_quota: DEFAULT_HIGH_SELF_SERVICE_WEEKLY_QUOTA,
            high_self_service_max_hours: DEFAULT_HIGH_SELF_SERVICE_MAX_HOURS,
        }
    }
}

pub struct LeaseStore {
    conn: Connection,
    policy: SchedulerPolicy,
    policy_manager: PolicyManager,
}

impl LeaseStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path).context("open sqlite lease db")?;
        let store = Self {
            conn,
            policy: SchedulerPolicy::default(),
            policy_manager: PolicyManager::empty(),
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let store = Self {
            conn,
            policy: SchedulerPolicy::default(),
            policy_manager: PolicyManager::empty(),
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn policy(&self) -> &SchedulerPolicy {
        &self.policy
    }

    pub fn policy_manager(&self) -> &PolicyManager {
        &self.policy_manager
    }

    pub fn policy_manager_mut(&mut self) -> &mut PolicyManager {
        &mut self.policy_manager
    }

    pub fn set_policy_config(&mut self, config: PolicyConfig) {
        self.policy_manager.set_config(config);
    }

    pub fn set_policy_manager(&mut self, manager: PolicyManager) {
        self.policy_manager = manager;
    }

    pub fn reload_policy(&mut self) -> Result<bool> {
        self.policy_manager.reload()
    }

    pub fn reload_policy_if_changed(&mut self) -> bool {
        self.policy_manager.reload_if_changed()
    }

    pub fn policy_status(&self) -> PolicyStatus {
        self.policy_manager.status()
    }

    fn lookup_user_flags(&self, platform_user: &str) -> (bool, usize) {
        self.conn
            .query_row(
                "SELECT is_admin, max_concurrent FROM users WHERE platform_user = ?1",
                params![platform_user],
                |row| {
                    let is_admin = row.get::<_, i64>(0)? != 0;
                    let max_concurrent = row.get::<_, i64>(1)?.max(0) as usize;
                    Ok((is_admin, max_concurrent))
                },
            )
            .optional()
            .ok()
            .flatten()
            .unwrap_or((false, 0))
    }

    pub fn effective_policy_for(
        &self,
        platform_user: &str,
        is_admin: bool,
    ) -> EffectiveUserPolicy {
        self.effective_policy_for_at(platform_user, is_admin, Utc::now())
    }

    pub fn effective_policy_for_at(
        &self,
        platform_user: &str,
        is_admin: bool,
        now: DateTime<Utc>,
    ) -> EffectiveUserPolicy {
        let (_, db_max_concurrent) = self.lookup_user_flags(platform_user);
        self.policy_manager.config().resolve_user_at(
            platform_user,
            is_admin,
            now,
            db_max_concurrent,
            &self.policy,
        )
    }

    pub fn effective_policy_for_username_at(
        &self,
        platform_user: &str,
        now: DateTime<Utc>,
    ) -> EffectiveUserPolicy {
        let (is_admin, db_max_concurrent) = self.lookup_user_flags(platform_user);
        self.policy_manager.config().resolve_user_at(
            platform_user,
            is_admin,
            now,
            db_max_concurrent,
            &self.policy,
        )
    }

    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn set_policy(&mut self, policy: SchedulerPolicy) {
        self.policy = policy;
    }

    pub fn set_soft_overrun_when_uncontested(&mut self, enabled: bool) {
        self.policy.soft_overrun_when_uncontested = enabled;
    }

    pub fn set_high_self_service_policy(&mut self, weekly_quota: usize, max_hours: f64) {
        self.policy.high_self_service_weekly_quota = weekly_quota;
        self.policy.high_self_service_max_hours = max_hours;
    }

    fn init_schema(&self) -> Result<()> {
        self.conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS users (
                platform_user  TEXT PRIMARY KEY,
                token_hash     TEXT NOT NULL UNIQUE,
                is_admin       INTEGER NOT NULL DEFAULT 0,
                max_concurrent INTEGER NOT NULL DEFAULT 0,
                webhook_url    TEXT,
                created_at     TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS user_node_bindings (
                platform_user  TEXT NOT NULL,
                node           TEXT NOT NULL,
                linux_username TEXT NOT NULL,
                PRIMARY KEY (platform_user, node)
            );

            CREATE TABLE IF NOT EXISTS nodes (
                node         TEXT PRIMARY KEY,
                last_seen_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS resources (
                node           TEXT NOT NULL,
                kind           TEXT NOT NULL,
                resource_id    TEXT NOT NULL,
                labels_json    TEXT NOT NULL,
                topo_group     TEXT NOT NULL,
                telemetry_json TEXT,
                PRIMARY KEY (node, kind, resource_id)
            );

            CREATE TABLE IF NOT EXISTS leases (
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
                grace_ends_at     TEXT NOT NULL,
                share_mode           TEXT NOT NULL DEFAULT 'EXCLUSIVE',
                vram_gb              INTEGER,
                queue_params_json    TEXT,
                contested_renew_secs INTEGER NOT NULL DEFAULT 0,
                renew_reason         TEXT,
                initial_duration_secs INTEGER NOT NULL DEFAULT 0,
                priority_reason      TEXT,
                had_gpu_activity     INTEGER NOT NULL DEFAULT 0,
                idle_since           TEXT
            );

            CREATE TABLE IF NOT EXISTS feedback_messages (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                parent_id     INTEGER,
                platform_user TEXT NOT NULL,
                category      TEXT NOT NULL DEFAULT 'suggestion',
                content       TEXT NOT NULL,
                created_at    TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS reservations (
                reservation_id    TEXT PRIMARY KEY,
                platform_user     TEXT NOT NULL,
                node              TEXT NOT NULL,
                kind              TEXT NOT NULL,
                resource_ids_json TEXT NOT NULL,
                share_mode        TEXT NOT NULL DEFAULT 'EXCLUSIVE',
                vram_gb           INTEGER,
                start_at          TEXT NOT NULL,
                end_at            TEXT NOT NULL,
                task_name         TEXT NOT NULL,
                reason            TEXT,
                status            TEXT NOT NULL,
                lease_id          TEXT,
                created_at        TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS gpu_telemetry_samples (
                node           TEXT NOT NULL,
                kind           TEXT NOT NULL,
                resource_id    TEXT NOT NULL,
                bucket_ts      INTEGER NOT NULL,
                mem_used_mib   INTEGER NOT NULL,
                mem_total_mib  INTEGER NOT NULL,
                gpu_util_pct   INTEGER NOT NULL,
                process_count  INTEGER NOT NULL,
                is_leased      INTEGER NOT NULL,
                lease_ids_json TEXT NOT NULL,
                PRIMARY KEY (node, kind, resource_id, bucket_ts)
            );

            CREATE INDEX IF NOT EXISTS idx_gpu_samples_ts
                ON gpu_telemetry_samples (bucket_ts);

            CREATE TABLE IF NOT EXISTS lease_utilization_stats (
                lease_id                TEXT PRIMARY KEY,
                sample_count            INTEGER NOT NULL DEFAULT 0,
                vram_occupied_samples   INTEGER NOT NULL DEFAULT 0,
                active_compute_samples  INTEGER NOT NULL DEFAULT 0,
                vram_held_idle_samples  INTEGER NOT NULL DEFAULT 0,
                empty_idle_samples      INTEGER NOT NULL DEFAULT 0,
                sum_gpu_util_pct        INTEGER NOT NULL DEFAULT 0,
                max_gpu_util_pct        INTEGER NOT NULL DEFAULT 0,
                sum_vram_ratio          REAL NOT NULL DEFAULT 0.0,
                max_vram_used_mib       INTEGER NOT NULL DEFAULT 0,
                mem_total_mib           INTEGER NOT NULL DEFAULT 0,
                first_sample_at         TEXT,
                last_sample_at          TEXT
            );
            "#,
        )?;
        self.migrate_leases_schema()?;
        Ok(())
    }

    /// 对已有 SQLite 数据库执行幂等无损迁移（在 IMMEDIATE 写事务内执行，防止双进程并发启动竞态）
    fn migrate_leases_schema(&self) -> Result<()> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let cols: BTreeSet<String> = {
            let mut stmt = self.conn.prepare("PRAGMA table_info(leases)")?;
            let set = stmt
                .query_map([], |row| row.get::<_, String>(1))?
                .collect::<std::result::Result<BTreeSet<_>, _>>()?;
            set
        };
        if !cols.contains("share_mode") {
            self.conn.execute(
                "ALTER TABLE leases ADD COLUMN share_mode TEXT NOT NULL DEFAULT 'EXCLUSIVE'",
                [],
            )?;
        }
        if !cols.contains("vram_gb") {
            self.conn
                .execute("ALTER TABLE leases ADD COLUMN vram_gb INTEGER", [])?;
        }
        if !cols.contains("queue_params_json") {
            self.conn
                .execute("ALTER TABLE leases ADD COLUMN queue_params_json TEXT", [])?;
        }
        if !cols.contains("contested_renew_secs") {
            self.conn.execute(
                "ALTER TABLE leases ADD COLUMN contested_renew_secs INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !cols.contains("renew_reason") {
            self.conn
                .execute("ALTER TABLE leases ADD COLUMN renew_reason TEXT", [])?;
        }
        if !cols.contains("initial_duration_secs") {
            self.conn.execute(
                "ALTER TABLE leases ADD COLUMN initial_duration_secs INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !cols.contains("priority_reason") {
            self.conn.execute(
                "ALTER TABLE leases ADD COLUMN priority_reason TEXT",
                [],
            )?;
        }
        if !cols.contains("had_gpu_activity") {
            self.conn.execute(
                "ALTER TABLE leases ADD COLUMN had_gpu_activity INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !cols.contains("idle_since") {
            self.conn.execute(
                "ALTER TABLE leases ADD COLUMN idle_since TEXT",
                [],
            )?;
        }
        let mut res_stmt = self.conn.prepare("PRAGMA table_info(resources)")?;
        let res_cols: BTreeSet<String> = res_stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<std::result::Result<BTreeSet<_>, _>>()?;
        if !res_cols.contains("telemetry_json") {
            self.conn
                .execute("ALTER TABLE resources ADD COLUMN telemetry_json TEXT", [])?;
        }
        let mut fb_stmt = self.conn.prepare("PRAGMA table_info(feedback_messages)")?;
        let fb_cols: BTreeSet<String> = fb_stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<std::result::Result<BTreeSet<_>, _>>()?;
        if !fb_cols.contains("parent_id") {
            self.conn.execute(
                "ALTER TABLE feedback_messages ADD COLUMN parent_id INTEGER",
                [],
            )?;
        }
        let mut sample_stmt = self.conn.prepare("PRAGMA table_info(gpu_telemetry_samples)")?;
        let sample_cols: BTreeSet<String> = sample_stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<std::result::Result<BTreeSet<_>, _>>()?;
        if !sample_cols.contains("max_gpu_util_pct") {
            self.conn.execute(
                "ALTER TABLE gpu_telemetry_samples ADD COLUMN max_gpu_util_pct INTEGER",
                [],
            )?;
        }
        if !sample_cols.contains("max_mem_util_pct") {
            self.conn.execute(
                "ALTER TABLE gpu_telemetry_samples ADD COLUMN max_mem_util_pct INTEGER",
                [],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    // --- 用户与个人 Token 持久化管理 ---

    pub fn upsert_user(
        &self,
        platform_user: &str,
        raw_token: &str,
        is_admin: bool,
        max_concurrent: usize,
        webhook_url: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        anyhow::ensure!(!raw_token.trim().is_empty(), "token must not be empty");
        let token_hash = hash_token(raw_token);
        self.conn.execute(
            r#"
            INSERT INTO users (platform_user, token_hash, is_admin, max_concurrent, webhook_url, created_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6)
            ON CONFLICT(platform_user) DO UPDATE SET
                token_hash = excluded.token_hash,
                is_admin = excluded.is_admin,
                max_concurrent = excluded.max_concurrent,
                webhook_url = excluded.webhook_url
            "#,
            params![
                platform_user,
                token_hash,
                if is_admin { 1 } else { 0 },
                max_concurrent as i64,
                webhook_url,
                now.to_rfc3339(),
            ],
        )?;
        Ok(())
    }

    pub fn auth_by_token(&self, raw_token: &str) -> Result<Option<UserRecord>> {
        if raw_token.trim().is_empty() {
            return Ok(None);
        }
        let token_hash = hash_token(raw_token);
        self.conn
            .query_row(
                r#"
                SELECT platform_user, is_admin, max_concurrent, webhook_url, created_at
                FROM users WHERE token_hash = ?1
                "#,
                params![token_hash],
                |row| {
                    let created_str: String = row.get(4)?;
                    Ok(UserRecord {
                        platform_user: row.get(0)?,
                        is_admin: row.get::<_, i64>(1)? != 0,
                        max_concurrent: row.get::<_, i64>(2)?.max(0) as usize,
                        webhook_url: row.get(3)?,
                        created_at: DateTime::parse_from_rfc3339(&created_str)
                            .map(|d| d.with_timezone(&Utc))
                            .unwrap_or_else(|_| Utc::now()),
                    })
                },
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn bind_user_node(
        &self,
        platform_user: &str,
        node: &str,
        linux_username: &str,
    ) -> Result<()> {
        self.conn.execute(
            r#"
            INSERT INTO user_node_bindings (platform_user, node, linux_username)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(platform_user, node) DO UPDATE SET
                linux_username = excluded.linux_username
            "#,
            params![platform_user, node, linux_username],
        )?;
        Ok(())
    }

    pub fn resolve_linux_user(&self, platform_user: &str, node: &str) -> Result<String> {
        let mapped: Option<String> = self
            .conn
            .query_row(
                "SELECT linux_username FROM user_node_bindings WHERE platform_user = ?1 AND node = ?2",
                params![platform_user, node],
                |row| row.get(0),
            )
            .optional()?;
        Ok(mapped.unwrap_or_else(|| platform_user.to_string()))
    }

    /// 查询显式 Linux 账号绑定（可选按平台用户过滤）
    pub fn list_user_node_bindings(
        &self,
        platform_user: Option<&str>,
    ) -> Result<Vec<UserNodeBinding>> {
        let mut out = Vec::new();
        if let Some(user) = platform_user {
            let mut stmt = self.conn.prepare(
                "SELECT platform_user, node, linux_username FROM user_node_bindings WHERE platform_user = ?1 ORDER BY node",
            )?;
            let rows = stmt.query_map(params![user], |row| {
                Ok(UserNodeBinding {
                    platform_user: row.get(0)?,
                    node: row.get(1)?,
                    linux_username: row.get(2)?,
                })
            })?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT platform_user, node, linux_username FROM user_node_bindings ORDER BY platform_user, node",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(UserNodeBinding {
                    platform_user: row.get(0)?,
                    node: row.get(1)?,
                    linux_username: row.get(2)?,
                })
            })?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    /// 汇总某用户在所有已知节点上生效的 Linux 账号（含显式绑定与默认同名回退）
    pub fn list_effective_node_bindings(
        &self,
        platform_user: &str,
    ) -> Result<Vec<NodeBindingStatus>> {
        let explicit: BTreeMap<String, String> = self
            .list_user_node_bindings(Some(platform_user))?
            .into_iter()
            .map(|b| (b.node, b.linux_username))
            .collect();

        let mut nodes: BTreeSet<String> = explicit.keys().cloned().collect();
        let mut stmt = self
            .conn
            .prepare("SELECT node FROM nodes UNION SELECT DISTINCT node FROM resources")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        for r in rows {
            nodes.insert(r?);
        }

        Ok(nodes
            .into_iter()
            .map(|node| match explicit.get(&node) {
                Some(linux_username) => NodeBindingStatus {
                    node,
                    linux_username: linux_username.clone(),
                    is_explicit: true,
                },
                None => NodeBindingStatus {
                    node,
                    linux_username: platform_user.to_string(),
                    is_explicit: false,
                },
            })
            .collect())
    }

    // --- 节点心跳与通用资源注册 ---

    pub fn record_node_heartbeat(&self, node: &str, now: DateTime<Utc>) -> Result<()> {
        self.conn.execute(
            r#"
            INSERT INTO nodes (node, last_seen_at) VALUES (?1, ?2)
            ON CONFLICT(node) DO UPDATE SET last_seen_at = excluded.last_seen_at
            "#,
            params![node, now.to_rfc3339()],
        )?;
        Ok(())
    }

    pub fn list_node_heartbeats(&self) -> Result<BTreeMap<String, DateTime<Utc>>> {
        let mut stmt = self.conn.prepare("SELECT node, last_seen_at FROM nodes")?;
        let rows = stmt.query_map([], |row| {
            let node: String = row.get(0)?;
            let ts: String = row.get(1)?;
            let dt = DateTime::parse_from_rfc3339(&ts)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());
            Ok((node, dt))
        })?;
        let mut map = BTreeMap::new();
        for r in rows {
            let (n, dt) = r?;
            map.insert(n, dt);
        }
        Ok(map)
    }

    pub fn upsert_resource(&self, res: &Resource) -> Result<()> {
        self.record_node_heartbeat(&res.node, Utc::now())?;
        self.conn.execute(
            r#"
            INSERT INTO resources (node, kind, resource_id, labels_json, topo_group)
            VALUES (?1, ?2, ?3, ?4, ?5)
            ON CONFLICT(node, kind, resource_id) DO UPDATE SET
                labels_json = excluded.labels_json,
                topo_group = excluded.topo_group
            "#,
            params![
                res.node,
                res.kind,
                res.resource_id,
                serde_json::to_string(&res.labels)?,
                res.topo_group
            ],
        )?;
        Ok(())
    }

    pub fn list_resources(&self, kind_filter: Option<&str>) -> Result<Vec<Resource>> {
        let mut results = Vec::new();
        if let Some(kind) = kind_filter {
            let mut stmt = self.conn.prepare(
                "SELECT node, kind, resource_id, labels_json, topo_group FROM resources WHERE kind = ?1 ORDER BY node, resource_id",
            )?;
            let rows = stmt.query_map(params![kind], row_to_resource)?;
            for r in rows {
                results.push(r?);
            }
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT node, kind, resource_id, labels_json, topo_group FROM resources ORDER BY node, kind, resource_id",
            )?;
            let rows = stmt.query_map([], row_to_resource)?;
            for r in rows {
                results.push(r?);
            }
        }
        Ok(results)
    }

    pub fn update_resource_telemetry(
        &self,
        node: &str,
        kind: &str,
        resource_id: &str,
        telemetry: Option<&ResourceTelemetry>,
    ) -> Result<()> {
        let json_val = match telemetry {
            Some(t) => Some(serde_json::to_string(t)?),
            None => None,
        };
        self.conn.execute(
            "UPDATE resources SET telemetry_json = ?4 WHERE node = ?1 AND kind = ?2 AND resource_id = ?3",
            params![node, kind, resource_id, json_val],
        )?;
        Ok(())
    }

    pub fn list_resource_telemetry(
        &self,
    ) -> Result<BTreeMap<(String, String, String), ResourceTelemetry>> {
        let mut stmt = self.conn.prepare(
            "SELECT node, kind, resource_id, telemetry_json FROM resources WHERE telemetry_json IS NOT NULL",
        )?;
        let rows = stmt.query_map([], |row| {
            let node: String = row.get(0)?;
            let kind: String = row.get(1)?;
            let rid: String = row.get(2)?;
            let raw: String = row.get(3)?;
            Ok((node, kind, rid, raw))
        })?;
        let mut map = BTreeMap::new();
        for r in rows {
            let (node, kind, rid, raw) = r?;
            if let Ok(tel) = serde_json::from_str::<ResourceTelemetry>(&raw) {
                map.insert((node, kind, rid), tel);
            }
        }
        Ok(map)
    }

    /// 构建面向 MCP / Web 的按节点聚合视图（包含节点在线状态 + 每张卡的实时可用性 + 实机观测）
    pub fn build_node_overviews(
        &self,
        kind_filter: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Vec<NodeOverview>> {
        let resources = self.list_resources(kind_filter)?;
        let active_leases = self.list_active_leases()?;
        let heartbeats = self.list_node_heartbeats()?;
        let telemetry_map = self.list_resource_telemetry()?;
        let active_reservations = self.list_active_reservations(kind_filter, now)?;

        let mut reservation_map: BTreeMap<(String, String, String), Vec<Reservation>> =
            BTreeMap::new();
        for res in &active_reservations {
            if res.status == ReservationStatus::Scheduled || res.status == ReservationStatus::Queued
            {
                for rid in &res.resource_ids {
                    reservation_map
                        .entry((res.node.clone(), res.kind.clone(), rid.clone()))
                        .or_default()
                        .push(res.clone());
                }
            }
        }

        let mut holder_map: BTreeMap<(String, String, String), Vec<&Lease>> = BTreeMap::new();
        for lease in &active_leases {
            for rid in &lease.resource_ids {
                holder_map
                    .entry((lease.node.clone(), lease.kind.clone(), rid.clone()))
                    .or_default()
                    .push(lease);
            }
        }

        let mut by_node: BTreeMap<String, Vec<Resource>> = BTreeMap::new();
        for n in heartbeats.keys() {
            by_node.entry(n.clone()).or_default();
        }
        for res in resources {
            by_node.entry(res.node.clone()).or_default().push(res);
        }

        let mut out = Vec::new();
        for (node, res_list) in by_node {
            let last_seen_at = heartbeats.get(&node).copied();
            let online = last_seen_at
                .map(|ts| now - ts <= Duration::seconds(NODE_OFFLINE_SECS))
                .unwrap_or(false);

            let views = res_list
                .into_iter()
                .map(|r| {
                    let holders = holder_map
                        .get(&(node.clone(), r.kind.clone(), r.resource_id.clone()))
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    let primary = holders.first().copied();
                    let total_vram = resource_total_vram_gb(&r);

                    let all_spot_open = !holders.is_empty()
                        && holders
                            .iter()
                            .all(|l| l.priority == Priority::Spot && l.status.allows_new_open());
                    let all_shared = !holders.is_empty()
                        && holders.iter().all(|l| l.share_mode == ShareMode::Shared);
                    let allocated_vram_u64: u64 = holders
                        .iter()
                        .map(|l| u64::from(l.vram_gb.unwrap_or(0)))
                        .sum();
                    let allocated_vram = u32::try_from(allocated_vram_u64).unwrap_or(u32::MAX);

                    let telemetry = online
                        .then(|| {
                            telemetry_map
                                .get(&(node.clone(), r.kind.clone(), r.resource_id.clone()))
                                .cloned()
                        })
                        .flatten();
                    let has_unregistered_procs = holders.is_empty()
                        && telemetry
                            .as_ref()
                            .is_some_and(|t| !t.processes.is_empty());

                    let availability = if !online {
                        ResourceAvailability::Offline
                    } else if holders.is_empty() {
                        if has_unregistered_procs {
                            ResourceAvailability::UnregisteredBusy
                        } else {
                            ResourceAvailability::Free
                        }
                    } else if all_spot_open {
                        ResourceAvailability::PreemptibleSpot
                    } else if all_shared {
                        let has_slot = holders.len() < DEFAULT_MAX_SHARED_PER_RESOURCE;
                        let has_vram = total_vram
                            .map(|tot| allocated_vram_u64 < u64::from(tot))
                            .unwrap_or(true);
                        if has_slot && has_vram {
                            ResourceAvailability::SharedAvailable
                        } else {
                            ResourceAvailability::Busy
                        }
                    } else {
                        ResourceAvailability::Busy
                    };

                    let share_mode = if !online || holders.is_empty() {
                        None
                    } else if all_shared {
                        Some(ShareMode::Shared)
                    } else {
                        Some(ShareMode::Exclusive)
                    };

                    let active_holders = if !online || holders.is_empty() {
                        Vec::new()
                    } else {
                        holders
                            .iter()
                            .map(|l| SharedHolderView {
                                lease_id: l.lease_id.clone(),
                                held_by: l.platform_user.clone(),
                                task_name: l.task_name.clone(),
                                priority: l.priority,
                                share_mode: l.share_mode,
                                vram_gb: l.vram_gb,
                                expires_at: l.expires_at,
                            })
                            .collect()
                    };

                    let is_shared_occupied = online && all_shared;
                    let upcoming_reservations = reservation_map
                        .get(&(node.clone(), r.kind.clone(), r.resource_id.clone()))
                        .cloned()
                        .unwrap_or_default();
                    ResourceStatusView {
                        kind: r.kind,
                        resource_id: r.resource_id,
                        labels: r.labels,
                        topo_group: r.topo_group,
                        availability,
                        held_by: primary.map(|l| l.platform_user.clone()),
                        task_name: primary.map(|l| l.task_name.clone()),
                        lease_id: primary.map(|l| l.lease_id.clone()),
                        expires_at: primary.map(|l| l.expires_at),
                        share_mode,
                        allocated_vram_gb: is_shared_occupied.then_some(allocated_vram),
                        total_vram_gb: is_shared_occupied.then_some(total_vram).flatten(),
                        shared_slots_used: is_shared_occupied.then_some(holders.len()),
                        shared_slots_max: is_shared_occupied
                            .then_some(DEFAULT_MAX_SHARED_PER_RESOURCE),
                        active_holders,
                        telemetry,
                        upcoming_reservations,
                    }
                })
                .collect();

            out.push(NodeOverview {
                node,
                online,
                last_seen_at,
                resources: views,
            });
        }
        Ok(out)
    }

    // --- 租约调度核心 ---

    pub fn list_active_leases(&self) -> Result<Vec<Lease>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, platform_user, node, kind, resource_ids_json, priority, status,
                   task_name, created_at, expires_at, grace_ends_at, share_mode, vram_gb
            FROM leases
            WHERE status NOT IN ('RELEASED', 'QUEUED')
            ORDER BY created_at ASC, rowid ASC
            "#,
        )?;
        let rows = stmt.query_map([], row_to_lease)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// 查询当前排队中的轻量队列条目（按优先级降序、创建时间升序）
    pub fn list_queued_leases(&self) -> Result<Vec<Lease>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, platform_user, node, kind, resource_ids_json, priority, status,
                   task_name, created_at, expires_at, grace_ends_at, share_mode, vram_gb
            FROM leases
            WHERE status = 'QUEUED'
            ORDER BY priority DESC, created_at ASC, rowid ASC
            "#,
        )?;
        let rows = stmt.query_map([], row_to_lease)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    // --- L2 半硬预约 CRUD 与查询 ---

    pub fn get_reservation(&self, reservation_id: &str) -> Result<Option<Reservation>> {
        self.conn
            .query_row(
                r#"
                SELECT reservation_id, platform_user, node, kind, resource_ids_json,
                       share_mode, vram_gb, start_at, end_at, task_name, reason,
                       status, lease_id, created_at
                FROM reservations
                WHERE reservation_id = ?1
                "#,
                params![reservation_id],
                row_to_reservation,
            )
            .optional()
            .map_err(Into::into)
    }

    /// 返回当前未结束的 Scheduled / Queued / 关联租约未释放的 Activated 预约列表（按 start_at 升序）
    pub fn list_active_reservations(
        &self,
        kind_filter: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Vec<Reservation>> {
        let mut results = Vec::new();
        if let Some(kind) = kind_filter.filter(|s| !s.trim().is_empty()) {
            let mut stmt = self.conn.prepare(
                r#"
                SELECT r.reservation_id, r.platform_user, r.node, r.kind, r.resource_ids_json,
                       r.share_mode, r.vram_gb, r.start_at, r.end_at, r.task_name, r.reason,
                       r.status, r.lease_id, r.created_at
                FROM reservations r
                LEFT JOIN leases l ON r.lease_id = l.lease_id
                WHERE (
                    r.status IN ('SCHEDULED', 'QUEUED')
                    OR (r.status = 'ACTIVATED' AND COALESCE(l.status, '') != 'RELEASED')
                )
                  AND r.kind = ?1
                ORDER BY r.start_at ASC, r.created_at ASC, r.rowid ASC
                "#,
            )?;
            let rows = stmt.query_map(params![kind.trim()], row_to_reservation)?;
            for r in rows {
                let res = r?;
                if res.end_at > now {
                    results.push(res);
                }
            }
        } else {
            let mut stmt = self.conn.prepare(
                r#"
                SELECT r.reservation_id, r.platform_user, r.node, r.kind, r.resource_ids_json,
                       r.share_mode, r.vram_gb, r.start_at, r.end_at, r.task_name, r.reason,
                       r.status, r.lease_id, r.created_at
                FROM reservations r
                LEFT JOIN leases l ON r.lease_id = l.lease_id
                WHERE (
                    r.status IN ('SCHEDULED', 'QUEUED')
                    OR (r.status = 'ACTIVATED' AND COALESCE(l.status, '') != 'RELEASED')
                )
                ORDER BY r.start_at ASC, r.created_at ASC, r.rowid ASC
                "#,
            )?;
            let rows = stmt.query_map([], row_to_reservation)?;
            for r in rows {
                let res = r?;
                if res.end_at > now {
                    results.push(res);
                }
            }
        }
        Ok(results)
    }

    fn list_scheduled_reservations_for_kind(&self, kind: &str) -> Result<Vec<Reservation>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT reservation_id, platform_user, node, kind, resource_ids_json,
                   share_mode, vram_gb, start_at, end_at, task_name, reason,
                   status, lease_id, created_at
            FROM reservations
            WHERE status = 'SCHEDULED' AND kind = ?1
            ORDER BY start_at ASC, created_at ASC, rowid ASC
            "#,
        )?;
        let rows = stmt.query_map(params![kind], row_to_reservation)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// 创建 L2 半硬预约：校验时间窗、资源存在性与同节点同资源重叠冲突
    pub fn create_reservation(
        &self,
        req: &CreateReservationParams,
        now: DateTime<Utc>,
    ) -> Result<Reservation> {
        let user_policy = self.effective_policy_for_username_at(&req.platform_user, now);
        anyhow::ensure!(
            user_policy.allow_reserve,
            "reservations are not allowed by your user policy"
        );

        let node = req.node.trim();
        let kind = req.kind.trim();
        anyhow::ensure!(!node.is_empty(), "node must not be empty");
        anyhow::ensure!(!kind.is_empty(), "kind must not be empty");
        anyhow::ensure!(!req.resource_ids.is_empty(), "resource_ids must not be empty");

        let unique_ids: BTreeSet<&String> = req.resource_ids.iter().collect();
        anyhow::ensure!(
            unique_ids.len() == req.resource_ids.len(),
            "duplicate resource_ids in reservation"
        );
        if req.share_mode == ShareMode::Exclusive && req.vram_gb.is_some() {
            return Err(anyhow!(
                "vram_gb is only applicable when share_mode is SHARED"
            ));
        }
        if req.task_name.chars().count() > MAX_TASK_NAME_CHARS {
            return Err(anyhow!(
                "task_name exceeds maximum length of {} characters",
                MAX_TASK_NAME_CHARS
            ));
        }
        let cleaned_reason = req
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let Some(ref r) = cleaned_reason {
            if r.chars().count() > MAX_RESERVATION_REASON_CHARS {
                return Err(anyhow!(
                    "reason exceeds maximum length of {} characters",
                    MAX_RESERVATION_REASON_CHARS
                ));
            }
        }

        anyhow::ensure!(
            req.start_at < req.end_at,
            "reservation start_at must be earlier than end_at"
        );
        let min_start_at = now + Duration::seconds(MIN_RESERVATION_GAP_SECS);
        anyhow::ensure!(
            req.start_at >= min_start_at,
            "reservation start_at must be at least {} minutes in the future",
            MIN_RESERVATION_GAP_SECS / 60
        );
        anyhow::ensure!(
            req.end_at > now,
            "reservation end_at must be in the future"
        );
        let duration_secs = (req.end_at - req.start_at).num_seconds();
        anyhow::ensure!(
            duration_secs >= MIN_RESERVATION_DURATION_SECS,
            "reservation duration must be at least {} seconds",
            MIN_RESERVATION_DURATION_SECS
        );
        anyhow::ensure!(
            duration_secs <= MAX_LEASE_DURATION_SECS,
            "reservation duration exceeds maximum allowed ({} hours)",
            MAX_LEASE_DURATION_SECS / 3600
        );
        if let Some(max_reserve_secs) = user_policy.max_reserve_secs() {
            anyhow::ensure!(
                duration_secs <= max_reserve_secs,
                "reservation duration ({:.2} hours) exceeds your policy maximum ({:.2} hours)",
                duration_secs as f64 / 3600.0,
                user_policy.max_reserve_hours
            );
        }
        let max_start_at = now + Duration::seconds(MAX_RESERVATION_LEAD_SECS);
        anyhow::ensure!(
            req.start_at <= max_start_at,
            "reservation start_at cannot be more than {} days in the future",
            MAX_RESERVATION_LEAD_SECS / (24 * 3600)
        );

        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;

        // 校验目标资源存在且显存预算合法
        let all_resources = self.list_resources(Some(kind))?;
        let node_res_map: BTreeMap<&str, &Resource> = all_resources
            .iter()
            .filter(|r| r.node == node)
            .map(|r| (r.resource_id.as_str(), r))
            .collect();
        for rid in &req.resource_ids {
            let Some(res) = node_res_map.get(rid.as_str()).copied() else {
                return Err(anyhow!(
                    "resource '{}#{}' not found on node '{}'",
                    kind,
                    rid,
                    node
                ));
            };
            if req.share_mode == ShareMode::Shared
                && req.vram_gb.is_some()
                && !resource_can_fit_vram(res, req.share_mode, req.vram_gb)
            {
                return Err(anyhow!(
                    "requested shared vram_gb ({} GB) exceeds capacity of '{}#{}' on '{}'",
                    req.vram_gb.unwrap_or(0),
                    kind,
                    rid,
                    node
                ));
            }
        }

        // 检查同节点同资源的 SCHEDULED / QUEUED / 未释放 ACTIVATED 预约是否时间窗重叠
        let existing: Vec<Reservation> = {
            let mut stmt = self.conn.prepare(
                r#"
                SELECT r.reservation_id, r.platform_user, r.node, r.kind, r.resource_ids_json,
                       r.share_mode, r.vram_gb, r.start_at, r.end_at, r.task_name, r.reason,
                       r.status, r.lease_id, r.created_at
                FROM reservations r
                LEFT JOIN leases l ON r.lease_id = l.lease_id
                WHERE r.kind = ?1
                  AND (
                      r.status IN ('SCHEDULED', 'QUEUED')
                      OR (r.status = 'ACTIVATED' AND COALESCE(l.status, '') != 'RELEASED')
                  )
                ORDER BY r.start_at ASC, r.created_at ASC, r.rowid ASC
                "#,
            )?;
            let rows = stmt.query_map(params![kind], row_to_reservation)?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for ex in &existing {
            if ex.node != node || ex.end_at <= now {
                continue;
            }
            if ex.start_at < req.end_at && req.start_at < ex.end_at {
                if let Some(conflict_rid) = req
                    .resource_ids
                    .iter()
                    .find(|rid| ex.resource_ids.contains(*rid))
                {
                    return Err(anyhow!(
                        "reservation overlaps with existing reservation {} by {} on {} '{}#{}' ({} ~ {})",
                        ex.reservation_id,
                        ex.platform_user,
                        node,
                        kind,
                        conflict_rid,
                        ex.start_at.to_rfc3339(),
                        ex.end_at.to_rfc3339()
                    ));
                }
            }
        }

        let nanos = now.timestamp_nanos_opt().unwrap_or(0);
        let base_id = format!("res_{nanos}");
        let mut reservation_id = base_id.clone();
        let mut suffix = 1;
        while self.get_reservation(&reservation_id)?.is_some() {
            reservation_id = format!("{base_id}_{suffix}");
            suffix += 1;
        }

        let reservation = Reservation {
            reservation_id: reservation_id.clone(),
            platform_user: req.platform_user.clone(),
            node: node.to_string(),
            kind: kind.to_string(),
            resource_ids: req.resource_ids.clone(),
            share_mode: req.share_mode,
            vram_gb: req.vram_gb,
            start_at: req.start_at,
            end_at: req.end_at,
            task_name: req.task_name.clone(),
            reason: cleaned_reason,
            status: ReservationStatus::Scheduled,
            lease_id: None,
            created_at: now,
        };

        tx.execute(
            r#"
            INSERT INTO reservations (
                reservation_id, platform_user, node, kind, resource_ids_json,
                share_mode, vram_gb, start_at, end_at, task_name, reason,
                status, lease_id, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
            "#,
            params![
                reservation.reservation_id,
                reservation.platform_user,
                reservation.node,
                reservation.kind,
                serde_json::to_string(&reservation.resource_ids)?,
                reservation.share_mode.as_str(),
                reservation.vram_gb.map(i64::from),
                reservation.start_at.to_rfc3339(),
                reservation.end_at.to_rfc3339(),
                reservation.task_name,
                reservation.reason,
                reservation.status.as_str(),
                reservation.lease_id,
                reservation.created_at.to_rfc3339(),
            ],
        )?;
        tx.commit()?;
        Ok(reservation)
    }

    /// 取消 SCHEDULED 状态的预约（仅预约本人或管理员可取消）
    pub fn cancel_reservation(
        &self,
        reservation_id: &str,
        requester: &str,
        is_admin: bool,
    ) -> Result<bool> {
        let Some(res) = self.get_reservation(reservation_id)? else {
            return Ok(false);
        };
        if res.platform_user != requester && !is_admin {
            return Err(anyhow!("forbidden: not reservation owner"));
        }
        if res.status != ReservationStatus::Scheduled {
            return Err(anyhow!(
                "reservation {} cannot be cancelled in status {:?}",
                reservation_id,
                res.status
            ));
        }
        let changed = self.conn.execute(
            "UPDATE reservations SET status = 'CANCELLED' WHERE reservation_id = ?1 AND status = 'SCHEDULED'",
            params![reservation_id],
        )?;
        Ok(changed > 0)
    }

    fn candidate_resource_keys_for_request(
        req: &RequestParams,
        all_resources: &[Resource],
        heartbeats: &BTreeMap<String, DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> BTreeSet<(String, String)> {
        let is_node_online = |node: &str| -> bool {
            heartbeats
                .get(node)
                .map(|ts| now - *ts <= Duration::seconds(NODE_OFFLINE_SECS))
                .unwrap_or(true)
        };

        let mut by_node: BTreeMap<String, Vec<&Resource>> = BTreeMap::new();
        for res in all_resources {
            if res.kind != req.kind || !is_node_online(&res.node) {
                continue;
            }
            if let Some(node_filter) = &req.preferred_node {
                if &res.node != node_filter {
                    continue;
                }
            }
            if !labels_match(&res.labels, &req.label_selector) {
                continue;
            }
            by_node.entry(res.node.clone()).or_default().push(res);
        }

        let mut keys = BTreeSet::new();
        if let Some(explicit_ids) = req.resource_ids.as_ref().filter(|v| !v.is_empty()) {
            if let Some(target_node) = &req.preferred_node {
                if let Some(resources) = by_node.get(target_node) {
                    let all_match = explicit_ids.iter().all(|rid| {
                        resources.iter().find(|r| &r.resource_id == rid).is_some_and(|res| {
                            req.share_mode != ShareMode::Shared
                                || req.vram_gb.is_none()
                                || resource_can_fit_vram(res, req.share_mode, req.vram_gb)
                        })
                    });
                    if all_match {
                        for rid in explicit_ids {
                            keys.insert((target_node.clone(), rid.clone()));
                        }
                    }
                }
            }
            return keys;
        }

        for (node, resources) in by_node {
            let matching: Vec<&Resource> = resources
                .into_iter()
                .filter(|res| {
                    req.share_mode != ShareMode::Shared
                        || req.vram_gb.is_none()
                        || resource_can_fit_vram(res, req.share_mode, req.vram_gb)
                })
                .collect();
            if matching.len() >= req.count {
                for res in matching {
                    keys.insert((node.clone(), res.resource_id.clone()));
                }
            }
        }
        keys
    }

    /// 计算排队请求的 1-based FIFO 队列位置（仅计入同 kind 且候选资源集合有交集的未过期排队项）
    /// 与候选资源上当前活跃租约的最早到期时间
    pub fn compute_queued_metadata(
        &self,
        lease_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(Option<usize>, Option<DateTime<Utc>>)> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, kind, node, resource_ids_json, expires_at, queue_params_json
            FROM leases
            WHERE status = 'QUEUED'
            ORDER BY priority DESC, created_at ASC, rowid ASC
            "#,
        )?;
        let rows: Vec<(String, String, String, String, String, Option<String>)> = stmt
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        let Some(target) = rows.iter().find(|r| r.0 == lease_id) else {
            return Ok((None, None));
        };
        let target_kind = target.1.clone();
        let all_resources = self.list_resources(Some(&target_kind))?;
        let heartbeats = self.list_node_heartbeats()?;
        let active_leases = self.list_active_leases()?;

        let keys_for_row =
            |row: &(String, String, String, String, String, Option<String>)| -> BTreeSet<(String, String)> {
                if let Some(params) = row
                    .5
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<RequestParams>(s).ok())
                {
                    return Self::candidate_resource_keys_for_request(
                        &params,
                        &all_resources,
                        &heartbeats,
                        now,
                    );
                }
                let rids: Vec<String> = serde_json::from_str(&row.3).unwrap_or_default();
                let is_node_online = |node: &str| -> bool {
                    heartbeats
                        .get(node)
                        .map(|ts| now - *ts <= Duration::seconds(NODE_OFFLINE_SECS))
                        .unwrap_or(true)
                };
                all_resources
                    .iter()
                    .filter(|res| {
                        res.kind == row.1
                            && is_node_online(&res.node)
                            && (row.2.is_empty() || res.node == row.2)
                            && (rids.is_empty() || rids.contains(&res.resource_id))
                    })
                    .map(|res| (res.node.clone(), res.resource_id.clone()))
                    .collect()
            };

        let target_keys = keys_for_row(target);

        let mut position = 0usize;
        for row in &rows {
            if row.1 != target_kind {
                continue;
            }
            let q_exp = DateTime::parse_from_rfc3339(&row.4)
                .map(|dt| dt.with_timezone(&Utc))
                .unwrap_or(now);
            if row.0 != lease_id && q_exp <= now {
                continue;
            }
            let overlaps = if target_keys.is_empty() {
                true
            } else {
                let row_keys = keys_for_row(row);
                row_keys.is_empty() || !target_keys.is_disjoint(&row_keys)
            };
            if overlaps {
                position += 1;
            }
            if row.0 == lease_id {
                break;
            }
        }

        let estimated_available_at = active_leases
            .iter()
            .filter(|l| {
                l.kind == target_kind
                    && l.expires_at > now
                    && l.resource_ids
                        .iter()
                        .any(|rid| target_keys.contains(&(l.node.clone(), rid.clone())))
            })
            .map(|l| l.expires_at)
            .min();

        Ok((
            if position > 0 { Some(position) } else { None },
            estimated_available_at,
        ))
    }

    /// 检查是否有其他用户的未过期排队请求正在等待该租约所持有的资源
    pub fn has_waiting_queue_for_lease(&self, lease: &Lease, now: DateTime<Utc>) -> Result<bool> {
        Ok(!self.matching_waiting_queue_ids(lease, now)?.is_empty())
    }

    /// 返回正在等待该租约所持资源的竞争排队请求 ID 列表（排除同一用户与已过期队列）
    pub fn matching_waiting_queue_ids(
        &self,
        lease: &Lease,
        now: DateTime<Utc>,
    ) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, platform_user, kind, node, resource_ids_json, expires_at, queue_params_json, share_mode, vram_gb
            FROM leases
            WHERE status = 'QUEUED'
            ORDER BY priority DESC, created_at ASC, rowid ASC
            "#,
        )?;
        let queued_rows: Vec<(
            String,
            String,
            String,
            String,
            String,
            String,
            Option<String>,
            String,
            Option<i64>,
        )> = stmt
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        if queued_rows.is_empty() {
            return Ok(vec![]);
        }

        let node_resources: BTreeMap<String, Resource> = self
            .list_resources(Some(&lease.kind))?
            .into_iter()
            .filter(|r| r.node == lease.node)
            .map(|r| (r.resource_id.clone(), r))
            .collect();

        let mut matched = Vec::new();
        for (
            q_id,
            q_user,
            q_kind,
            q_node,
            q_rids_json,
            q_exp_str,
            q_params_json,
            q_share_mode_str,
            q_vram_i64,
        ) in queued_rows
        {
            if q_user == lease.platform_user || q_kind != lease.kind {
                continue;
            }
            let q_exp = DateTime::parse_from_rfc3339(&q_exp_str)
                .map(|dt| dt.with_timezone(&Utc))
                .unwrap_or(now);
            if q_exp <= now {
                continue;
            }
            let parsed_params: Option<RequestParams> = q_params_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok());
            if let Some(params) = parsed_params {
                if let Some(pref) = &params.preferred_node {
                    if pref != &lease.node {
                        continue;
                    }
                }
                if let Some(wanted_ids) = params.resource_ids.as_ref().filter(|v| !v.is_empty()) {
                    if !wanted_ids.iter().any(|id| lease.resource_ids.contains(id)) {
                        continue;
                    }
                } else if params.count > 1 {
                    let matching_node_capacity = node_resources
                        .values()
                        .filter(|res| {
                            labels_match(&res.labels, &params.label_selector)
                                && (params.share_mode != ShareMode::Shared
                                    || params.vram_gb.is_none()
                                    || resource_can_fit_vram(
                                        res,
                                        params.share_mode,
                                        params.vram_gb,
                                    ))
                        })
                        .count();
                    if matching_node_capacity < params.count {
                        continue;
                    }
                }
                if !params.label_selector.is_empty() {
                    let any_match = lease.resource_ids.iter().any(|rid| {
                        node_resources
                            .get(rid)
                            .is_some_and(|res| labels_match(&res.labels, &params.label_selector))
                    });
                    if !any_match {
                        continue;
                    }
                }
                if params.share_mode == ShareMode::Shared && params.vram_gb.is_some() {
                    let any_vram_fit = lease.resource_ids.iter().any(|rid| {
                        if let Some(wanted_ids) =
                            params.resource_ids.as_ref().filter(|v| !v.is_empty())
                        {
                            if !wanted_ids.contains(rid) {
                                return false;
                            }
                        }
                        node_resources.get(rid).is_some_and(|res| {
                            labels_match(&res.labels, &params.label_selector)
                                && resource_can_fit_vram(res, params.share_mode, params.vram_gb)
                        })
                    });
                    if !any_vram_fit {
                        continue;
                    }
                }
                matched.push(q_id);
            } else {
                if !q_node.is_empty() && q_node != lease.node {
                    continue;
                }
                let q_rids: Vec<String> = serde_json::from_str(&q_rids_json).unwrap_or_default();
                if !q_rids.is_empty() && !q_rids.iter().any(|id| lease.resource_ids.contains(id)) {
                    continue;
                }
                let q_share_mode =
                    ShareMode::parse(&q_share_mode_str).unwrap_or(ShareMode::Exclusive);
                let q_vram_gb = q_vram_i64.and_then(|v| u32::try_from(v).ok());
                if q_share_mode == ShareMode::Shared && q_vram_gb.is_some() {
                    let any_vram_fit = lease.resource_ids.iter().any(|rid| {
                        if !q_rids.is_empty() && !q_rids.contains(rid) {
                            return false;
                        }
                        node_resources
                            .get(rid)
                            .is_some_and(|res| resource_can_fit_vram(res, q_share_mode, q_vram_gb))
                    });
                    if !any_vram_fit {
                        continue;
                    }
                }
                matched.push(q_id);
            }
        }
        Ok(matched)
    }

    /// 识别长期疑似空转的活跃租约（已持续 >= 30 分钟，且实机上报 0 计算进程 & 显存 < 512 MiB）
    pub fn find_idle_lease_ids(
        nodes: &[NodeOverview],
        active_leases: &[Lease],
        now: DateTime<Utc>,
    ) -> Vec<String> {
        let mut res_map: BTreeMap<(&str, &str, &str), &ResourceStatusView> = BTreeMap::new();
        for n in nodes {
            if !n.online {
                continue;
            }
            for r in &n.resources {
                res_map.insert((n.node.as_str(), r.kind.as_str(), r.resource_id.as_str()), r);
            }
        }

        let mut idle = Vec::new();
        for lease in active_leases {
            if lease.resource_ids.is_empty()
                || (now - lease.created_at).num_seconds() < IDLE_LEASE_THRESHOLD_SECS
            {
                continue;
            }
            let all_idle = lease.resource_ids.iter().all(|rid| {
                res_map
                    .get(&(lease.node.as_str(), lease.kind.as_str(), rid.as_str()))
                    .and_then(|rv| rv.telemetry.as_ref())
                    .is_some_and(|tel| {
                        tel.processes.is_empty() && tel.mem_used_mib < IDLE_VRAM_THRESHOLD_MIB
                    })
            });
            if all_idle {
                idle.push(lease.lease_id.clone());
            }
        }
        idle
    }

    /// 识别已连续空转满 10 分钟的活跃租约（基于持续追踪的 `idle_since`，避免切脚本瞬间误报）
    pub fn find_continuously_idle_lease_ids(
        &self,
        active_leases: &[Lease],
        now: DateTime<Utc>,
    ) -> Result<Vec<String>> {
        let mut idle = Vec::new();
        for lease in active_leases {
            if self.is_lease_continuously_idle_for(lease, now, IDLE_WARNING_THRESHOLD_SECS)? {
                idle.push(lease.lease_id.clone());
            }
        }
        Ok(idle)
    }

    /// 查询租约历史（包含已释放与当前活跃记录，按创建时间倒序）
    pub fn list_lease_history(
        &self,
        user_filter: Option<&str>,
        node_filter: Option<&str>,
        kind_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Lease>> {
        let mut sql = String::from(
            r#"
            SELECT lease_id, platform_user, node, kind, resource_ids_json, priority, status,
                   task_name, created_at, expires_at, grace_ends_at, share_mode, vram_gb
            FROM leases
            WHERE 1=1
            "#,
        );
        let mut bind_vals: Vec<String> = Vec::new();
        if let Some(u) = user_filter.filter(|s| !s.trim().is_empty()) {
            bind_vals.push(u.trim().to_string());
            sql.push_str(&format!(" AND platform_user = ?{}", bind_vals.len()));
        }
        if let Some(n) = node_filter.filter(|s| !s.trim().is_empty()) {
            bind_vals.push(n.trim().to_string());
            sql.push_str(&format!(" AND node = ?{}", bind_vals.len()));
        }
        if let Some(k) = kind_filter.filter(|s| !s.trim().is_empty()) {
            bind_vals.push(k.trim().to_string());
            sql.push_str(&format!(" AND kind = ?{}", bind_vals.len()));
        }
        let lim = limit.clamp(1, 500);
        sql.push_str(&format!(" ORDER BY created_at DESC, rowid DESC LIMIT {lim}"));

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(bind_vals.iter()), row_to_lease)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn get_lease(&self, lease_id: &str) -> Result<Option<Lease>> {
        self.conn
            .query_row(
                r#"
                SELECT lease_id, platform_user, node, kind, resource_ids_json, priority, status,
                       task_name, created_at, expires_at, grace_ends_at, share_mode, vram_gb
                FROM leases WHERE lease_id = ?1
                "#,
                params![lease_id],
                row_to_lease,
            )
            .optional()
            .map_err(Into::into)
    }

    /// 权威判定某条租约当前是否允许继续通过常规/MCP 路径续租
    pub fn can_renew_lease(&self, lease: &Lease, now: DateTime<Utc>) -> Result<bool> {
        if !matches!(
            lease.status,
            LeaseStatus::Active | LeaseStatus::ExpiringSoon | LeaseStatus::GracePeriod
        ) {
            return Ok(false);
        }
        let user_policy = self.effective_policy_for_username_at(&lease.platform_user, now);
        if !self.has_waiting_queue_for_lease(lease, now)? {
            if let Some(max_lease_secs) = user_policy.max_lease_secs() {
                return Ok(lease.expires_at < now + Duration::seconds(max_lease_secs));
            }
            return Ok(true);
        }
        if user_policy.contested_renew_block_idle_secs > 0
            && self.is_lease_continuously_idle_for(
                lease,
                now,
                user_policy.contested_renew_block_idle_secs,
            )?
        {
            return Ok(false);
        }
        let (contested_secs, initial_duration_secs): (i64, i64) = self
            .conn
            .query_row(
                "SELECT contested_renew_secs, initial_duration_secs FROM leases WHERE lease_id = ?1",
                params![lease.lease_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .unwrap_or((0, 0));
        let baseline_secs = if initial_duration_secs > 0 {
            initial_duration_secs
        } else {
            (lease.expires_at - lease.created_at).num_seconds().max(0)
        };
        Ok(contested_secs < user_policy.contested_renew_budget_secs(baseline_secs))
    }

    /// 申请通用资源租约：支持幂等 key、Label 过滤、拓扑亲和分配及高优抢占 Spot
    pub fn request_lease(
        &mut self,
        req: &RequestParams,
        now: DateTime<Utc>,
    ) -> Result<RequestOutcome> {
        self.request_lease_with_reason(req, None, now)
    }

    /// 申请通用资源租约（支持可选 priority_reason，落库展示在总览与 Web 面板中）
    pub fn has_idempotent_lease(&self, platform_user: &str, idempotency_key: &str) -> Result<bool> {
        let scoped_key = format!("{platform_user}::{idempotency_key}");
        let exists: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM leases WHERE idempotency_key = ?1 OR (idempotency_key = ?2 AND platform_user = ?3) LIMIT 1",
                params![scoped_key, idempotency_key, platform_user],
                |row| row.get(0),
            )
            .optional()?;
        Ok(exists.is_some())
    }

    pub fn request_lease_with_reason(
        &mut self,
        req: &RequestParams,
        priority_reason: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RequestOutcome> {
        if req.count == 0 {
            return Err(anyhow!("requested resource count must be >= 1"));
        }
        if req.duration_secs > MAX_LEASE_DURATION_SECS {
            return Err(anyhow!(
                "requested lease duration exceeds maximum allowed ({} hours)",
                MAX_LEASE_DURATION_SECS / 3600
            ));
        }
        if req.task_name.chars().count() > MAX_TASK_NAME_CHARS {
            return Err(anyhow!(
                "task_name exceeds maximum length of {} characters",
                MAX_TASK_NAME_CHARS
            ));
        }
        if req.share_mode == ShareMode::Exclusive && req.vram_gb.is_some() {
            return Err(anyhow!(
                "vram_gb is only applicable when share_mode is SHARED"
            ));
        }
        let cleaned_priority_reason = priority_reason
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let Some(ref r) = cleaned_priority_reason {
            if r.chars().count() > MAX_RENEW_REASON_CHARS {
                return Err(anyhow!(
                    "reason exceeds maximum length of {} characters",
                    MAX_RENEW_REASON_CHARS
                ));
            }
        }

        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let scoped_idem_key = req
            .idempotency_key
            .as_ref()
            .map(|k| format!("{}::{}", req.platform_user, k));

        if let (Some(raw_key), Some(scoped_key)) = (&req.idempotency_key, &scoped_idem_key) {
            let existing: Option<Lease> = self
                .conn
                .query_row(
                    r#"
                    SELECT lease_id, platform_user, node, kind, resource_ids_json, priority, status,
                           task_name, created_at, expires_at, grace_ends_at, share_mode, vram_gb
                    FROM leases
                    WHERE idempotency_key = ?1 OR (idempotency_key = ?2 AND platform_user = ?3)
                    "#,
                    params![scoped_key, raw_key, req.platform_user],
                    row_to_lease,
                )
                .optional()?;
            if let Some(lease) = existing {
                let is_queued = lease.status == LeaseStatus::Queued;
                let is_released = lease.status == LeaseStatus::Released;
                let (queue_position, estimated_available_at) = if is_queued {
                    self.compute_queued_metadata(&lease.lease_id, now)?
                } else {
                    (None, None)
                };
                return Ok(RequestOutcome {
                    granted: !is_queued && !is_released,
                    queued: is_queued,
                    lease: Some(lease),
                    preempted_lease_ids: vec![],
                    message: if is_queued {
                        "Idempotent hit: returned existing queued request".into()
                    } else if is_released {
                        "Idempotent hit: lease was already released".into()
                    } else {
                        "Idempotent hit: returned existing lease".into()
                    },
                    next_actions: vec![],
                    queue_position,
                    estimated_available_at,
                    high_contention_warning: None,
                    soft_overrun_grace_triggered: false,
                });
            }
        }

        let (is_admin, db_max_concurrent) = self.lookup_user_flags(&req.platform_user);
        let user_policy = self.policy_manager.config().resolve_user_at(
            &req.platform_user,
            is_admin,
            now,
            db_max_concurrent,
            &self.policy,
        );
        if !user_policy.allowed_priorities.contains(&req.priority) {
            return Err(anyhow!(
                "priority {:?} is not allowed by your user policy",
                req.priority
            ));
        }
        if let Some(max_lease_secs) = user_policy.max_lease_secs() {
            if req.duration_secs > max_lease_secs {
                return Err(anyhow!(
                    "requested lease duration ({:.2} hours) exceeds your policy maximum ({:.2} hours)",
                    req.duration_secs as f64 / 3600.0,
                    user_policy.max_lease_hours
                ));
            }
        }
        if !is_admin && req.priority == Priority::High {
            if user_policy.high_weekly_quota == 0 {
                return Err(anyhow!("high priority requires admin role"));
            }
            let hours = (req.duration_secs as f64) / 3600.0;
            if hours > user_policy.high_max_hours {
                return Err(anyhow!(
                    "self-service HIGH priority duration ({:.2}h) exceeds maximum allowed ({:.1}h)",
                    hours,
                    user_policy.high_max_hours
                ));
            }
        }

        if !is_admin && req.priority == Priority::High {
            let used = self.count_recent_self_service_high_leases(&req.platform_user, now)?;
            if used >= user_policy.high_weekly_quota {
                return Err(anyhow!(
                    "weekly self-service HIGH priority quota reached ({}/{})",
                    used,
                    user_policy.high_weekly_quota
                ));
            }
        }

        let all_resources = self.list_resources(Some(&req.kind))?;
        let active_leases = self.list_active_leases()?;
        let queued_leases = self.list_queued_leases()?;
        let heartbeats = self.list_node_heartbeats()?;
        if user_policy.max_concurrent > 0 {
            let concurrent = active_leases
                .iter()
                .chain(queued_leases.iter())
                .filter(|lease| lease.platform_user == req.platform_user)
                .count();
            if concurrent >= user_policy.max_concurrent {
                return Ok(RequestOutcome {
                    granted: false,
                    queued: false,
                    lease: None,
                    preempted_lease_ids: vec![],
                    message: "Concurrent lease quota reached".into(),
                    next_actions: vec!["Release an existing lease or cancel a queued request".into()],
                    queue_position: None,
                    estimated_available_at: None,
                    high_contention_warning: None,
                    soft_overrun_grace_triggered: false,
                });
            }
        }

        let is_node_online = |node: &str| -> bool {
            heartbeats
                .get(node)
                .map(|ts| now - *ts <= Duration::seconds(NODE_OFFLINE_SECS))
                .unwrap_or(true)
        };

        // 若用户显式指定了离线节点，明确拒绝
        if let Some(target_node) = &req.preferred_node {
            if heartbeats.contains_key(target_node) && !is_node_online(target_node) {
                return Ok(RequestOutcome {
                    granted: false,
                    queued: false,
                    lease: None,
                    preempted_lease_ids: vec![],
                    message: format!("Node '{}' is currently OFFLINE (heartbeat timed out)", target_node),
                    next_actions: vec![
                        "Call resource_overview() to pick an online node".into(),
                    ],
                    queue_position: None,
                    estimated_available_at: None,
                    high_contention_warning: None,
                    soft_overrun_grace_triggered: false,
                });
            }
        }

        let mut occupied: BTreeMap<(String, String), Vec<Lease>> = BTreeMap::new();
        for lease in &active_leases {
            if lease.kind != req.kind {
                continue;
            }
            for rid in &lease.resource_ids {
                occupied
                    .entry((lease.node.clone(), rid.clone()))
                    .or_default()
                    .push(lease.clone());
            }
        }

        let mut by_node: BTreeMap<String, Vec<Resource>> = BTreeMap::new();
        for res in &all_resources {
            if !is_node_online(&res.node) {
                continue;
            }
            if let Some(node_filter) = &req.preferred_node {
                if &res.node != node_filter {
                    continue;
                }
            }
            if !labels_match(&res.labels, &req.label_selector) {
                continue;
            }
            by_node.entry(res.node.clone()).or_default().push(res.clone());
        }

        let can_preempt = |holder: &Lease| {
            holder.priority == Priority::Spot
                && req.priority > Priority::Spot
                && holder.status.allows_new_open()
        };
        let telemetry_map = self.list_resource_telemetry()?;
        let scheduled_reservations = self.list_scheduled_reservations_for_kind(&req.kind)?;
        let requested_duration_secs = req.duration_secs.max(60);
        let requested_duration = Duration::try_seconds(requested_duration_secs)
            .ok_or_else(|| anyhow!("requested lease duration is out of range"))?;
        let requested_end = now
            .checked_add_signed(requested_duration)
            .ok_or_else(|| anyhow!("requested lease expiry overflows timestamp range"))?;

        let has_unregistered_procs = |node: &str, rid: &str, holders: &[Lease]| -> bool {
            holders.is_empty()
                && telemetry_map
                    .get(&(node.to_string(), req.kind.clone(), rid.to_string()))
                    .is_some_and(|t| !t.processes.is_empty())
        };
        let mut unregistered_warnings: Vec<String> = Vec::new();
        let mut imminent_reservation_blocker: Option<Reservation> = None;
        let mut chosen: Option<(String, Vec<String>, Vec<String>)> = None;
        let mut soft_overrun_grace_triggered = 0usize;

        // 分支 A：用户精确指定了具体资源 ID（如指定 gpu-node-3 的 gpu#0），绝不跨机漂移
        if let Some(explicit_ids) = req.resource_ids.as_ref().filter(|v| !v.is_empty()) {
            let Some(target_node) = &req.preferred_node else {
                return Err(anyhow!(
                    "preferred_node is required when explicit resource_ids are specified"
                ));
            };
            let node_resources = by_node.get(target_node).cloned().unwrap_or_default();
            let resource_by_id: BTreeMap<&str, &Resource> = node_resources
                .iter()
                .map(|r| (r.resource_id.as_str(), r))
                .collect();

            let unique_ids: BTreeSet<_> = explicit_ids.iter().collect();
            anyhow::ensure!(unique_ids.len() == explicit_ids.len(), "duplicate resource_ids");
            anyhow::ensure!(
                explicit_ids.len() == req.count,
                "explicit resource_ids length ({}) does not match requested count ({})",
                explicit_ids.len(),
                req.count
            );

            let mut missing = Vec::new();
            let mut blocked = Vec::new();
            let mut to_preempt = BTreeSet::new();

            for rid in explicit_ids {
                let Some(res) = resource_by_id.get(rid.as_str()).copied() else {
                    missing.push(rid.clone());
                    continue;
                };
                let holders = occupied
                    .get(&(target_node.clone(), rid.clone()))
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                if has_unregistered_procs(target_node, rid, holders) {
                    if req.priority == Priority::Spot {
                        blocked.push(format!(
                            "{}#{} has unregistered running process(es); Spot leases cannot use unregistered busy GPUs",
                            req.kind, rid
                        ));
                        continue;
                    } else {
                        unregistered_warnings.push(format!("{}#{}", req.kind, rid));
                    }
                }
                if req.priority != Priority::Spot {
                    if let Some(next_res) = earliest_other_reservation(
                        &scheduled_reservations,
                        target_node,
                        rid,
                        &req.platform_user,
                        now,
                        requested_end,
                    ) {
                        if (next_res.start_at - now).num_seconds() < MIN_RESERVATION_GAP_SECS {
                            blocked.push(format!(
                                "{}#{} has an upcoming reservation ({}) by {} starting at {} (less than 10 min away)",
                                req.kind,
                                rid,
                                next_res.reservation_id,
                                next_res.platform_user,
                                next_res.start_at.to_rfc3339()
                            ));
                            continue;
                        }
                    }
                }
                match evaluate_resource_fit(res, holders, req, true, &can_preempt) {
                    Ok(preempt_ids) => {
                        for pid in preempt_ids {
                            to_preempt.insert(pid);
                        }
                    }
                    Err(reason) => blocked.push(reason),
                }
            }

            if !missing.is_empty() {
                return Ok(RequestOutcome {
                    granted: false,
                    queued: false,
                    lease: None,
                    preempted_lease_ids: vec![],
                    message: format!(
                        "Node '{}' does not have '{}' resource(s): {:?}",
                        target_node, req.kind, missing
                    ),
                    next_actions: vec!["Call resource_overview() to check exact resource IDs".into()],
                    queue_position: None,
                    estimated_available_at: None,
                    high_contention_warning: None,
                    soft_overrun_grace_triggered: false,
                });
            }
            if !blocked.is_empty() {
                if req.priority != Priority::Spot {
                    soft_overrun_grace_triggered += self.trigger_grace_for_soft_overrun_holders(
                        &tx,
                        req,
                        &all_resources,
                        &heartbeats,
                        now,
                    )?;
                }
                if !req.wait_if_busy {
                    tx.commit()?;
                    return Ok(RequestOutcome {
                        granted: false,
                        queued: false,
                        lease: None,
                        preempted_lease_ids: vec![],
                        message: format!(
                            "Requested resource(s) on '{}' are busy: {}",
                            target_node,
                            blocked.join("; ")
                        ),
                        next_actions: vec![
                            "Wait for current lease/reservation to clear, set wait_if_busy=true to queue, or pick another free node/GPU".into(),
                        ],
                        queue_position: None,
                        estimated_available_at: None,
                        high_contention_warning: None,
                        soft_overrun_grace_triggered: soft_overrun_grace_triggered > 0,
                    });
                }
            } else {
                chosen = Some((
                    target_node.clone(),
                    explicit_ids.clone(),
                    to_preempt.into_iter().collect(),
                ));
            }
        } else {
            // 分支 B：按数量自动分配（如传了 preferred_node 则仅在该机内选卡）；
            // 跨节点遍历优选：先最小化被抢占 Spot 租约数，再避开未来有预约冲突的卡，
            // 再最小化跨拓扑组数，Shared 模式下再优先拼装已有共享卡，最后按节点名字典序稳定决胜
            for allow_preempt in [false, true] {
                let mut best: Option<(
                    (usize, usize, usize, usize),
                    String,
                    Vec<String>,
                    Vec<String>,
                )> = None;
                for (node, resources) in &by_node {
                    let mut candidates: Vec<&Resource> = Vec::new();
                    let mut already_shared_ids: BTreeSet<&str> = BTreeSet::new();
                    let mut res_conflict_ids: BTreeSet<&str> = BTreeSet::new();
                    let mut preempt_by_rid: BTreeMap<&str, Vec<String>> = BTreeMap::new();

                    for res in resources {
                        let holders = occupied
                            .get(&(node.clone(), res.resource_id.clone()))
                            .map(Vec::as_slice)
                            .unwrap_or(&[]);
                        // 浮动自动分配（含 Spot 与 Normal）自动避开有未登记实机进程的卡，避免误撞
                        if has_unregistered_procs(node, &res.resource_id, holders) {
                            continue;
                        }
                        if req.priority != Priority::Spot {
                            if let Some(next_res) = earliest_other_reservation(
                                &scheduled_reservations,
                                node,
                                &res.resource_id,
                                &req.platform_user,
                                now,
                                requested_end,
                            ) {
                                if (next_res.start_at - now).num_seconds() < MIN_RESERVATION_GAP_SECS
                                {
                                    if imminent_reservation_blocker.is_none() {
                                        imminent_reservation_blocker = Some(next_res.clone());
                                    }
                                    continue;
                                }
                                res_conflict_ids.insert(res.resource_id.as_str());
                            }
                        }
                        if let Ok(preempt_ids) =
                            evaluate_resource_fit(res, holders, req, allow_preempt, &can_preempt)
                        {
                            let kept_shared = req.share_mode == ShareMode::Shared
                                && holders
                                    .iter()
                                    .any(|h| !(allow_preempt && can_preempt(h)));
                            if kept_shared {
                                already_shared_ids.insert(res.resource_id.as_str());
                            }
                            preempt_by_rid.insert(res.resource_id.as_str(), preempt_ids);
                            candidates.push(res);
                        }
                    }
                    if candidates.len() < req.count {
                        continue;
                    }

                    let clean_cands: Vec<&Resource> = candidates
                        .iter()
                        .copied()
                        .filter(|r| !res_conflict_ids.contains(r.resource_id.as_str()))
                        .collect();
                    let pick_pool = |pool: &[&Resource], need: usize| -> Vec<String> {
                        if req.share_mode == ShareMode::Shared && !already_shared_ids.is_empty() {
                            let shared_cands: Vec<&Resource> = pool
                                .iter()
                                .copied()
                                .filter(|r| already_shared_ids.contains(r.resource_id.as_str()))
                                .collect();
                            if shared_cands.len() >= need {
                                return pick_topology_aware(&shared_cands, need);
                            }
                            let fresh_cands: Vec<&Resource> = pool
                                .iter()
                                .copied()
                                .filter(|r| !already_shared_ids.contains(r.resource_id.as_str()))
                                .collect();
                            let mut combined: Vec<String> = shared_cands
                                .iter()
                                .map(|r| r.resource_id.clone())
                                .collect();
                            combined.extend(pick_topology_aware(&fresh_cands, need - combined.len()));
                            combined.sort();
                            combined
                        } else {
                            pick_topology_aware(pool, need)
                        }
                    };

                    let picked = if clean_cands.len() >= req.count {
                        pick_pool(&clean_cands, req.count)
                    } else {
                        let conflict_cands: Vec<&Resource> = candidates
                            .iter()
                            .copied()
                            .filter(|r| res_conflict_ids.contains(r.resource_id.as_str()))
                            .collect();
                        let mut combined: Vec<String> = clean_cands
                            .iter()
                            .map(|r| r.resource_id.clone())
                            .collect();
                        combined.extend(pick_pool(&conflict_cands, req.count - combined.len()));
                        combined.sort();
                        combined
                    };

                    let mut to_preempt = BTreeSet::new();
                    let mut topo_groups_used = BTreeSet::new();
                    let mut fresh_converted = 0usize;
                    let mut res_conflicts = 0usize;
                    for rid in &picked {
                        if let Some(pids) = preempt_by_rid.get(rid.as_str()) {
                            for pid in pids {
                                to_preempt.insert(pid.clone());
                            }
                        }
                        if res_conflict_ids.contains(rid.as_str()) {
                            res_conflicts += 1;
                        }
                        if !already_shared_ids.contains(rid.as_str()) {
                            fresh_converted += 1;
                        }
                        if let Some(res) = resources.iter().find(|r| &r.resource_id == rid) {
                            topo_groups_used.insert(res.topo_group.as_str());
                        }
                    }
                    let score = (
                        to_preempt.len(),
                        res_conflicts,
                        topo_groups_used.len(),
                        fresh_converted,
                    );
                    if best
                        .as_ref()
                        .map(|(best_score, _, _, _)| score < *best_score)
                        .unwrap_or(true)
                    {
                        best = Some((
                            score,
                            node.clone(),
                            picked,
                            to_preempt.into_iter().collect(),
                        ));
                    }
                }
                if let Some((_, node, picked, preempted)) = best {
                    chosen = Some((node, picked, preempted));
                    break;
                }
            }
        }

        let Some((node, resource_ids, preempted_ids)) = chosen else {
            // 若有人来申卡/排队且可满足该请求的候选卡上存在“软超期”持卡人，立刻为其启动宽限期
            if req.priority != Priority::Spot {
                soft_overrun_grace_triggered += self.trigger_grace_for_soft_overrun_holders(
                    &tx,
                    req,
                    &all_resources,
                    &heartbeats,
                    now,
                )?;
            }
            if req.wait_if_busy {
                if req.priority == Priority::Spot {
                    return Ok(RequestOutcome {
                        granted: false,
                        queued: false,
                        lease: None,
                        preempted_lease_ids: vec![],
                        message: "Spot priority requests cannot enter the wait queue".into(),
                        next_actions: vec!["Use priority='normal' with wait_if_busy=true to queue".into()],
                        queue_position: None,
                        estimated_available_at: None,
                        high_contention_warning: None,
                        soft_overrun_grace_triggered: false,
                    });
                }
                let has_matching_capacity = by_node
                    .values()
                    .any(|resources| resources.len() >= req.count);
                if !has_matching_capacity {
                    return Ok(RequestOutcome {
                        granted: false,
                        queued: false,
                        lease: None,
                        preempted_lease_ids: vec![],
                        message: format!(
                            "Cannot queue: no online node has {} matching '{}' resources in total",
                            req.count, req.kind
                        ),
                        next_actions: vec![
                            "Call resource_overview() to verify available nodes and resource counts"
                                .into(),
                        ],
                        queue_position: None,
                        estimated_available_at: None,
                        high_contention_warning: None,
                        soft_overrun_grace_triggered: false,
                    });
                }
                if req.share_mode == ShareMode::Shared && req.vram_gb.is_some() {
                    let has_vram_capacity = if let Some(explicit_ids) =
                        req.resource_ids.as_ref().filter(|v| !v.is_empty())
                    {
                        req.preferred_node
                            .as_ref()
                            .and_then(|target| by_node.get(target))
                            .is_some_and(|resources| {
                                explicit_ids.iter().all(|rid| {
                                    resources
                                        .iter()
                                        .find(|res| &res.resource_id == rid)
                                        .is_some_and(|res| {
                                            resource_can_fit_vram(res, req.share_mode, req.vram_gb)
                                        })
                                })
                            })
                    } else {
                        by_node.values().any(|resources| {
                            resources
                                .iter()
                                .filter(|res| {
                                    resource_can_fit_vram(res, req.share_mode, req.vram_gb)
                                })
                                .count()
                                >= req.count
                        })
                    };
                    if !has_vram_capacity {
                        return Err(anyhow!(
                            "cannot queue: requested shared vram_gb ({} GB) exceeds capacity of matching '{}' resources",
                            req.vram_gb.unwrap_or(0),
                            req.kind
                        ));
                    }
                }

                let nanos = now.timestamp_nanos_opt().unwrap_or(0);
                let base_id = format!("ls_{nanos}");
                let mut lease_id = base_id.clone();
                let mut suffix = 1;
                while self.get_lease(&lease_id)?.is_some() {
                    lease_id = format!("{base_id}_{suffix}");
                    suffix += 1;
                }
                let policy_max_queue_ttl = user_policy.max_queue_ttl_secs().min(MAX_QUEUE_TTL_SECS);
                let default_queue_ttl = DEFAULT_QUEUE_TTL_SECS.min(policy_max_queue_ttl);
                let ttl_secs = req
                    .queue_ttl_secs
                    .unwrap_or(default_queue_ttl)
                    .clamp(60, policy_max_queue_ttl);
                let queue_expires_at = now
                    .checked_add_signed(Duration::seconds(ttl_secs))
                    .ok_or_else(|| anyhow!("queue ttl overflows timestamp range"))?;

                let queued_lease = Lease {
                    lease_id: lease_id.clone(),
                    platform_user: req.platform_user.clone(),
                    node: req.preferred_node.clone().unwrap_or_default(),
                    kind: req.kind.clone(),
                    resource_ids: req.resource_ids.clone().unwrap_or_default(),
                    priority: req.priority,
                    share_mode: req.share_mode,
                    vram_gb: req.vram_gb,
                    status: LeaseStatus::Queued,
                    task_name: req.task_name.clone(),
                    created_at: now,
                    expires_at: queue_expires_at,
                    grace_ends_at: queue_expires_at,
                };
                let queue_params_json = serde_json::to_string(req)?;
                tx.execute(
                    r#"
                    INSERT INTO leases (
                        lease_id, idempotency_key, platform_user, node, kind, resource_ids_json,
                        priority, status, task_name, created_at, expires_at, grace_ends_at,
                        share_mode, vram_gb, queue_params_json, priority_reason
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                    "#,
                    params![
                        queued_lease.lease_id,
                        scoped_idem_key,
                        queued_lease.platform_user,
                        queued_lease.node,
                        queued_lease.kind,
                        serde_json::to_string(&queued_lease.resource_ids)?,
                        queued_lease.priority.as_i64(),
                        queued_lease.status.as_str(),
                        queued_lease.task_name,
                        queued_lease.created_at.to_rfc3339(),
                        queued_lease.expires_at.to_rfc3339(),
                        queued_lease.grace_ends_at.to_rfc3339(),
                        queued_lease.share_mode.as_str(),
                        queued_lease.vram_gb.map(i64::from),
                        queue_params_json,
                        cleaned_priority_reason,
                    ],
                )?;
                tx.commit()?;
                let (queue_position, estimated_available_at) =
                    self.compute_queued_metadata(&queued_lease.lease_id, now)?;
                let high_contention_warning = if queued_lease.priority == Priority::High {
                    self.build_high_contention_warning(&queued_lease, Some(req), now)?
                } else {
                    None
                };
                let mut next_actions = vec![
                    "Wait for promotion to ACTIVE using `curl -sSN \"${watch_url}&mode=stream\"` (blocks until promoted; do not poll in a sleep loop)".into(),
                    format!(
                        "Call resource_release(lease_id='{}') to cancel queued request",
                        queued_lease.lease_id
                    ),
                ];
                if let Some(ref warn) = high_contention_warning {
                    next_actions.push(warn.clone());
                }
                return Ok(RequestOutcome {
                    granted: false,
                    queued: true,
                    lease: Some(queued_lease.clone()),
                    preempted_lease_ids: vec![],
                    message: format!(
                        "Resources busy; queued in FIFO wait queue (expires at {})",
                        queue_expires_at.to_rfc3339()
                    ),
                    next_actions,
                    queue_position,
                    estimated_available_at,
                    high_contention_warning,
                    soft_overrun_grace_triggered: soft_overrun_grace_triggered > 0,
                });
            }
            tx.commit()?;
            return Ok(RequestOutcome {
                granted: false,
                queued: false,
                lease: None,
                preempted_lease_ids: vec![],
                message: if let Some(res) = imminent_reservation_blocker {
                    format!(
                        "No node currently has {} matching '{}' resources available without colliding with an imminent reservation ({} by {} starting at {})",
                        req.count,
                        req.kind,
                        res.reservation_id,
                        res.platform_user,
                        res.start_at.to_rfc3339()
                    )
                } else {
                    format!(
                        "No node currently has {} matching '{}' resources available",
                        req.count, req.kind
                    )
                },
                next_actions: vec![
                    "Call resource_overview() to inspect active leases and upcoming reservations".into(),
                    "Set wait_if_busy=true to join the wait queue, or retry after active leases/reservations clear"
                        .into(),
                ],
                queue_position: None,
                estimated_available_at: None,
                high_contention_warning: None,
                soft_overrun_grace_triggered: soft_overrun_grace_triggered > 0,
            });
        };

        for pid in &preempted_ids {
            let spot_grace_secs = active_leases
                .iter()
                .find(|l| l.lease_id == *pid)
                .map(|l| {
                    self.effective_policy_for_username_at(&l.platform_user, now)
                        .spot_grace_period_secs
                })
                .unwrap_or(DEFAULT_SPOT_PREEMPT_GRACE_SECS);
            let preempt_grace_end = now + Duration::seconds(spot_grace_secs);
            tx.execute(
                "UPDATE leases SET status = 'PREEMPTED', grace_ends_at = ?2 WHERE lease_id = ?1",
                params![pid, preempt_grace_end.to_rfc3339()],
            )?;
        }

        let nanos = now.timestamp_nanos_opt().unwrap_or(0);
        let base_id = format!("ls_{nanos}");
        let mut lease_id = base_id.clone();
        let mut suffix = 1;
        while self.get_lease(&lease_id)?.is_some() {
            lease_id = format!("{base_id}_{suffix}");
            suffix += 1;
        }
        // L2 柔性避让：非 Spot 租约若跨越所选卡上的未来预约起点且空档 >= 10 分钟，则自动截断到期时间至预约起点
        let truncating_reservation = if req.priority != Priority::Spot {
            resource_ids
                .iter()
                .filter_map(|rid| {
                    earliest_other_reservation(
                        &scheduled_reservations,
                        &node,
                        rid,
                        &req.platform_user,
                        now,
                        requested_end,
                    )
                })
                .min_by_key(|r| r.start_at)
                .cloned()
        } else {
            None
        };
        let (initial_duration_secs, expires_at) = if let Some(ref next_res) = truncating_reservation
        {
            let gap_secs = (next_res.start_at - now).num_seconds().max(60);
            let clamped = gap_secs.min(requested_duration_secs);
            let exp = now
                .checked_add_signed(Duration::seconds(clamped))
                .ok_or_else(|| anyhow!("truncated lease expiry overflows timestamp range"))?;
            (clamped, exp)
        } else {
            (requested_duration_secs, requested_end)
        };
        let grace_secs = user_policy.grace_secs_for(req.priority);
        let grace_ends_at = expires_at
            .checked_add_signed(Duration::seconds(grace_secs))
            .ok_or_else(|| anyhow!("requested lease grace deadline overflows timestamp range"))?;

        let lease = Lease {
            lease_id: lease_id.clone(),
            platform_user: req.platform_user.clone(),
            node,
            kind: req.kind.clone(),
            resource_ids,
            priority: req.priority,
            share_mode: req.share_mode,
            vram_gb: req.vram_gb,
            status: LeaseStatus::Active,
            task_name: req.task_name.clone(),
            created_at: now,
            expires_at,
            grace_ends_at,
        };

        tx.execute(
            r#"
            INSERT INTO leases (
                lease_id, idempotency_key, platform_user, node, kind, resource_ids_json,
                priority, status, task_name, created_at, expires_at, grace_ends_at,
                share_mode, vram_gb, initial_duration_secs, priority_reason
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
            "#,
            params![
                lease.lease_id,
                scoped_idem_key,
                lease.platform_user,
                lease.node,
                lease.kind,
                serde_json::to_string(&lease.resource_ids)?,
                lease.priority.as_i64(),
                lease.status.as_str(),
                lease.task_name,
                lease.created_at.to_rfc3339(),
                lease.expires_at.to_rfc3339(),
                lease.grace_ends_at.to_rfc3339(),
                lease.share_mode.as_str(),
                lease.vram_gb.map(i64::from),
                initial_duration_secs,
                cleaned_priority_reason,
            ],
        )?;
        tx.commit()?;

        let mut next_actions = vec![format!(
            "Optional (on the GPU node): run `gpu-lease-wait --lease-file /run/gpu-leases/$USER.json --lease-id {}` to watch local expiry/preemption events; remote MCP users can simply call `resource_renew` or `resource_release` before expiry",
            lease.lease_id
        )];
        if let Some(ref next_res) = truncating_reservation {
            next_actions.push(format!(
                "Truncated lease expiry to {} due to scheduled reservation ({}) by {} on this resource",
                next_res.start_at.to_rfc3339(),
                next_res.reservation_id,
                next_res.platform_user
            ));
        }
        if !preempted_ids.is_empty() {
            next_actions.push(format!(
                "Preempted {} Spot lease(s); wait ~5s for graceful drain before launching",
                preempted_ids.len()
            ));
        }
        if !unregistered_warnings.is_empty() {
            next_actions.push(format!(
                "Warning: {} already has unregistered GPU process(es); coordinate with the active user if not yours",
                unregistered_warnings.join(", ")
            ));
        }

        let high_contention_warning = if lease.priority == Priority::High {
            self.build_high_contention_warning(&lease, Some(req), now)?
        } else {
            None
        };
        if let Some(ref warn) = high_contention_warning {
            next_actions.push(warn.clone());
        }

        let message = if let Some(ref next_res) = truncating_reservation {
            format!(
                "Lease granted (truncated to {} due to scheduled reservation by {})",
                next_res.start_at.to_rfc3339(),
                next_res.platform_user
            )
        } else {
            "Lease granted".into()
        };

        Ok(RequestOutcome {
            granted: true,
            queued: false,
            lease: Some(lease),
            preempted_lease_ids: preempted_ids,
            message,
            next_actions,
            queue_position: None,
            estimated_available_at: None,
            high_contention_warning,
            soft_overrun_grace_triggered: false,
        })
    }

    pub fn renew_lease(
        &self,
        lease_id: &str,
        add_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<Lease> {
        Ok(self.renew_lease_detailed(lease_id, add_secs, None, now)?.lease)
    }

    /// 续租（半自觉模式）：
    /// - 无人排队时自由续租（受单次与总剩余上限约束）；
    /// - 有其他用户排队时，允许最多累计 `max(2h, 原租期 × 25%)` 收尾加时，
    ///   并自动把竞争排队者的 `queue_ttl` 顺延同等时长；超额后拒绝并提示保存 checkpoint 释放。
    pub fn renew_lease_detailed(
        &self,
        lease_id: &str,
        add_secs: i64,
        reason: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RenewOutcome> {
        self.renew_lease_with_options(lease_id, add_secs, reason, false, now)
    }

    /// 续租底层入口：`allow_contested_override=true` 仅限 Web 面板人类操作且必须填写 `reason`，
    /// 允许突破 `max(2h, 原租期 × 25%)` 自动加时封顶并同步顺延排队者 TTL；MCP 调用固定传 `false`。
    pub fn renew_lease_with_options(
        &self,
        lease_id: &str,
        add_secs: i64,
        reason: Option<&str>,
        allow_contested_override: bool,
        now: DateTime<Utc>,
    ) -> Result<RenewOutcome> {
        let lease = self
            .get_lease(lease_id)?
            .ok_or_else(|| anyhow!("lease not found: {lease_id}"))?;
        if matches!(
            lease.status,
            LeaseStatus::Queued | LeaseStatus::Preempted | LeaseStatus::Released
        ) {
            return Err(anyhow!(
                "lease {} cannot be renewed in status {:?}",
                lease_id,
                lease.status
            ));
        }
        if add_secs > MAX_LEASE_DURATION_SECS {
            return Err(anyhow!(
                "renewal duration exceeds maximum allowed ({} hours)",
                MAX_LEASE_DURATION_SECS / 3600
            ));
        }
        let cleaned_reason = reason
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string());
        if let Some(ref r) = cleaned_reason {
            if r.chars().count() > MAX_RENEW_REASON_CHARS {
                return Err(anyhow!(
                    "renew reason exceeds maximum length of {} characters",
                    MAX_RENEW_REASON_CHARS
                ));
            }
        }

        let actual_add_secs = add_secs.max(60);
        let competing_waiters = self.matching_waiting_queue_ids(&lease, now)?;
        let is_contested = !competing_waiters.is_empty();

        let (prev_contested_secs, prev_reason, initial_duration_secs): (i64, Option<String>, i64) =
            self.conn.query_row(
                "SELECT contested_renew_secs, renew_reason, initial_duration_secs FROM leases WHERE lease_id = ?1",
                params![lease_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
        let baseline_secs = if initial_duration_secs > 0 {
            initial_duration_secs
        } else {
            (lease.expires_at - lease.created_at).num_seconds().max(0)
        };
        let user_policy = self.effective_policy_for_username_at(&lease.platform_user, now);
        let effective_budget_secs = user_policy.contested_renew_budget_secs(baseline_secs);

        if is_contested
            && user_policy.contested_renew_block_idle_secs > 0
            && self.is_lease_continuously_idle_for(
                &lease,
                now,
                user_policy.contested_renew_block_idle_secs,
            )?
        {
            if allow_contested_override {
                if cleaned_reason.is_none() {
                    return Err(anyhow!(
                        "human override of contested idle renewal guard requires a non-empty reason"
                    ));
                }
            } else {
                let idle_mins = (user_policy.contested_renew_block_idle_secs / 60).max(1);
                return Err(anyhow!(
                    "cannot renew lease {}: GPU has been continuously idle for >= {}m while another user is waiting in queue; auto-renewal is blocked — please call resource_release(lease_id='{}') or ask the human owner to extend via Web UI with a reason",
                    lease_id,
                    idle_mins,
                    lease_id,
                ));
            }
        }

        let new_contested_secs = if is_contested {
            let remaining = (effective_budget_secs - prev_contested_secs).max(0);
            if remaining == 0 || actual_add_secs > remaining {
                if allow_contested_override {
                    if cleaned_reason.is_none() {
                        return Err(anyhow!(
                            "human override beyond {:.2}h contested budget requires a non-empty reason",
                            effective_budget_secs as f64 / 3600.0
                        ));
                    }
                } else {
                    return Err(anyhow!(
                        "cannot renew lease {}: another user is waiting in queue and contested finishing budget is exceeded (used {:.2}h / {:.2}h max, remaining {:.2}h); save checkpoint and call resource_release, or ask the human owner to extend via Web UI with a reason",
                        lease_id,
                        prev_contested_secs as f64 / 3600.0,
                        effective_budget_secs as f64 / 3600.0,
                        remaining as f64 / 3600.0,
                    ));
                }
            }
            prev_contested_secs + actual_add_secs
        } else {
            prev_contested_secs
        };

        let base = if lease.expires_at > now {
            lease.expires_at
        } else {
            now
        };
        let add_duration = Duration::try_seconds(actual_add_secs)
            .ok_or_else(|| anyhow!("renewal duration is out of range"))?;
        let raw_candidate_expires = base
            .checked_add_signed(add_duration)
            .ok_or_else(|| anyhow!("renewed lease expiry overflows timestamp range"))?;

        // Sliding-window renewal cap for all uncontested renewals: new_expires cannot exceed now + max_lease_hours
        let mut sliding_cap_note: Option<String> = None;
        let (candidate_expires, sliding_add_secs) = if !is_contested {
            if let Some(max_lease_secs) = user_policy.max_lease_secs() {
                let max_sliding_dur = Duration::try_seconds(max_lease_secs)
                    .ok_or_else(|| anyhow!("max_lease_hours is out of range"))?;
                let max_sliding_end = now
                    .checked_add_signed(max_sliding_dur)
                    .ok_or_else(|| anyhow!("sliding window cap overflows timestamp range"))?;
                if lease.expires_at >= max_sliding_end {
                    return Err(anyhow!(
                        "cannot renew lease {}: current expiry ({}) already meets or exceeds your sliding window cap of {:.2}h from now ({}); wait until closer to expiry before renewing",
                        lease_id,
                        lease.expires_at.to_rfc3339(),
                        user_policy.max_lease_hours,
                        max_sliding_end.to_rfc3339(),
                    ));
                }
                if raw_candidate_expires > max_sliding_end {
                    let clamped_add = (max_sliding_end - base).num_seconds().max(0);
                    sliding_cap_note = Some(format!(
                        "Renewal clamped to sliding window cap (now + {:.2}h = {})",
                        user_policy.max_lease_hours,
                        max_sliding_end.to_rfc3339(),
                    ));
                    (max_sliding_end, clamped_add)
                } else {
                    (raw_candidate_expires, actual_add_secs)
                }
            } else {
                (raw_candidate_expires, actual_add_secs)
            }
        } else {
            (raw_candidate_expires, actual_add_secs)
        };

        // L2 续期避让：若续期后的到期时间跨越同卡上其他用户的 SCHEDULED 预约起点
        let scheduled_reservations = self.list_scheduled_reservations_for_kind(&lease.kind)?;
        let blocking_reservation = lease
            .resource_ids
            .iter()
            .filter_map(|rid| {
                earliest_other_reservation(
                    &scheduled_reservations,
                    &lease.node,
                    rid,
                    &lease.platform_user,
                    now,
                    candidate_expires,
                )
            })
            .min_by_key(|r| r.start_at)
            .cloned();

        let mut reservation_cap_note: Option<String> = None;
        let (new_expires, effective_add_secs) = if let Some(ref next_res) = blocking_reservation {
            if allow_contested_override {
                if cleaned_reason.is_none() {
                    return Err(anyhow!(
                        "human override across scheduled reservation ({} by {} at {}) requires a non-empty reason",
                        next_res.reservation_id,
                        next_res.platform_user,
                        next_res.start_at.to_rfc3339()
                    ));
                }
                (candidate_expires, sliding_add_secs)
            } else {
                let room_secs = (next_res.start_at - base).num_seconds();
                if room_secs < 60 {
                    return Err(anyhow!(
                        "cannot renew lease {}: {} has a scheduled reservation ({}) starting at {} on this resource; save checkpoint and call resource_release, or ask the human owner to extend via Web UI with a reason",
                        lease_id,
                        next_res.platform_user,
                        next_res.reservation_id,
                        next_res.start_at.to_rfc3339()
                    ));
                }
                let capped_add = room_secs.min(sliding_add_secs);
                let capped_exp = base
                    .checked_add_signed(Duration::seconds(capped_add))
                    .ok_or_else(|| anyhow!("capped lease expiry overflows timestamp range"))?;
                reservation_cap_note = Some(format!(
                    "Renewal capped at {} due to scheduled reservation ({}) by {} on this resource",
                    next_res.start_at.to_rfc3339(),
                    next_res.reservation_id,
                    next_res.platform_user
                ));
                (capped_exp, capped_add)
            }
        } else {
            (candidate_expires, sliding_add_secs)
        };

        let new_contested_secs = if is_contested {
            prev_contested_secs + effective_add_secs
        } else {
            new_contested_secs
        };
        let effective_add_duration = Duration::seconds(effective_add_secs);

        let max_allowed_expires = now + Duration::seconds(MAX_LEASE_TOTAL_REMAINING_SECS);
        if new_expires > max_allowed_expires {
            return Err(anyhow!(
                "renewed lease expiry exceeds maximum total horizon ({} hours from now)",
                MAX_LEASE_TOTAL_REMAINING_SECS / 3600
            ));
        }
        let grace_secs = user_policy.grace_secs_for(lease.priority);
        let new_grace = new_expires
            .checked_add_signed(Duration::seconds(grace_secs))
            .ok_or_else(|| anyhow!("renewed lease grace deadline overflows timestamp range"))?;

        let stored_reason = cleaned_reason.or(prev_reason);
        self.conn.execute(
            "UPDATE leases SET status = 'ACTIVE', expires_at = ?2, grace_ends_at = ?3, contested_renew_secs = ?4, renew_reason = ?5 WHERE lease_id = ?1",
            params![
                lease_id,
                new_expires.to_rfc3339(),
                new_grace.to_rfc3339(),
                new_contested_secs,
                stored_reason,
            ],
        )?;

        // 有竞争排队时，自动把受影响排队者的 queue_ttl 顺延同等时长，避免排队者先超时出队
        let mut extended_count = 0usize;
        if is_contested {
            let waiter_extension_cap = effective_budget_secs
                .max(new_contested_secs)
                .max(effective_add_secs)
                .min(MAX_LEASE_TOTAL_REMAINING_SECS);
            let max_waiter_exp =
                now + Duration::seconds(MAX_QUEUE_TTL_SECS + waiter_extension_cap);
            for waiter_id in &competing_waiters {
                if let Some(waiter) = self.get_lease(waiter_id)? {
                    let shifted = waiter
                        .expires_at
                        .checked_add_signed(effective_add_duration)
                        .unwrap_or(max_waiter_exp)
                        .min(max_waiter_exp);
                    if shifted > waiter.expires_at {
                        self.conn.execute(
                            "UPDATE leases SET expires_at = ?2, grace_ends_at = ?2 WHERE lease_id = ?1 AND status = 'QUEUED'",
                            params![waiter_id, shifted.to_rfc3339()],
                        )?;
                        extended_count += 1;
                    }
                }
            }
        }

        let updated = self
            .get_lease(lease_id)?
            .ok_or_else(|| anyhow!("lease vanished after renew"))?;

        let remaining_budget_hours =
            ((effective_budget_secs - new_contested_secs).max(0) as f64) / 3600.0;
        let used_budget_hours = (new_contested_secs as f64) / 3600.0;
        let mut next_actions = if is_contested {
            vec![format!(
                "{} waiting user(s) had their queue TTL auto-extended; {:.2}h contested finishing budget remaining — please call resource_release(lease_id='{}') as soon as your job finishes",
                competing_waiters.len(),
                remaining_budget_hours,
                lease_id,
            )]
        } else {
            vec![]
        };
        if let Some(note) = sliding_cap_note {
            next_actions.push(note);
        }
        if let Some(note) = reservation_cap_note {
            next_actions.push(note);
        }

        Ok(RenewOutcome {
            lease: updated,
            contested: is_contested,
            contested_renew_used_hours: is_contested.then_some(used_budget_hours),
            contested_renew_remaining_hours: is_contested.then_some(remaining_budget_hours),
            extended_waiters: is_contested.then_some(extended_count),
            renew_reason: stored_reason,
            next_actions,
        })
    }

    /// 调整租约时长：delta_secs >= 0 等价于续约，delta_secs < 0 则缩短到期时间（至少保留 60 秒）
    pub fn adjust_lease_duration(
        &self,
        lease_id: &str,
        delta_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<Lease> {
        Ok(self
            .adjust_lease_duration_detailed(lease_id, delta_secs, None, now)?
            .lease)
    }

    pub fn adjust_lease_duration_detailed(
        &self,
        lease_id: &str,
        delta_secs: i64,
        reason: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<RenewOutcome> {
        if delta_secs >= 0 {
            return self.renew_lease_detailed(lease_id, delta_secs, reason, now);
        }
        let lease = self
            .get_lease(lease_id)?
            .ok_or_else(|| anyhow!("lease not found: {lease_id}"))?;
        if matches!(
            lease.status,
            LeaseStatus::Queued | LeaseStatus::Preempted | LeaseStatus::Released
        ) {
            return Err(anyhow!(
                "lease {} cannot be adjusted in status {:?}",
                lease_id,
                lease.status
            ));
        }

        let min_expires = now + Duration::seconds(60);
        if lease.expires_at <= min_expires {
            return Err(anyhow!(
                "lease {lease_id} has <= 1 minute remaining; release it directly instead"
            ));
        }
        let delta = Duration::try_seconds(delta_secs)
            .ok_or_else(|| anyhow!("adjustment duration is out of range"))?;
        let candidate = lease
            .expires_at
            .checked_add_signed(delta)
            .ok_or_else(|| anyhow!("adjusted lease expiry overflows timestamp range"))?;
        let new_expires = candidate.max(min_expires);
        let grace_span = (lease.grace_ends_at - lease.expires_at).max(Duration::zero());
        let new_grace = new_expires
            .checked_add_signed(grace_span)
            .ok_or_else(|| anyhow!("adjusted lease grace deadline overflows timestamp range"))?;
        let warn_secs = effective_warn_secs(lease.created_at, lease.expires_at);
        let next_status = if (new_expires - now).num_seconds() <= warn_secs {
            LeaseStatus::ExpiringSoon
        } else {
            LeaseStatus::Active
        };

        self.conn.execute(
            "UPDATE leases SET status = ?2, expires_at = ?3, grace_ends_at = ?4 WHERE lease_id = ?1",
            params![
                lease_id,
                next_status.as_str(),
                new_expires.to_rfc3339(),
                new_grace.to_rfc3339()
            ],
        )?;
        let updated = self
            .get_lease(lease_id)?
            .ok_or_else(|| anyhow!("lease vanished after adjust"))?;
        Ok(RenewOutcome {
            lease: updated,
            contested: false,
            contested_renew_used_hours: None,
            contested_renew_remaining_hours: None,
            extended_waiters: None,
            renew_reason: None,
            next_actions: vec![],
        })
    }

    /// 查找某用户当前尚未结束的自助 HIGH 租约（活跃或未过期排队，排除 L2 预约生成的 HIGH 租约）
    pub fn find_active_self_service_high_lease(
        &self,
        platform_user: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<Lease>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT l.lease_id, l.platform_user, l.node, l.kind, l.resource_ids_json, l.priority,
                   l.status, l.task_name, l.created_at, l.expires_at, l.grace_ends_at,
                   l.share_mode, l.vram_gb
            FROM leases l
            WHERE l.platform_user = ?1
              AND l.priority >= ?2
              AND l.status != 'RELEASED'
              AND NOT EXISTS (
                  SELECT 1 FROM reservations r WHERE r.lease_id = l.lease_id
              )
            ORDER BY l.created_at DESC, l.rowid DESC
            "#,
        )?;
        let rows = stmt.query_map(params![platform_user, Priority::High.as_i64()], row_to_lease)?;
        for r in rows {
            let lease = r?;
            if lease.status == LeaseStatus::Queued && lease.expires_at <= now {
                continue;
            }
            return Ok(Some(lease));
        }
        Ok(None)
    }

    /// 检查同资源/候选资源上是否存在其他未结束的 HIGH 急单（活跃或排在前面的 QUEUED HIGH），
    /// 若存在则生成清晰冲突警告供 API/MCP 返回。
    fn build_high_contention_warning(
        &self,
        target_lease: &Lease,
        req: Option<&RequestParams>,
        now: DateTime<Utc>,
    ) -> Result<Option<String>> {
        let all_resources = self.list_resources(Some(&target_lease.kind))?;
        let heartbeats = self.list_node_heartbeats()?;
        let priority_reasons = self.list_lease_priority_reasons()?;

        let target_keys: BTreeSet<(String, String)> = if !target_lease.node.is_empty()
            && !target_lease.resource_ids.is_empty()
        {
            target_lease
                .resource_ids
                .iter()
                .map(|rid| (target_lease.node.clone(), rid.clone()))
                .collect()
        } else if let Some(params) = req {
            Self::candidate_resource_keys_for_request(params, &all_resources, &heartbeats, now)
        } else {
            BTreeSet::new()
        };

        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, platform_user, node, kind, resource_ids_json, priority, status,
                   task_name, created_at, expires_at, grace_ends_at, share_mode, vram_gb, queue_params_json
            FROM leases
            WHERE status != 'RELEASED'
              AND priority >= ?1
              AND kind = ?2
              AND lease_id != ?3
            ORDER BY created_at ASC, rowid ASC
            "#,
        )?;
        let mut peers: Vec<String> = Vec::new();
        let rows = stmt.query_map(
            params![Priority::High.as_i64(), target_lease.kind, target_lease.lease_id],
            |r| {
                let lease = row_to_lease(r)?;
                let q_params: Option<String> = r.get(13)?;
                Ok((lease, q_params))
            },
        )?;

        for row in rows {
            let (other, q_params_json) = row?;
            if other.status == LeaseStatus::Queued && other.expires_at <= now {
                continue;
            }
            let other_keys: BTreeSet<(String, String)> =
                if !other.node.is_empty() && !other.resource_ids.is_empty() {
                    other
                        .resource_ids
                        .iter()
                        .map(|rid| (other.node.clone(), rid.clone()))
                        .collect()
                } else if let Some(params) = q_params_json
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<RequestParams>(s).ok())
                {
                    Self::candidate_resource_keys_for_request(
                        &params,
                        &all_resources,
                        &heartbeats,
                        now,
                    )
                } else {
                    BTreeSet::new()
                };

            let overlaps = if target_keys.is_empty() || other_keys.is_empty() {
                other.node.is_empty()
                    || target_lease.node.is_empty()
                    || other.node == target_lease.node
            } else {
                !target_keys.is_disjoint(&other_keys)
            };
            if !overlaps {
                continue;
            }

            let label = priority_reasons
                .get(&other.lease_id)
                .cloned()
                .unwrap_or_else(|| other.task_name.clone());
            peers.push(format!(
                "{} ({}, {} until {})",
                other.platform_user,
                label,
                other.status.as_str(),
                other.expires_at.to_rfc3339()
            ));
        }

        if peers.is_empty() {
            return Ok(None);
        }
        Ok(Some(format!(
            "HIGH contention warning: other HIGH lease(s) on the same GPU(s): {} — if more urgent, contact them in the lab group to coordinate order or pick another GPU",
            peers.join("; ")
        )))
    }

    /// 统计某用户近 7 天内自助发起的 HIGH 租约次数（排除 L2 预约自动转正/入队生成的 HIGH 租约）
    pub fn count_recent_self_service_high_leases(
        &self,
        platform_user: &str,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        let cutoff = (now - Duration::days(7)).to_rfc3339();
        let count: i64 = self.conn.query_row(
            r#"
            SELECT COUNT(*)
            FROM leases l
            WHERE l.platform_user = ?1
              AND l.priority >= ?2
              AND l.created_at >= ?3
              AND NOT EXISTS (
                  SELECT 1 FROM reservations r WHERE r.lease_id = l.lease_id
              )
            "#,
            params![platform_user, Priority::High.as_i64(), cutoff],
            |r| r.get(0),
        )?;
        Ok(count.max(0) as usize)
    }

    /// 查询活跃与排队租约中填写了 priority_reason 的元数据（用于总览与面板高亮公示）
    pub fn list_lease_priority_reasons(&self) -> Result<BTreeMap<String, String>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, priority_reason
            FROM leases
            WHERE status != 'RELEASED'
              AND priority_reason IS NOT NULL
              AND TRIM(priority_reason) != ''
            "#,
        )?;
        let mut out = BTreeMap::new();
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        for row in rows {
            let (id, reason) = row?;
            out.insert(id, reason);
        }
        Ok(out)
    }

    /// 根据最新在线节点实机遥测更新活跃租约的持续活动/空转状态：
    /// - 任意卡检测到活动（有计算进程或显存 >= 512 MiB）：置 `had_gpu_activity = 1` 且 `idle_since = NULL`；
    /// - 所有卡均为空转（0 进程且显存 < 512 MiB）：仅当 `idle_since IS NULL` 时写入 `now`；
    /// - 节点离线或缺少有效遥测（`mem_total_mib == 0`）时保守跳过，不推进 `idle_since`。
    fn is_telemetry_active(tel: &ResourceTelemetry, allow_window_peak: bool) -> bool {
        if !tel.processes.is_empty() || tel.mem_used_mib >= IDLE_VRAM_THRESHOLD_MIB {
            return true;
        }
        if allow_window_peak {
            tel.effective_peak_gpu_util_pct() >= crate::analytics::ACTIVE_GPU_UTIL_THRESHOLD_PCT
                || tel.effective_peak_mem_util_pct()
                    >= crate::analytics::ACTIVE_GPU_UTIL_THRESHOLD_PCT
        } else {
            false
        }
    }

    pub fn update_lease_activity_tracking(&self, now: DateTime<Utc>) -> Result<()> {
        let heartbeats = self.list_node_heartbeats()?;
        let telemetry_map = self.list_resource_telemetry()?;
        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, node, kind, resource_ids_json, had_gpu_activity, idle_since, created_at
            FROM leases
            WHERE status IN ('ACTIVE', 'EXPIRING_SOON')
            "#,
        )?;
        let rows: Vec<(String, String, String, String, i64, Option<String>, String)> = stmt
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        for (lease_id, node, kind, rids_json, had_activity, idle_since, created_at_str) in rows {
            let rids: Vec<String> = serde_json::from_str(&rids_json).unwrap_or_default();
            if rids.is_empty() {
                continue;
            }
            let node_online = heartbeats
                .get(&node)
                .map(|ts| now - *ts <= Duration::seconds(NODE_OFFLINE_SECS))
                .unwrap_or(false);
            if !node_online {
                continue;
            }
            let mut tels = Vec::with_capacity(rids.len());
            let mut all_valid = true;
            for rid in &rids {
                match telemetry_map.get(&(node.clone(), kind.clone(), rid.clone())) {
                    Some(t) if t.mem_total_mib > 0 => tels.push(t),
                    _ => {
                        all_valid = false;
                        break;
                    }
                }
            }
            if !all_valid {
                continue;
            }

            // For brand-new leases (< 60s old), only trust instant VRAM/process telemetry
            // so a 60s sliding-window peak from a just-released previous lease cannot bleed into had_gpu_activity.
            let lease_age_secs = DateTime::parse_from_rfc3339(&created_at_str)
                .map(|dt| (now - dt.with_timezone(&Utc)).num_seconds())
                .unwrap_or(60);
            let allow_window_peak = lease_age_secs >= 60;
            let any_active = tels
                .iter()
                .any(|t| Self::is_telemetry_active(t, allow_window_peak));
            if any_active {
                if had_activity == 0 || idle_since.is_some() {
                    self.conn.execute(
                        "UPDATE leases SET had_gpu_activity = 1, idle_since = NULL WHERE lease_id = ?1",
                        params![lease_id],
                    )?;
                }
            } else if idle_since.is_none() {
                self.conn.execute(
                    "UPDATE leases SET idle_since = ?2 WHERE lease_id = ?1 AND idle_since IS NULL",
                    params![lease_id, now.to_rfc3339()],
                )?;
            }
        }
        Ok(())
    }

    /// 判定活跃租约是否已连续空转满 `threshold_secs` 秒（节点在线、所有卡有效遥测均空转且 `now - idle_since >= threshold_secs`）
    fn is_lease_continuously_idle_for(
        &self,
        lease: &Lease,
        now: DateTime<Utc>,
        threshold_secs: i64,
    ) -> Result<bool> {
        if threshold_secs <= 0 || lease.resource_ids.is_empty() {
            return Ok(false);
        }
        let heartbeats = self.list_node_heartbeats()?;
        let node_online = heartbeats
            .get(&lease.node)
            .map(|ts| now - *ts <= Duration::seconds(NODE_OFFLINE_SECS))
            .unwrap_or(false);
        if !node_online {
            return Ok(false);
        }
        let telemetry_map = self.list_resource_telemetry()?;
        let allow_window_peak = (now - lease.created_at).num_seconds() >= 60;
        let currently_idle = lease.resource_ids.iter().all(|rid| {
            telemetry_map
                .get(&(lease.node.clone(), lease.kind.clone(), rid.clone()))
                .is_some_and(|tel| {
                    tel.mem_total_mib > 0 && !Self::is_telemetry_active(tel, allow_window_peak)
                })
        });
        if !currently_idle {
            return Ok(false);
        }
        let idle_since_raw: Option<String> = self
            .conn
            .query_row(
                "SELECT idle_since FROM leases WHERE lease_id = ?1",
                params![lease.lease_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        let Some(raw) = idle_since_raw else {
            return Ok(false);
        };
        let Ok(since) = DateTime::parse_from_rfc3339(&raw).map(|dt| dt.with_timezone(&Utc)) else {
            return Ok(false);
        };
        Ok((now - since).num_seconds() >= threshold_secs)
    }

    /// 判定目标租约所持卡上是否有即将触发的他人预约（10 分钟内或已到点）
    fn has_imminent_other_reservation(&self, lease: &Lease, now: DateTime<Utc>) -> Result<bool> {
        let scheduled = self.list_scheduled_reservations_for_kind(&lease.kind)?;
        let horizon = now + Duration::seconds(MIN_RESERVATION_GAP_SECS);
        Ok(lease.resource_ids.iter().any(|rid| {
            earliest_other_reservation(
                &scheduled,
                &lease.node,
                rid,
                &lease.platform_user,
                now,
                horizon,
            )
            .is_some()
        }))
    }

    /// 一旦有新用户来申卡/排队（含他人预约到点转 HIGH 队首），
    /// 若可满足该请求的候选资源上存在“软超期”持卡人（now >= expires_at 且仍在 ACTIVE/EXPIRING_SOON），
    /// 立刻为其开启宽限期（GRACE_PERIOD，grace_ends_at = now + grace_secs）以便收尾。
    fn trigger_grace_for_soft_overrun_holders(
        &self,
        tx: &Transaction<'_>,
        req: &RequestParams,
        all_resources: &[Resource],
        heartbeats: &BTreeMap<String, DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        let candidate_keys =
            Self::candidate_resource_keys_for_request(req, all_resources, heartbeats, now);
        if candidate_keys.is_empty() {
            return Ok(0);
        }
        let active = self.list_active_leases()?;
        let mut count = 0usize;
        for lease in active {
            if lease.kind != req.kind
                || lease.priority == Priority::Spot
                || lease.platform_user == req.platform_user
                || !matches!(lease.status, LeaseStatus::Active | LeaseStatus::ExpiringSoon)
                || now < lease.expires_at
            {
                continue;
            }
            let owner_policy = self.effective_policy_for_username_at(&lease.platform_user, now);
            if !owner_policy.allow_soft_overrun {
                continue;
            }
            if !lease
                .resource_ids
                .iter()
                .any(|rid| candidate_keys.contains(&(lease.node.clone(), rid.clone())))
            {
                continue;
            }
            let grace_end = now + Duration::seconds(owner_policy.grace_secs_for(lease.priority));
            let updated = tx.execute(
                "UPDATE leases SET status = 'GRACE_PERIOD', grace_ends_at = ?2 WHERE lease_id = ?1 AND status IN ('ACTIVE', 'EXPIRING_SOON')",
                params![lease.lease_id, grace_end.to_rfc3339()],
            )?;
            count += updated;
        }
        Ok(count)
    }

    /// 查询活跃租约中曾使用过“排队加时”或填写过续租原因的元数据，供总览与面板精简展示
    pub fn list_contested_renew_meta(&self) -> Result<BTreeMap<String, (i64, Option<String>)>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, contested_renew_secs, renew_reason
            FROM leases
            WHERE status NOT IN ('RELEASED', 'QUEUED')
              AND (contested_renew_secs > 0 OR renew_reason IS NOT NULL)
            "#,
        )?;
        let mut out = BTreeMap::new();
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })?;
        for row in rows {
            let (id, secs, reason) = row?;
            out.insert(id, (secs, reason));
        }
        Ok(out)
    }

    pub fn add_feedback(
        &self,
        platform_user: &str,
        category: &str,
        content: &str,
        now: DateTime<Utc>,
    ) -> Result<FeedbackMessage> {
        self.add_feedback_with_parent(platform_user, category, content, None, now)
    }

    pub fn add_feedback_with_parent(
        &self,
        platform_user: &str,
        category: &str,
        content: &str,
        parent_id: Option<i64>,
        now: DateTime<Utc>,
    ) -> Result<FeedbackMessage> {
        let trimmed = content.trim();
        if trimmed.is_empty() {
            return Err(anyhow!("feedback content cannot be empty"));
        }
        if trimmed.chars().count() > 1000 {
            return Err(anyhow!("feedback content exceeds 1000 characters"));
        }
        let resolved_parent = if let Some(pid) = parent_id {
            let parent_row: Option<Option<i64>> = self
                .conn
                .query_row(
                    "SELECT parent_id FROM feedback_messages WHERE id = ?1",
                    params![pid],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(grandparent) = parent_row else {
                return Err(anyhow!("parent feedback message not found: {pid}"));
            };
            // 单层回复：若回复的是一条子回复，自动归属到其主贴
            Some(grandparent.unwrap_or(pid))
        } else {
            None
        };
        let norm_cat = if resolved_parent.is_some() {
            "reply"
        } else {
            match category.trim().to_ascii_lowercase().as_str() {
                "bug" | "issue" => "bug",
                "feature" | "request" => "feature",
                _ => "suggestion",
            }
        };
        self.conn.execute(
            "INSERT INTO feedback_messages (parent_id, platform_user, category, content, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![resolved_parent, platform_user, norm_cat, trimmed, now.to_rfc3339()],
        )?;
        let id = self.conn.last_insert_rowid();
        Ok(FeedbackMessage {
            id,
            parent_id: resolved_parent,
            platform_user: platform_user.to_string(),
            category: norm_cat.to_string(),
            content: trimmed.to_string(),
            created_at: now,
        })
    }

    pub fn list_feedback(&self, limit: usize) -> Result<Vec<FeedbackMessage>> {
        let capped = limit.clamp(1, 200) as i64;
        let mut stmt = self.conn.prepare(
            "SELECT id, parent_id, platform_user, category, content, created_at
             FROM feedback_messages
             ORDER BY id DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![capped], |r| {
            let created_raw: String = r.get(5)?;
            let created_at = DateTime::parse_from_rfc3339(&created_raw)
                .map(|dt| dt.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());
            Ok(FeedbackMessage {
                id: r.get(0)?,
                parent_id: r.get(1)?,
                platform_user: r.get(2)?,
                category: r.get(3)?,
                content: r.get(4)?,
                created_at,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn delete_feedback(
        &self,
        id: i64,
        requester: &str,
        is_admin: bool,
    ) -> Result<bool> {
        let owner: Option<String> = self
            .conn
            .query_row(
                "SELECT platform_user FROM feedback_messages WHERE id = ?1",
                params![id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(owner) = owner else {
            return Ok(false);
        };
        if owner != requester && !is_admin {
            return Err(anyhow!("forbidden: not feedback author"));
        }
        let changed = self.conn.execute(
            "DELETE FROM feedback_messages WHERE id = ?1 OR parent_id = ?1",
            params![id],
        )?;
        Ok(changed > 0)
    }

    pub fn release_lease(&self, lease_id: &str) -> Result<bool> {
        let changed = self.conn.execute(
            "UPDATE leases SET status = 'RELEASED', queue_params_json = NULL WHERE lease_id = ?1 AND status != 'RELEASED'",
            params![lease_id],
        )?;
        if changed > 0 {
            let _ = self.conn.execute(
                "UPDATE reservations SET status = 'CANCELLED' WHERE lease_id = ?1 AND status = 'QUEUED'",
                params![lease_id],
            );
        }
        Ok(changed > 0)
    }

    /// 释放租约（或取消排队）并立即尝试按 FIFO 顺位晋升等待队列中的下一位
    pub fn release_lease_and_promote(
        &self,
        lease_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(bool, Vec<Lease>)> {
        let released = self.release_lease(lease_id)?;
        let promoted = if released {
            self.promote_wait_queue(now)?
        } else {
            vec![]
        };
        Ok((released, promoted))
    }

    /// 清理超时排队项，并按 FIFO 顺序将可满足的排队请求自动晋升为 ACTIVE 租约
    pub fn promote_wait_queue(&self, now: DateTime<Utc>) -> Result<Vec<Lease>> {
        let queued = self.list_queued_leases()?;
        for q in &queued {
            if now >= q.expires_at {
                let _ = self.conn.execute(
                    "UPDATE leases SET status = 'RELEASED', queue_params_json = NULL WHERE lease_id = ?1 AND status = 'QUEUED'",
                    params![q.lease_id],
                );
                let _ = self.conn.execute(
                    "UPDATE reservations SET status = 'EXPIRED' WHERE lease_id = ?1 AND status = 'QUEUED'",
                    params![q.lease_id],
                );
            }
        }

        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, queue_params_json
            FROM leases
            WHERE status = 'QUEUED'
            ORDER BY priority DESC, created_at ASC, rowid ASC
            "#,
        )?;
        let entries: Vec<(String, Option<String>)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        let mut promoted = Vec::new();
        for (lease_id, params_json) in entries {
            let Some(raw) = params_json else {
                continue;
            };
            let Ok(req) = serde_json::from_str::<RequestParams>(&raw) else {
                continue;
            };
            if let Some(active) = self.try_promote_single_queued(&lease_id, &req, now)? {
                promoted.push(active);
            }
        }
        Ok(promoted)
    }

    fn try_promote_single_queued(
        &self,
        lease_id: &str,
        req: &RequestParams,
        now: DateTime<Utc>,
    ) -> Result<Option<Lease>> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let queued_res_end_at: Option<DateTime<Utc>> = tx
            .query_row(
                "SELECT end_at FROM reservations WHERE lease_id = ?1 AND status = 'QUEUED'",
                params![lease_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
            .map(|dt| dt.with_timezone(&Utc));
        if let Some(res_end) = queued_res_end_at {
            if res_end <= now {
                let _ = tx.execute(
                    "UPDATE leases SET status = 'RELEASED', queue_params_json = NULL WHERE lease_id = ?1 AND status = 'QUEUED'",
                    params![lease_id],
                );
                let _ = tx.execute(
                    "UPDATE reservations SET status = 'EXPIRED' WHERE lease_id = ?1 AND status = 'QUEUED'",
                    params![lease_id],
                );
                tx.commit()?;
                return Ok(None);
            }
        }

        let requested_duration_secs = req.duration_secs.clamp(60, MAX_LEASE_DURATION_SECS);
        let requested_end = now
            .checked_add_signed(Duration::seconds(requested_duration_secs))
            .ok_or_else(|| anyhow!("queued lease duration out of range"))?;
        let effective_requested_end = match queued_res_end_at {
            Some(res_end) => requested_end.min(res_end),
            None => requested_end,
        };

        let all_resources = self.list_resources(Some(&req.kind))?;
        let active_leases = self.list_active_leases()?;
        let heartbeats = self.list_node_heartbeats()?;
        let telemetry_map = self.list_resource_telemetry()?;
        let scheduled_reservations = self.list_scheduled_reservations_for_kind(&req.kind)?;

        let is_node_online = |node: &str| -> bool {
            heartbeats
                .get(node)
                .map(|ts| now - *ts <= Duration::seconds(NODE_OFFLINE_SECS))
                .unwrap_or(true)
        };

        let mut occupied: BTreeMap<(String, String), Vec<Lease>> = BTreeMap::new();
        for lease in &active_leases {
            if lease.kind != req.kind {
                continue;
            }
            for rid in &lease.resource_ids {
                occupied
                    .entry((lease.node.clone(), rid.clone()))
                    .or_default()
                    .push(lease.clone());
            }
        }

        let mut by_node: BTreeMap<String, Vec<Resource>> = BTreeMap::new();
        for res in all_resources {
            if !is_node_online(&res.node) {
                continue;
            }
            if let Some(node_filter) = &req.preferred_node {
                if &res.node != node_filter {
                    continue;
                }
            }
            if !labels_match(&res.labels, &req.label_selector) {
                continue;
            }
            by_node.entry(res.node.clone()).or_default().push(res);
        }

        let can_preempt = |holder: &Lease| {
            holder.priority == Priority::Spot
                && req.priority > Priority::Spot
                && holder.status.allows_new_open()
        };
        let has_unregistered_procs = |node: &str, rid: &str, holders: &[Lease]| -> bool {
            holders.is_empty()
                && telemetry_map
                    .get(&(node.to_string(), req.kind.clone(), rid.to_string()))
                    .is_some_and(|t| !t.processes.is_empty())
        };

        let mut chosen: Option<(String, Vec<String>, Vec<String>)> = None;
        if let Some(explicit_ids) = req.resource_ids.as_ref().filter(|v| !v.is_empty()) {
            if let Some(target_node) = &req.preferred_node {
                let node_resources = by_node.get(target_node).cloned().unwrap_or_default();
                let resource_by_id: BTreeMap<&str, &Resource> = node_resources
                    .iter()
                    .map(|r| (r.resource_id.as_str(), r))
                    .collect();
                let mut ok = true;
                let mut to_preempt = BTreeSet::new();
                for rid in explicit_ids {
                    let Some(res) = resource_by_id.get(rid.as_str()).copied() else {
                        ok = false;
                        break;
                    };
                    let holders = occupied
                        .get(&(target_node.clone(), rid.clone()))
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    if has_unregistered_procs(target_node, rid, holders) {
                        ok = false;
                        break;
                    }
                    if req.priority != Priority::Spot {
                        if let Some(next_res) = earliest_other_reservation(
                            &scheduled_reservations,
                            target_node,
                            rid,
                            &req.platform_user,
                            now,
                            effective_requested_end,
                        ) {
                            if (next_res.start_at - now).num_seconds() < MIN_RESERVATION_GAP_SECS {
                                ok = false;
                                break;
                            }
                        }
                    }
                    match evaluate_resource_fit(res, holders, req, true, &can_preempt) {
                        Ok(pids) => {
                            for pid in pids {
                                to_preempt.insert(pid);
                            }
                        }
                        Err(_) => {
                            ok = false;
                            break;
                        }
                    }
                }
                if ok {
                    chosen = Some((
                        target_node.clone(),
                        explicit_ids.clone(),
                        to_preempt.into_iter().collect(),
                    ));
                }
            }
        } else {
            for allow_preempt in [false, true] {
                let mut best: Option<(
                    (usize, usize, usize, usize),
                    String,
                    Vec<String>,
                    Vec<String>,
                )> = None;
                for (node, resources) in &by_node {
                    let mut eligible: Vec<&Resource> = Vec::new();
                    let mut preempt_by_rid: BTreeMap<&str, Vec<String>> = BTreeMap::new();
                    let mut shared_in_use: BTreeSet<&str> = BTreeSet::new();
                    let mut res_conflict_ids: BTreeSet<&str> = BTreeSet::new();
                    for res in resources {
                        let holders = occupied
                            .get(&(node.clone(), res.resource_id.clone()))
                            .map(Vec::as_slice)
                            .unwrap_or(&[]);
                        if has_unregistered_procs(node, &res.resource_id, holders) {
                            continue;
                        }
                        if req.priority != Priority::Spot {
                            if let Some(next_res) = earliest_other_reservation(
                                &scheduled_reservations,
                                node,
                                &res.resource_id,
                                &req.platform_user,
                                now,
                                effective_requested_end,
                            ) {
                                if (next_res.start_at - now).num_seconds() < MIN_RESERVATION_GAP_SECS
                                {
                                    continue;
                                }
                                res_conflict_ids.insert(res.resource_id.as_str());
                            }
                        }
                        if let Ok(preempt_ids) =
                            evaluate_resource_fit(res, holders, req, allow_preempt, &can_preempt)
                        {
                            if req.share_mode == ShareMode::Shared
                                && holders
                                    .iter()
                                    .any(|h| !(allow_preempt && can_preempt(h)))
                            {
                                shared_in_use.insert(res.resource_id.as_str());
                            }
                            preempt_by_rid.insert(res.resource_id.as_str(), preempt_ids);
                            eligible.push(res);
                        }
                    }
                    if eligible.len() < req.count {
                        continue;
                    }
                    let clean_cands: Vec<&Resource> = eligible
                        .iter()
                        .copied()
                        .filter(|r| !res_conflict_ids.contains(r.resource_id.as_str()))
                        .collect();
                    let pick_pool = |pool: &[&Resource], need: usize| -> Vec<String> {
                        if req.share_mode == ShareMode::Shared && !shared_in_use.is_empty() {
                            let shared_cands: Vec<&Resource> = pool
                                .iter()
                                .copied()
                                .filter(|r| shared_in_use.contains(r.resource_id.as_str()))
                                .collect();
                            if shared_cands.len() >= need {
                                return pick_topology_aware(&shared_cands, need);
                            }
                            let fresh_cands: Vec<&Resource> = pool
                                .iter()
                                .copied()
                                .filter(|r| !shared_in_use.contains(r.resource_id.as_str()))
                                .collect();
                            let mut combined: Vec<String> = shared_cands
                                .iter()
                                .map(|r| r.resource_id.clone())
                                .collect();
                            combined.extend(pick_topology_aware(&fresh_cands, need - combined.len()));
                            combined.sort();
                            combined
                        } else {
                            pick_topology_aware(pool, need)
                        }
                    };
                    let picked = if clean_cands.len() >= req.count {
                        pick_pool(&clean_cands, req.count)
                    } else {
                        let conflict_cands: Vec<&Resource> = eligible
                            .iter()
                            .copied()
                            .filter(|r| res_conflict_ids.contains(r.resource_id.as_str()))
                            .collect();
                        let mut combined: Vec<String> = clean_cands
                            .iter()
                            .map(|r| r.resource_id.clone())
                            .collect();
                        combined.extend(pick_pool(&conflict_cands, req.count - combined.len()));
                        combined.sort();
                        combined
                    };
                    let mut to_preempt = BTreeSet::new();
                    let mut topo_groups_used = BTreeSet::new();
                    let mut fresh_converted = 0usize;
                    let mut res_conflicts = 0usize;
                    for rid in &picked {
                        if let Some(pids) = preempt_by_rid.get(rid.as_str()) {
                            for pid in pids {
                                to_preempt.insert(pid.clone());
                            }
                        }
                        if res_conflict_ids.contains(rid.as_str()) {
                            res_conflicts += 1;
                        }
                        if let Some(res) = resources.iter().find(|r| &r.resource_id == rid) {
                            topo_groups_used.insert(res.topo_group.as_str());
                        }
                        if req.share_mode == ShareMode::Shared
                            && !shared_in_use.contains(rid.as_str())
                        {
                            fresh_converted += 1;
                        }
                    }
                    let score = (
                        to_preempt.len(),
                        res_conflicts,
                        topo_groups_used.len(),
                        fresh_converted,
                    );
                    if best
                        .as_ref()
                        .map(|(best_score, _, _, _)| score < *best_score)
                        .unwrap_or(true)
                    {
                        best = Some((
                            score,
                            node.clone(),
                            picked,
                            to_preempt.into_iter().collect(),
                        ));
                    }
                }
                if let Some((_, node, picked, preempted)) = best {
                    chosen = Some((node, picked, preempted));
                    break;
                }
            }
        }

        let Some((node, resource_ids, preempted_ids)) = chosen else {
            return Ok(None);
        };

        for pid in &preempted_ids {
            let spot_grace_secs = active_leases
                .iter()
                .find(|l| l.lease_id == *pid)
                .map(|l| {
                    self.effective_policy_for_username_at(&l.platform_user, now)
                        .spot_grace_period_secs
                })
                .unwrap_or(DEFAULT_SPOT_PREEMPT_GRACE_SECS);
            let preempt_grace_end = now + Duration::seconds(spot_grace_secs);
            tx.execute(
                "UPDATE leases SET status = 'PREEMPTED', grace_ends_at = ?2 WHERE lease_id = ?1",
                params![pid, preempt_grace_end.to_rfc3339()],
            )?;
        }

        let (initial_duration_secs, expires_at) = if let Some(res_end) = queued_res_end_at {
            let capped_end = requested_end.min(res_end);
            let secs = (capped_end - now).num_seconds().max(1);
            (secs, capped_end)
        } else {
            let truncating_reservation = if req.priority != Priority::Spot {
                resource_ids
                    .iter()
                    .filter_map(|rid| {
                        earliest_other_reservation(
                            &scheduled_reservations,
                            &node,
                            rid,
                            &req.platform_user,
                            now,
                            requested_end,
                        )
                    })
                    .min_by_key(|r| r.start_at)
                    .cloned()
            } else {
                None
            };
            if let Some(ref next_res) = truncating_reservation {
                let gap_secs = (next_res.start_at - now).num_seconds().max(60);
                let clamped = gap_secs.min(requested_duration_secs);
                let exp = now
                    .checked_add_signed(Duration::seconds(clamped))
                    .ok_or_else(|| anyhow!("truncated lease expiry overflows timestamp range"))?;
                (clamped, exp)
            } else {
                (requested_duration_secs, requested_end)
            }
        };
        let owner_policy = self.effective_policy_for_username_at(&req.platform_user, now);
        let grace_secs = owner_policy.grace_secs_for(req.priority);
        let grace_ends_at = expires_at + Duration::seconds(grace_secs);

        let updated = tx.execute(
            r#"
            UPDATE leases
            SET status = 'ACTIVE',
                node = ?2,
                resource_ids_json = ?3,
                created_at = ?4,
                expires_at = ?5,
                grace_ends_at = ?6,
                queue_params_json = NULL,
                initial_duration_secs = ?7,
                had_gpu_activity = 0,
                idle_since = NULL
            WHERE lease_id = ?1 AND status = 'QUEUED'
            "#,
            params![
                lease_id,
                node,
                serde_json::to_string(&resource_ids)?,
                now.to_rfc3339(),
                expires_at.to_rfc3339(),
                grace_ends_at.to_rfc3339(),
                initial_duration_secs,
            ],
        )?;
        if updated > 0 {
            let _ = tx.execute(
                "UPDATE reservations SET status = 'ACTIVATED' WHERE lease_id = ?1 AND status = 'QUEUED'",
                params![lease_id],
            );
        }
        tx.commit()?;
        if updated == 0 {
            return Ok(None);
        }
        self.get_lease(lease_id)
    }

    /// 推进到点的 SCHEDULED 预约：
    /// - 已过 `end_at`：标记为 `EXPIRED`；
    /// - 到点且目标卡空闲或仅被 `SPOT` 占用：直接激活租约（抢占 `SPOT`）并标记 `ACTIVATED`；
    /// - 到点但目标卡被他人 `NORMAL` / `HIGH` 拖堂占用：绝不强杀，自动转为 `HIGH` 队首 `QUEUED` 租约并标记 `QUEUED`。
    fn process_due_reservations(&self, now: DateTime<Utc>) -> Result<Vec<Lease>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT reservation_id, platform_user, node, kind, resource_ids_json,
                   share_mode, vram_gb, start_at, end_at, task_name, reason,
                   status, lease_id, created_at
            FROM reservations
            WHERE status = 'SCHEDULED'
            ORDER BY start_at ASC, created_at ASC, rowid ASC
            "#,
        )?;
        let scheduled: Vec<Reservation> = stmt
            .query_map([], row_to_reservation)?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        let mut transitioned = Vec::new();
        for res in scheduled {
            if now >= res.end_at {
                self.conn.execute(
                    "UPDATE reservations SET status = 'EXPIRED' WHERE reservation_id = ?1 AND status = 'SCHEDULED'",
                    params![res.reservation_id],
                )?;
                continue;
            }
            if now < res.start_at {
                continue;
            }

            let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
            let remaining_secs = (res.end_at - now)
                .num_seconds()
                .clamp(MIN_RESERVATION_DURATION_SECS, MAX_LEASE_DURATION_SECS);
            let req_params = RequestParams {
                platform_user: res.platform_user.clone(),
                kind: res.kind.clone(),
                count: res.resource_ids.len().max(1),
                duration_secs: remaining_secs,
                priority: Priority::High,
                task_name: res.task_name.clone(),
                label_selector: BTreeMap::new(),
                preferred_node: Some(res.node.clone()),
                resource_ids: Some(res.resource_ids.clone()),
                share_mode: res.share_mode,
                vram_gb: res.vram_gb,
                idempotency_key: None,
                wait_if_busy: true,
                queue_ttl_secs: Some(remaining_secs),
            };

            let all_resources = self.list_resources(Some(&res.kind))?;
            let active_leases = self.list_active_leases()?;
            let heartbeats = self.list_node_heartbeats()?;
            let node_online = heartbeats
                .get(&res.node)
                .map(|ts| now - *ts <= Duration::seconds(NODE_OFFLINE_SECS))
                .unwrap_or(true);

            let mut occupied: BTreeMap<&str, Vec<&Lease>> = BTreeMap::new();
            for l in &active_leases {
                if l.node == res.node && l.kind == res.kind {
                    for rid in &l.resource_ids {
                        occupied.entry(rid.as_str()).or_default().push(l);
                    }
                }
            }
            let node_res_map: BTreeMap<&str, &Resource> = all_resources
                .iter()
                .filter(|r| r.node == res.node)
                .map(|r| (r.resource_id.as_str(), r))
                .collect();

            // 仅允许抢占 SPOT，绝不强杀正在运行的 NORMAL / HIGH 租约
            let can_preempt =
                |holder: &Lease| holder.priority == Priority::Spot && holder.status.allows_new_open();

            let mut can_activate_now = node_online;
            let mut to_preempt = BTreeSet::new();
            if can_activate_now {
                for rid in &res.resource_ids {
                    let Some(resource) = node_res_map.get(rid.as_str()).copied() else {
                        can_activate_now = false;
                        break;
                    };
                    let holders: Vec<Lease> = occupied
                        .get(rid.as_str())
                        .map(|v| v.iter().map(|l| (*l).clone()).collect())
                        .unwrap_or_default();
                    match evaluate_resource_fit(
                        resource,
                        &holders,
                        &req_params,
                        true,
                        &can_preempt,
                    ) {
                        Ok(pids) => {
                            for pid in pids {
                                to_preempt.insert(pid);
                            }
                        }
                        Err(_) => {
                            can_activate_now = false;
                            break;
                        }
                    }
                }
            }

            let nanos = now.timestamp_nanos_opt().unwrap_or(0);
            let base_id = format!("ls_{nanos}");
            let mut lease_id = base_id.clone();
            let mut suffix = 1;
            while self.get_lease(&lease_id)?.is_some() {
                lease_id = format!("{base_id}_{suffix}");
                suffix += 1;
            }

            if can_activate_now {
                for pid in &to_preempt {
                    let spot_grace_secs = active_leases
                        .iter()
                        .find(|l| l.lease_id == *pid)
                        .map(|l| {
                            self.effective_policy_for_username_at(&l.platform_user, now)
                                .spot_grace_period_secs
                        })
                        .unwrap_or(DEFAULT_SPOT_PREEMPT_GRACE_SECS);
                    let preempt_grace_end = now + Duration::seconds(spot_grace_secs);
                    tx.execute(
                        "UPDATE leases SET status = 'PREEMPTED', grace_ends_at = ?2 WHERE lease_id = ?1",
                        params![pid, preempt_grace_end.to_rfc3339()],
                    )?;
                }

                let expires_at = res.end_at;
                let owner_policy = self.effective_policy_for_username_at(&res.platform_user, now);
                let grace_ends_at =
                    expires_at + Duration::seconds(owner_policy.grace_secs_for(Priority::High));
                let lease = Lease {
                    lease_id: lease_id.clone(),
                    platform_user: res.platform_user.clone(),
                    node: res.node.clone(),
                    kind: res.kind.clone(),
                    resource_ids: res.resource_ids.clone(),
                    priority: Priority::High,
                    share_mode: res.share_mode,
                    vram_gb: res.vram_gb,
                    status: LeaseStatus::Active,
                    task_name: res.task_name.clone(),
                    created_at: now,
                    expires_at,
                    grace_ends_at,
                };
                tx.execute(
                    r#"
                    INSERT INTO leases (
                        lease_id, idempotency_key, platform_user, node, kind, resource_ids_json,
                        priority, status, task_name, created_at, expires_at, grace_ends_at,
                        share_mode, vram_gb, initial_duration_secs
                    ) VALUES (?1, NULL, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                    "#,
                    params![
                        lease.lease_id,
                        lease.platform_user,
                        lease.node,
                        lease.kind,
                        serde_json::to_string(&lease.resource_ids)?,
                        lease.priority.as_i64(),
                        lease.status.as_str(),
                        lease.task_name,
                        lease.created_at.to_rfc3339(),
                        lease.expires_at.to_rfc3339(),
                        lease.grace_ends_at.to_rfc3339(),
                        lease.share_mode.as_str(),
                        lease.vram_gb.map(i64::from),
                        remaining_secs,
                    ],
                )?;
                tx.execute(
                    "UPDATE reservations SET status = 'ACTIVATED', lease_id = ?2 WHERE reservation_id = ?1 AND status = 'SCHEDULED'",
                    params![res.reservation_id, lease.lease_id],
                )?;
                tx.commit()?;
                transitioned.push(lease);
            } else {
                // 目标卡被他人 NORMAL/HIGH 拖堂占用：绝不强杀，自动转为 HIGH 队首排队，TTL 覆盖至 end_at
                let queue_params_json = serde_json::to_string(&req_params)?;
                let queued_lease = Lease {
                    lease_id: lease_id.clone(),
                    platform_user: res.platform_user.clone(),
                    node: res.node.clone(),
                    kind: res.kind.clone(),
                    resource_ids: res.resource_ids.clone(),
                    priority: Priority::High,
                    share_mode: res.share_mode,
                    vram_gb: res.vram_gb,
                    status: LeaseStatus::Queued,
                    task_name: res.task_name.clone(),
                    created_at: now,
                    expires_at: res.end_at,
                    grace_ends_at: res.end_at,
                };
                tx.execute(
                    r#"
                    INSERT INTO leases (
                        lease_id, idempotency_key, platform_user, node, kind, resource_ids_json,
                        priority, status, task_name, created_at, expires_at, grace_ends_at,
                        share_mode, vram_gb, queue_params_json
                    ) VALUES (?1, NULL, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                    "#,
                    params![
                        queued_lease.lease_id,
                        queued_lease.platform_user,
                        queued_lease.node,
                        queued_lease.kind,
                        serde_json::to_string(&queued_lease.resource_ids)?,
                        queued_lease.priority.as_i64(),
                        queued_lease.status.as_str(),
                        queued_lease.task_name,
                        queued_lease.created_at.to_rfc3339(),
                        queued_lease.expires_at.to_rfc3339(),
                        queued_lease.grace_ends_at.to_rfc3339(),
                        queued_lease.share_mode.as_str(),
                        queued_lease.vram_gb.map(i64::from),
                        queue_params_json,
                    ],
                )?;
                tx.execute(
                    "UPDATE reservations SET status = 'QUEUED', lease_id = ?2 WHERE reservation_id = ?1 AND status = 'SCHEDULED'",
                    params![res.reservation_id, queued_lease.lease_id],
                )?;
                let _ = self.trigger_grace_for_soft_overrun_holders(
                    &tx,
                    &req_params,
                    &all_resources,
                    &heartbeats,
                    now,
                );
                tx.commit()?;
                transitioned.push(queued_lease);
            }
        }
        Ok(transitioned)
    }

    /// 防爽约（No-show）安全自动回收：
    /// 仅当节点在线且实机遥测存在（mem_total_mib > 0）并确认预约激活租约已超过 IDLE_LEASE_THRESHOLD_SECS（30 分钟）
    /// 且所有预约卡均为 0 显存（mem_used_mib == 0）且 0 计算进程时，才自动释放并标明原因；
    /// 若节点离线或缺少实时遥测上下文，则跳过自动回收（仅在 overview 复用空转高亮），避免误杀。
    fn release_no_show_reservations(&self, now: DateTime<Utc>) -> Result<Vec<Lease>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT reservation_id, platform_user, node, kind, resource_ids_json,
                   share_mode, vram_gb, start_at, end_at, task_name, reason,
                   status, lease_id, created_at
            FROM reservations
            WHERE status = 'ACTIVATED' AND lease_id IS NOT NULL
            "#,
        )?;
        let activated: Vec<Reservation> = stmt
            .query_map([], row_to_reservation)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if activated.is_empty() {
            return Ok(vec![]);
        }

        let heartbeats = self.list_node_heartbeats()?;
        let telemetry_map = self.list_resource_telemetry()?;
        let mut released = Vec::new();

        for res in activated {
            let Some(ref lease_id) = res.lease_id else {
                continue;
            };
            let Some(mut lease) = self.get_lease(lease_id)? else {
                continue;
            };
            if !matches!(lease.status, LeaseStatus::Active | LeaseStatus::ExpiringSoon) {
                continue;
            }
            // 一旦预约激活后曾有过任何 GPU 活动（had_gpu_activity == 1），说明用户未爽约，
            // 后续多阶段脚本切换瞬间 0 进程绝不触发 no-show 误杀
            let had_activity: i64 = self
                .conn
                .query_row(
                    "SELECT had_gpu_activity FROM leases WHERE lease_id = ?1",
                    params![lease.lease_id],
                    |r| r.get(0),
                )
                .optional()?
                .unwrap_or(0);
            if had_activity != 0 {
                continue;
            }
            let owner_policy = self.effective_policy_for_username_at(&lease.platform_user, now);
            if owner_policy.reservation_noshow_secs <= 0
                || (now - lease.created_at).num_seconds() < owner_policy.reservation_noshow_secs
            {
                continue;
            }
            let node_online = heartbeats
                .get(&lease.node)
                .map(|ts| now - *ts <= Duration::seconds(NODE_OFFLINE_SECS))
                .unwrap_or(false);
            if !node_online || lease.resource_ids.is_empty() {
                continue;
            }
            let confirmed_idle = lease.resource_ids.iter().all(|rid| {
                telemetry_map
                    .get(&(lease.node.clone(), lease.kind.clone(), rid.clone()))
                    .is_some_and(|tel| {
                        tel.mem_total_mib > 0
                            && tel.processes.is_empty()
                            && tel.mem_used_mib < IDLE_VRAM_THRESHOLD_MIB
                    })
            });
            if !confirmed_idle {
                continue;
            }

            let noshow_mins = (owner_policy.reservation_noshow_secs / 60).max(1);
            let no_show_reason = format!(
                "auto-released: reservation no-show (idle >= {}m with VRAM < 512 MiB and 0 compute processes)",
                noshow_mins
            );
            let changed = self.conn.execute(
                "UPDATE leases SET status = 'RELEASED', queue_params_json = NULL, renew_reason = ?2 WHERE lease_id = ?1 AND status IN ('ACTIVE', 'EXPIRING_SOON')",
                params![lease.lease_id, no_show_reason],
            )?;
            if changed > 0 {
                let _ = self.conn.execute(
                    "UPDATE reservations SET status = 'EXPIRED', reason = COALESCE(reason || ' | ', '') || ?2 WHERE reservation_id = ?1",
                    params![res.reservation_id, no_show_reason],
                );
                lease.status = LeaseStatus::Released;
                released.push(lease);
            }
        }
        Ok(released)
    }

    pub fn tick(&self, now: DateTime<Utc>) -> Result<Vec<Lease>> {
        let mut transitioned = Vec::new();

        // 先基于最新在线遥测推进活跃租约的活动/连续空转状态
        self.update_lease_activity_tracking(now)?;

        for mut q in self.list_queued_leases()? {
            if now >= q.expires_at {
                self.conn.execute(
                    "UPDATE leases SET status = 'RELEASED', queue_params_json = NULL WHERE lease_id = ?1 AND status = 'QUEUED'",
                    params![q.lease_id],
                )?;
                let _ = self.conn.execute(
                    "UPDATE reservations SET status = 'EXPIRED' WHERE lease_id = ?1 AND status = 'QUEUED'",
                    params![q.lease_id],
                );
                q.status = LeaseStatus::Released;
                transitioned.push(q);
            }
        }

        let leases = self.list_active_leases()?;
        for mut lease in leases {
            let mut updated_grace_ends_at: Option<DateTime<Utc>> = None;
            let next_status = match lease.status {
                LeaseStatus::Preempted => {
                    if now >= lease.grace_ends_at {
                        Some(LeaseStatus::Released)
                    } else {
                        None
                    }
                }
                LeaseStatus::Active | LeaseStatus::ExpiringSoon => {
                    let warn_secs = effective_warn_secs(lease.created_at, lease.expires_at);
                    let owner_policy = self.effective_policy_for_username_at(&lease.platform_user, now);
                    let owner_grace_secs = owner_policy.grace_secs_for(lease.priority);
                    if owner_policy.allow_soft_overrun
                        && lease.priority != Priority::Spot
                        && now >= lease.expires_at
                    {
                        if owner_policy.soft_overrun_idle_secs > 0
                            && self.is_lease_continuously_idle_for(
                                &lease,
                                now,
                                owner_policy.soft_overrun_idle_secs,
                            )?
                        {
                            // 连续空转满阈值，照常释放，不给僵尸任务续命
                            Some(LeaseStatus::Released)
                        } else if self.matching_waiting_queue_ids(&lease, now)?.is_empty()
                            && !self.has_imminent_other_reservation(&lease, now)?
                        {
                            // 无人排队、无他人即将预约、非空转：保持软超期活跃（expires_at 保持不变），
                            // 同时滚动顺延 grace_ends_at 保证 now < grace_ends_at 恒成立（即使策略配置 grace_period_secs = 0），
                            // 兼容现役老版本 Agent 与 docker-guard 不误杀/误拒
                            let rolling_grace_secs = owner_grace_secs.max(60);
                            let half_grace = Duration::seconds(rolling_grace_secs / 2);
                            let target_grace = now + Duration::seconds(rolling_grace_secs);
                            if lease.status == LeaseStatus::Active {
                                if lease.grace_ends_at < now + half_grace {
                                    updated_grace_ends_at = Some(target_grace);
                                }
                                Some(LeaseStatus::ExpiringSoon)
                            } else {
                                if lease.grace_ends_at < now + half_grace {
                                    self.conn.execute(
                                        "UPDATE leases SET grace_ends_at = ?2 WHERE lease_id = ?1",
                                        params![lease.lease_id, target_grace.to_rfc3339()],
                                    )?;
                                }
                                None
                            }
                        } else {
                            // 有人排队或他人预约临近：立刻进入宽限期以便收尾
                            let fresh_grace = (now + Duration::seconds(owner_grace_secs))
                                .max(lease.grace_ends_at);
                            updated_grace_ends_at = Some(fresh_grace);
                            Some(LeaseStatus::GracePeriod)
                        }
                    } else if now >= lease.grace_ends_at {
                        Some(LeaseStatus::Released)
                    } else if now >= lease.expires_at {
                        Some(LeaseStatus::GracePeriod)
                    } else if lease.expires_at - now <= Duration::seconds(warn_secs)
                        && lease.status == LeaseStatus::Active
                    {
                        Some(LeaseStatus::ExpiringSoon)
                    } else {
                        None
                    }
                }
                LeaseStatus::GracePeriod => {
                    if now >= lease.grace_ends_at {
                        Some(LeaseStatus::Released)
                    } else {
                        None
                    }
                }
                LeaseStatus::Queued | LeaseStatus::Released => None,
            };

            if let Some(new_st) = next_status {
                if let Some(new_grace) = updated_grace_ends_at {
                    self.conn.execute(
                        "UPDATE leases SET status = ?2, grace_ends_at = ?3 WHERE lease_id = ?1",
                        params![lease.lease_id, new_st.as_str(), new_grace.to_rfc3339()],
                    )?;
                    lease.grace_ends_at = new_grace;
                } else {
                    self.conn.execute(
                        "UPDATE leases SET status = ?2 WHERE lease_id = ?1",
                        params![lease.lease_id, new_st.as_str()],
                    )?;
                }
                lease.status = new_st;
                transitioned.push(lease);
            }
        }

        // 防爽约安全自动回收
        let no_show_released = self.release_no_show_reservations(now)?;
        transitioned.extend(no_show_released);

        // 推进到点的 L2 预约（直接激活或转 HIGH 队首，绝不强杀拖堂任务）
        let res_moved = self.process_due_reservations(now)?;
        transitioned.extend(res_moved);

        if !self.list_queued_leases()?.is_empty() {
            let promoted = self.promote_wait_queue(now)?;
            transitioned.extend(promoted);
        }

        Ok(transitioned)
    }
}

fn labels_match(
    have: &BTreeMap<String, String>,
    want: &BTreeMap<String, String>,
) -> bool {
    want.iter().all(|(k, v)| {
        have.get(k)
            .map(|hv| hv.eq_ignore_ascii_case(v))
            .unwrap_or(false)
    })
}

fn pick_topology_aware(candidates: &[&Resource], count: usize) -> Vec<String> {
    let mut by_topo: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for res in candidates {
        by_topo
            .entry(res.topo_group.as_str())
            .or_default()
            .push(res.resource_id.clone());
    }

    if count == 1 {
        let best_group = by_topo
            .values()
            .min_by_key(|ids| ids.len())
            .expect("candidates non-empty");
        return vec![best_group[0].clone()];
    }

    if let Some(group) = by_topo
        .values()
        .filter(|ids| ids.len() >= count)
        .min_by_key(|ids| ids.len())
    {
        return group[..count].to_vec();
    }

    let mut groups: Vec<&Vec<String>> = by_topo.values().collect();
    groups.sort_by(|a, b| b.len().cmp(&a.len()));
    let mut picked = Vec::with_capacity(count);
    for g in groups {
        for id in g {
            picked.push(id.clone());
            if picked.len() == count {
                picked.sort();
                return picked;
            }
        }
    }
    picked
}

fn resource_total_vram_gb(res: &Resource) -> Option<u32> {
    res.labels
        .get("vram_gb")
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|&v| v > 0)
}

fn resource_can_fit_vram(res: &Resource, share_mode: ShareMode, vram_gb: Option<u32>) -> bool {
    if share_mode != ShareMode::Shared {
        return true;
    }
    let Some(req_vram) = vram_gb else {
        return true;
    };
    match resource_total_vram_gb(res) {
        Some(total_vram) => u64::from(req_vram) <= u64::from(total_vram),
        None => true,
    }
}

/// 判定单个资源是否可容纳当前请求（独占互斥 / 共享显存预算与并发名额 / Spot 抢占）。
/// 成功时返回需抢占的 Spot `lease_id` 列表；失败时返回面向用户的可读拒绝原因。
fn evaluate_resource_fit<F>(
    res: &Resource,
    holders: &[Lease],
    req: &RequestParams,
    allow_preempt: bool,
    can_preempt: &F,
) -> std::result::Result<Vec<String>, String>
where
    F: Fn(&Lease) -> bool,
{
    let mut kept: Vec<&Lease> = Vec::new();
    let mut preempt_ids: Vec<String> = Vec::new();

    for holder in holders {
        if allow_preempt && can_preempt(holder) {
            preempt_ids.push(holder.lease_id.clone());
        } else {
            kept.push(holder);
        }
    }

    match req.share_mode {
        ShareMode::Exclusive => {
            if let Some(blocker) = kept.first() {
                return Err(format!(
                    "{}#{} held by {} ({}) until {}",
                    req.kind,
                    res.resource_id,
                    blocker.platform_user,
                    blocker.share_mode.as_str(),
                    blocker.expires_at.to_rfc3339()
                ));
            }
            Ok(preempt_ids)
        }
        ShareMode::Shared => {
            if let Some(blocker) = kept.iter().find(|h| h.share_mode == ShareMode::Exclusive) {
                return Err(format!(
                    "{}#{} held exclusively by {} until {}",
                    req.kind,
                    res.resource_id,
                    blocker.platform_user,
                    blocker.expires_at.to_rfc3339()
                ));
            }
            if let Some(blocker) = kept
                .iter()
                .find(|h| h.priority == Priority::Spot && req.priority > Priority::Spot)
            {
                return Err(format!(
                    "{}#{} currently held by spot lease {}",
                    req.kind, res.resource_id, blocker.lease_id
                ));
            }
            if kept.len() >= DEFAULT_MAX_SHARED_PER_RESOURCE {
                return Err(format!(
                    "{}#{} shared slot limit reached ({}/{})",
                    req.kind,
                    res.resource_id,
                    kept.len(),
                    DEFAULT_MAX_SHARED_PER_RESOURCE
                ));
            }
            if let Some(total_vram) = resource_total_vram_gb(res) {
                let used_vram: u64 = kept
                    .iter()
                    .map(|l| u64::from(l.vram_gb.unwrap_or(0)))
                    .sum();
                let req_vram = u64::from(req.vram_gb.unwrap_or(0));
                let total_u64 = u64::from(total_vram);
                if used_vram >= total_u64 || used_vram.saturating_add(req_vram) > total_u64 {
                    return Err(format!(
                        "{}#{} insufficient shared VRAM (requested {} GB, used {}/{} GB)",
                        req.kind, res.resource_id, req_vram, used_vram, total_vram
                    ));
                }
            }
            Ok(preempt_ids)
        }
    }
}

fn earliest_other_reservation<'a>(
    scheduled: &'a [Reservation],
    node: &str,
    resource_id: &str,
    requester: &str,
    now: DateTime<Utc>,
    window_end: DateTime<Utc>,
) -> Option<&'a Reservation> {
    scheduled
        .iter()
        .filter(|r| {
            r.status == ReservationStatus::Scheduled
                && r.platform_user != requester
                && r.node == node
                && r.end_at > now
                && r.start_at < window_end
                && r.resource_ids.iter().any(|id| id == resource_id)
        })
        .min_by_key(|r| r.start_at)
}

fn row_to_reservation(row: &rusqlite::Row<'_>) -> rusqlite::Result<Reservation> {
    let ids_json: String = row.get(4)?;
    let resource_ids: Vec<String> = serde_json::from_str(&ids_json).unwrap_or_default();
    let share_mode_str: String = row.get(5)?;
    let vram_i64: Option<i64> = row.get(6)?;
    let start_str: String = row.get(7)?;
    let end_str: String = row.get(8)?;
    let status_str: String = row.get(11)?;
    let created_str: String = row.get(13)?;

    Ok(Reservation {
        reservation_id: row.get(0)?,
        platform_user: row.get(1)?,
        node: row.get(2)?,
        kind: row.get(3)?,
        resource_ids,
        share_mode: ShareMode::parse(&share_mode_str).unwrap_or(ShareMode::Exclusive),
        vram_gb: vram_i64.and_then(|v| u32::try_from(v).ok()),
        start_at: DateTime::parse_from_rfc3339(&start_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        end_at: DateTime::parse_from_rfc3339(&end_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        task_name: row.get(9)?,
        reason: row.get(10)?,
        status: ReservationStatus::parse(&status_str).unwrap_or(ReservationStatus::Expired),
        lease_id: row.get(12)?,
        created_at: DateTime::parse_from_rfc3339(&created_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
    })
}

fn row_to_resource(row: &rusqlite::Row<'_>) -> rusqlite::Result<Resource> {
    let labels_json: String = row.get(3)?;
    let labels: BTreeMap<String, String> = serde_json::from_str(&labels_json).unwrap_or_default();
    Ok(Resource {
        node: row.get(0)?,
        kind: row.get(1)?,
        resource_id: row.get(2)?,
        labels,
        topo_group: row.get(4)?,
    })
}

pub(crate) fn row_to_lease(row: &rusqlite::Row<'_>) -> rusqlite::Result<Lease> {
    let ids_json: String = row.get(4)?;
    let resource_ids: Vec<String> = serde_json::from_str(&ids_json).unwrap_or_default();
    let prio_i64: i64 = row.get(5)?;
    let status_str: String = row.get(6)?;
    let created_str: String = row.get(8)?;
    let expires_str: String = row.get(9)?;
    let grace_str: String = row.get(10)?;
    let share_mode_str: String = row.get(11)?;
    let vram_i64: Option<i64> = row.get(12)?;

    Ok(Lease {
        lease_id: row.get(0)?,
        platform_user: row.get(1)?,
        node: row.get(2)?,
        kind: row.get(3)?,
        resource_ids,
        priority: Priority::from_i64(prio_i64),
        share_mode: ShareMode::parse(&share_mode_str).unwrap_or(ShareMode::Exclusive),
        vram_gb: vram_i64.and_then(|v| u32::try_from(v).ok()),
        status: LeaseStatus::parse(&status_str).unwrap_or(LeaseStatus::Released),
        task_name: row.get(7)?,
        created_at: DateTime::parse_from_rfc3339(&created_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        expires_at: DateTime::parse_from_rfc3339(&expires_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        grace_ends_at: DateTime::parse_from_rfc3339(&grace_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seed_4gpu_node(store: &LeaseStore) {
        for (gid, topo) in [("0", "sw0"), ("1", "sw0"), ("2", "sw1"), ("3", "sw1")] {
            let mut labels = BTreeMap::new();
            labels.insert("model".into(), "RTX-PRO-6000".into());
            labels.insert("vram_gb".into(), "96".into());
            store
                .upsert_resource(&Resource {
                    node: "node-a".into(),
                    kind: "gpu".into(),
                    resource_id: gid.into(),
                    labels,
                    topo_group: topo.into(),
                })
                .unwrap();
        }
    }

    #[test]
    fn test_user_token_persistence_and_auth() {
        let store = LeaseStore::open_in_memory().unwrap();
        let now = Utc::now();
        store
            .upsert_user("zhangsan", "sk-lab-secret-123", false, 4, None, now)
            .unwrap();
        let authed = store.auth_by_token("sk-lab-secret-123").unwrap().unwrap();
        assert_eq!(authed.platform_user, "zhangsan");
        assert!(!authed.is_admin);
        assert!(store.auth_by_token("sk-lab-wrong").unwrap().is_none());
    }

    #[test]
    fn test_topology_and_spot_preemption() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        seed_4gpu_node(&store);
        let t0 = Utc::now();

        let mut selector = BTreeMap::new();
        selector.insert("model".into(), "RTX-PRO-6000".into());

        let spot = store
            .request_lease(
                &RequestParams {
                    platform_user: "idle-llm".into(),
                    kind: "gpu".into(),
                    count: 2,
                    duration_secs: 3600,
                    priority: Priority::Spot,
                    task_name: "qwen4-tp2".into(),
                    label_selector: selector,
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: Some("spot-1".into()),
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap();
        assert!(spot.granted);
        let spot_lease = spot.lease.unwrap();
        assert_eq!(spot_lease.resource_ids, vec!["0", "1"]);

        let research = store
            .request_lease(
                &RequestParams {
                    platform_user: "zhangsan".into(),
                    kind: "gpu".into(),
                    count: 3,
                    duration_secs: 7200,
                    priority: Priority::Normal,
                    task_name: "train-3gpu".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: Some("req-zs-1".into()),
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0 + Duration::seconds(10),
            )
            .unwrap();
        assert!(research.granted);
        assert_eq!(
            research.preempted_lease_ids,
            vec![spot_lease.lease_id.clone()]
        );

        let moved = store.tick(t0 + Duration::seconds(16)).unwrap();
        assert!(moved
            .iter()
            .any(|l| l.lease_id == spot_lease.lease_id && l.status == LeaseStatus::Released));
    }

    #[test]
    fn test_expiry_warning_and_grace_period() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        seed_4gpu_node(&store);
        let t0 = Utc::now();

        let res = store
            .request_lease(
                &RequestParams {
                    platform_user: "lisi".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "eval".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap();
        let lid = res.lease.unwrap().lease_id;

        let m1 = store.tick(t0 + Duration::seconds(3600 - 600)).unwrap();
        assert_eq!(m1[0].status, LeaseStatus::ExpiringSoon);

        let m2 = store.tick(t0 + Duration::seconds(3600 + 60)).unwrap();
        assert_eq!(m2[0].status, LeaseStatus::GracePeriod);

        let m3 = store.tick(t0 + Duration::seconds(3600 + 601)).unwrap();
        assert_eq!(m3[0].status, LeaseStatus::Released);
        assert_eq!(
            store.get_lease(&lid).unwrap().unwrap().status,
            LeaseStatus::Released
        );

        // Short 15-minute lease should NOT immediately enter ExpiringSoon; warn window is 1/3 (5m)
        let t1 = t0 + Duration::seconds(5000);
        store.record_node_heartbeat("node-a", t1).unwrap();
        let short = store
            .request_lease(
                &RequestParams {
                    platform_user: "lisi".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 900,
                    priority: Priority::Spot,
                    task_name: "short-spot".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t1,
            )
            .unwrap();
        let short_id = short.lease.unwrap().lease_id;
        assert!(store.tick(t1 + Duration::seconds(60)).unwrap().is_empty());
        assert_eq!(
            store.get_lease(&short_id).unwrap().unwrap().status,
            LeaseStatus::Active
        );
        let warn = store.tick(t1 + Duration::seconds(601)).unwrap();
        assert_eq!(warn.len(), 1);
        assert_eq!(warn[0].status, LeaseStatus::ExpiringSoon);
    }

    #[test]
    fn test_explicit_node_and_resource_id_plus_history() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        seed_4gpu_node(&store);
        let t0 = Utc::now();

        // 精确指定 node-a 的 gpu#2
        let r1 = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "pin-gpu2".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-a".into()),
                    resource_ids: Some(vec!["2".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap();
        assert!(r1.granted);
        let l1 = r1.lease.unwrap();
        assert_eq!(l1.resource_ids, vec!["2"]);

        // 另一人也精确指定 gpu#2 -> 必须明确拒绝，绝不漂移到 gpu#0
        let r2 = store
            .request_lease(
                &RequestParams {
                    platform_user: "lisi".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "want-gpu2".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-a".into()),
                    resource_ids: Some(vec!["2".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0 + Duration::seconds(5),
            )
            .unwrap();
        assert!(!r2.granted);
        assert!(r2.message.contains("held by alice"));

        // 释放后仍可从历史查询到
        store.release_lease(&l1.lease_id).unwrap();
        let hist = store
            .list_lease_history(Some("alice"), Some("node-a"), Some("gpu"), 10)
            .unwrap();
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0].lease_id, l1.lease_id);
        assert_eq!(hist[0].status, LeaseStatus::Released);
    }

    #[test]
    fn test_node_heartbeat_offline_detection_and_overview() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        seed_4gpu_node(&store);
        let t0 = Utc::now();
        store.record_node_heartbeat("node-a", t0).unwrap();

        // 在线时 overview 显示 online=true, 4 张卡均为 FREE
        let ov_online = store.build_node_overviews(Some("gpu"), t0 + Duration::seconds(5)).unwrap();
        assert_eq!(ov_online.len(), 1);
        assert!(ov_online[0].online);
        assert_eq!(ov_online[0].resources[0].availability, ResourceAvailability::Free);

        // 超过 30 秒无心跳 -> 判定为 OFFLINE，且指定申请被明确拒绝
        let later = t0 + Duration::seconds(NODE_OFFLINE_SECS + 5);
        let ov_offline = store.build_node_overviews(Some("gpu"), later).unwrap();
        assert!(!ov_offline[0].online);
        assert_eq!(ov_offline[0].resources[0].availability, ResourceAvailability::Offline);

        let req = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "offline-check".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-a".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                later,
            )
            .unwrap();
        assert!(!req.granted);
        assert!(req.message.contains("OFFLINE"));
    }

    #[test]
    fn test_unsatisfiable_shared_vram_rejected_instead_of_queued_and_does_not_contest_smaller_gpu() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        let t0 = Utc::now();
        for (gid, vram) in [("0", "24"), ("1", "96")] {
            store
                .upsert_resource(&Resource {
                    node: "node-mix".into(),
                    kind: "gpu".into(),
                    resource_id: gid.into(),
                    labels: BTreeMap::from([("vram_gb".into(), vram.into())]),
                    topo_group: "sw0".into(),
                })
                .unwrap();
        }
        store.record_node_heartbeat("node-mix", t0).unwrap();

        // 1. Floating shared request exceeding all GPUs' VRAM must return Err instead of entering QUEUED
        let err_floating = store.request_lease(
            &RequestParams {
                platform_user: "bob".into(),
                kind: "gpu".into(),
                count: 1,
                duration_secs: 3600,
                priority: Priority::Normal,
                task_name: "too-big-float".into(),
                label_selector: BTreeMap::new(),
                preferred_node: Some("node-mix".into()),
                resource_ids: None,
                share_mode: ShareMode::Shared,
                vram_gb: Some(120),
                idempotency_key: None,
                wait_if_busy: true,
                queue_ttl_secs: None,
            },
            t0,
        );
        assert!(err_floating.is_err());
        assert!(store.list_queued_leases().unwrap().is_empty());

        // 2. Explicit pin to 24GB gpu#0 with vram_gb=48 must return Err instead of entering QUEUED
        let err_pinned = store.request_lease(
            &RequestParams {
                platform_user: "bob".into(),
                kind: "gpu".into(),
                count: 1,
                duration_secs: 3600,
                priority: Priority::Normal,
                task_name: "too-big-pin".into(),
                label_selector: BTreeMap::new(),
                preferred_node: Some("node-mix".into()),
                resource_ids: Some(vec!["0".into()]),
                share_mode: ShareMode::Shared,
                vram_gb: Some(48),
                idempotency_key: None,
                wait_if_busy: true,
                queue_ttl_secs: None,
            },
            t0,
        );
        assert!(err_pinned.is_err());
        assert!(store.list_queued_leases().unwrap().is_empty());

        // 3. Alice holds 24GB gpu#0, Charlie holds 96GB gpu#1.
        //    Bob queues for floating shared 48GB -> valid (fits gpu#1), must NOT contest Alice's 24GB lease!
        let alice = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "alice-24g".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-mix".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        let charlie = store
            .request_lease(
                &RequestParams {
                    platform_user: "charlie".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "charlie-96g".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-mix".into()),
                    resource_ids: Some(vec!["1".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        let bob_q = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "bob-48g".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-mix".into()),
                    resource_ids: None,
                    share_mode: ShareMode::Shared,
                    vram_gb: Some(48),
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: None,
                },
                t0 + Duration::seconds(5),
            )
            .unwrap();
        assert!(bob_q.queued);
        let bob_id = bob_q.lease.unwrap().lease_id;

        assert!(
            store
                .matching_waiting_queue_ids(&alice, t0 + Duration::seconds(10))
                .unwrap()
                .is_empty(),
            "48GB queued shared request must not contest 24GB GPU lease"
        );
        assert_eq!(
            store
                .matching_waiting_queue_ids(&charlie, t0 + Duration::seconds(10))
                .unwrap(),
            vec![bob_id]
        );
    }

    #[test]
    fn test_queue_promotion_resets_created_at_for_warn_and_idle_detection() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        let t0 = Utc::now();
        store
            .upsert_resource(&Resource {
                node: "node-a".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: BTreeMap::from([("vram_gb".into(), "48".into())]),
                topo_group: "sw0".into(),
            })
            .unwrap();
        store.record_node_heartbeat("node-a", t0).unwrap();

        let alice = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "alice-job".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-a".into()),
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        // Bob queues for a short 15-minute (900s) lease at t0 + 10s
        let bob_q = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 900,
                    priority: Priority::Normal,
                    task_name: "bob-short".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-a".into()),
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: Some(7200),
                },
                t0 + Duration::seconds(10),
            )
            .unwrap();
        assert!(bob_q.queued);
        let bob_id = bob_q.lease.unwrap().lease_id;

        // 1 hour later, Alice releases and Bob is promoted
        let t_promote = t0 + Duration::seconds(3600);
        store.record_node_heartbeat("node-a", t_promote).unwrap();
        let (released, promoted) = store
            .release_lease_and_promote(&alice.lease_id, t_promote)
            .unwrap();
        assert!(released);
        assert_eq!(promoted.len(), 1);
        assert_eq!(promoted[0].lease_id, bob_id);
        assert_eq!(promoted[0].created_at, t_promote);
        assert_eq!(promoted[0].expires_at, t_promote + Duration::seconds(900));

        // 60s after promotion: effective_warn_secs is min(900, 900/3) = 300s, so must stay ACTIVE
        let t_check = t_promote + Duration::seconds(60);
        store.record_node_heartbeat("node-a", t_check).unwrap();
        assert!(store.tick(t_check).unwrap().is_empty());
        assert_eq!(
            store.get_lease(&bob_id).unwrap().unwrap().status,
            LeaseStatus::Active
        );

        // With 0 procs & 0 VRAM telemetry 60s after promotion, must NOT be flagged as idle (< 30m)
        store
            .update_resource_telemetry(
                "node-a",
                "gpu",
                "0",
                Some(&ResourceTelemetry {
                    gpu_util_pct: 0,
                    mem_used_mib: 0,
                    mem_total_mib: 49152,
                    processes: vec![],
                    ..Default::default()
                }),
            )
            .unwrap();
        let nodes = store.build_node_overviews(Some("gpu"), t_check).unwrap();
        let active = store.list_active_leases().unwrap();
        assert!(LeaseStore::find_idle_lease_ids(&nodes, &active, t_check).is_empty());
    }

    #[test]
    fn test_queued_request_metadata_position_and_estimated_available_at() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        let t0 = DateTime::parse_from_rfc3339("2026-12-08T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        for (node, model) in [
            ("node-a", "RTX PRO 6000"),
            ("node-b", "RTX 5060 Ti"),
            ("node-c", "RTX 4090"),
        ] {
            store
                .upsert_resource(&Resource {
                    node: node.into(),
                    kind: "gpu".into(),
                    resource_id: "0".into(),
                    labels: BTreeMap::from([("model".into(), model.into())]),
                    topo_group: "sw0".into(),
                })
                .unwrap();
            store.record_node_heartbeat(node, t0).unwrap();
        }

        // Alice holds node-a for 2h, Bob holds node-b for 1h, node-c has unregistered process only
        let alice = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 7200,
                    priority: Priority::Normal,
                    task_name: "a-job".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-a".into()),
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap();
        assert!(alice.granted);
        let alice_exp = alice.lease.unwrap().expires_at;

        let bob = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "b-job".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-b".into()),
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap();
        assert!(bob.granted);
        let bob_exp = bob.lease.unwrap().expires_at;

        store
            .update_resource_telemetry(
                "node-c",
                "gpu",
                "0",
                Some(&ResourceTelemetry {
                    gpu_util_pct: 95,
                    mem_used_mib: 12000,
                    mem_total_mib: 24576,
                    processes: vec![crate::model::ResourceProcessView {
                        pid: 4242,
                        user: Some("rogue".into()),
                        used_mem_mib: 12000,
                        process_name: "python".into(),
                    }],
                    ..Default::default()
                }),
            )
            .unwrap();

        // Charlie queues for RTX PRO 6000 -> position 1, estimated_available_at = alice_exp
        let charlie = store
            .request_lease(
                &RequestParams {
                    platform_user: "charlie".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "c-wait".into(),
                    label_selector: BTreeMap::from([("model".into(), "RTX PRO 6000".into())]),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: Some(6 * 3600),
                },
                t0 + Duration::seconds(1),
            )
            .unwrap();
        assert!(charlie.queued);
        assert_eq!(charlie.queue_position, Some(1));
        assert_eq!(charlie.estimated_available_at, Some(alice_exp));
        assert!(!charlie.next_actions[0].contains("Poll resource_overview"));
        assert!(charlie.next_actions[0].contains("curl -sSN"));

        // Dave queues for RTX 5060 Ti -> disjoint pool, position 1, estimated_available_at = bob_exp
        let dave = store
            .request_lease(
                &RequestParams {
                    platform_user: "dave".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "d-wait".into(),
                    label_selector: BTreeMap::from([("model".into(), "RTX 5060 Ti".into())]),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: Some(6 * 3600),
                },
                t0 + Duration::seconds(2),
            )
            .unwrap();
        assert!(dave.queued);
        assert_eq!(dave.queue_position, Some(1));
        assert_eq!(dave.estimated_available_at, Some(bob_exp));

        // Eve queues for RTX PRO 6000 (with idempotency key) -> position 2 behind Charlie
        let eve_params = RequestParams {
            platform_user: "eve".into(),
            kind: "gpu".into(),
            count: 1,
            duration_secs: 3600,
            priority: Priority::Normal,
            task_name: "e-wait".into(),
            label_selector: BTreeMap::from([("model".into(), "RTX PRO 6000".into())]),
            preferred_node: None,
            resource_ids: None,
            share_mode: ShareMode::Exclusive,
            vram_gb: None,
            idempotency_key: Some("eve-q-1".into()),
            wait_if_busy: true,
            queue_ttl_secs: Some(6 * 3600),
        };
        let eve = store
            .request_lease(&eve_params, t0 + Duration::seconds(3))
            .unwrap();
        assert!(eve.queued);
        assert_eq!(eve.queue_position, Some(2));
        assert_eq!(eve.estimated_available_at, Some(alice_exp));

        // Idempotent replay of Eve preserves live queue metadata
        let eve_replay = store
            .request_lease(&eve_params, t0 + Duration::seconds(4))
            .unwrap();
        assert!(eve_replay.queued);
        assert_eq!(eve_replay.queue_position, Some(2));
        assert_eq!(eve_replay.estimated_available_at, Some(alice_exp));

        // Frank queues floating (any GPU) -> overlaps Charlie, Dave, Eve -> position 4, earliest = bob_exp
        let frank = store
            .request_lease(
                &RequestParams {
                    platform_user: "frank".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "f-wait".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: Some(6 * 3600),
                },
                t0 + Duration::seconds(5),
            )
            .unwrap();
        assert!(frank.queued);
        assert_eq!(frank.queue_position, Some(4));
        assert_eq!(frank.estimated_available_at, Some(bob_exp));

        // Grace queues for RTX 4090 (node-c, blocked only by UNREGISTERED_BUSY) -> no active holder -> estimated_available_at omitted
        let grace = store
            .request_lease(
                &RequestParams {
                    platform_user: "grace".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "g-wait".into(),
                    label_selector: BTreeMap::from([("model".into(), "RTX 4090".into())]),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: Some(6 * 3600),
                },
                t0 + Duration::seconds(6),
            )
            .unwrap();
        assert!(grace.queued);
        assert_eq!(grace.queue_position, Some(2)); // behind floating Frank
        assert_eq!(grace.estimated_available_at, None);
        let grace_json = serde_json::to_value(&grace).unwrap();
        assert!(grace_json.get("estimated_available_at").is_none());
    }

    #[test]
    fn queue_ttl_default_24h_max_168h_and_extension_not_clamped_at_26h() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        let t0 = Utc::now();
        store.record_node_heartbeat("n1", t0).unwrap();
        store
            .upsert_resource(&Resource {
                node: "n1".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: BTreeMap::new(),
                topo_group: "sw0".into(),
            })
            .unwrap();

        // Alice holds a 24h lease (dynamic contested budget = 6h)
        let alice = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 24 * 3600,
                    priority: Priority::Normal,
                    task_name: "long-train".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        // Bob queues with default queue_ttl_secs -> 24h
        let bob = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 2 * 3600,
                    priority: Priority::Normal,
                    task_name: "bob-wait".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        assert_eq!(bob.expires_at, t0 + Duration::seconds(24 * 3600));

        // Charlie queues with 168h (7d) TTL, Dave requests 200h (clamped to 168h)
        let charlie = store
            .request_lease(
                &RequestParams {
                    platform_user: "charlie".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 2 * 3600,
                    priority: Priority::Normal,
                    task_name: "charlie-wait".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: Some(168 * 3600),
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        assert_eq!(charlie.expires_at, t0 + Duration::seconds(168 * 3600));

        let dave = store
            .request_lease(
                &RequestParams {
                    platform_user: "dave".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 2 * 3600,
                    priority: Priority::Normal,
                    task_name: "dave-wait".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: Some(200 * 3600),
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        assert_eq!(dave.expires_at, t0 + Duration::seconds(168 * 3600));

        // Alice renews +4h under contention -> Bob extended to 28h (not clamped at 26h!),
        // Charlie & Dave extended to 172h (168h + 4h)
        let r1 = store
            .renew_lease_detailed(&alice.lease_id, 4 * 3600, Some("converging"), t0)
            .unwrap();
        assert_eq!(r1.extended_waiters, Some(3));
        assert_eq!(
            store.get_lease(&bob.lease_id).unwrap().unwrap().expires_at,
            t0 + Duration::seconds(28 * 3600)
        );
        assert_eq!(
            store
                .get_lease(&charlie.lease_id)
                .unwrap()
                .unwrap()
                .expires_at,
            t0 + Duration::seconds(172 * 3600)
        );
    }

    #[test]
    fn contested_renew_budget_floor_2h_and_25_percent_fixed_baseline() {
        assert_eq!(contested_renew_budget_secs(0), 2 * 3600);
        assert_eq!(contested_renew_budget_secs(2 * 3600), 2 * 3600);
        assert_eq!(contested_renew_budget_secs(8 * 3600), 2 * 3600);
        assert_eq!(contested_renew_budget_secs(24 * 3600), 6 * 3600);
        assert_eq!(contested_renew_budget_secs(168 * 3600), 42 * 3600);

        let mut store = LeaseStore::open_in_memory().unwrap();
        let t0 = Utc::now();
        store.record_node_heartbeat("n1", t0).unwrap();
        for rid in ["0", "1"] {
            store
                .upsert_resource(&Resource {
                    node: "n1".into(),
                    kind: "gpu".into(),
                    resource_id: rid.into(),
                    labels: BTreeMap::new(),
                    topo_group: "sw0".into(),
                })
                .unwrap();
        }

        // Case 1: Short lease (2h) keeps 2h floor
        let short_lease = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 2 * 3600,
                    priority: Priority::Normal,
                    task_name: "short".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        let _waiter0 = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 24 * 3600,
                    priority: Priority::Normal,
                    task_name: "wait-0".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        assert!(store.can_renew_lease(&short_lease, t0).unwrap());
        let short_r = store
            .renew_lease_detailed(&short_lease.lease_id, 2 * 3600, None, t0)
            .unwrap();
        assert_eq!(short_r.contested_renew_remaining_hours, Some(0.0));
        assert!(!store.can_renew_lease(&short_r.lease, t0).unwrap());
        assert!(store
            .renew_lease_detailed(&short_lease.lease_id, 3600, None, t0)
            .is_err());

        // Release short_lease -> Bob's 24h queued lease promotes and records initial_duration_secs = 24h
        let t1 = t0 + Duration::seconds(60);
        store.record_node_heartbeat("n1", t1).unwrap();
        let (released, promoted) = store
            .release_lease_and_promote(&short_lease.lease_id, t1)
            .unwrap();
        assert!(released);
        assert_eq!(promoted.len(), 1);
        let bob_promoted = &promoted[0];
        let _waiter_after_bob = store
            .request_lease(
                &RequestParams {
                    platform_user: "charlie".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 2 * 3600,
                    priority: Priority::Normal,
                    task_name: "wait-bob".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: None,
                },
                t1,
            )
            .unwrap();
        let bob_r = store
            .renew_lease_detailed(&bob_promoted.lease_id, 6 * 3600, None, t1)
            .unwrap();
        assert_eq!(bob_r.contested_renew_used_hours, Some(6.0));
        assert_eq!(bob_r.contested_renew_remaining_hours, Some(0.0));
        assert!(store
            .renew_lease_detailed(&bob_promoted.lease_id, 3600, None, t1)
            .is_err());

        // Case 2: Long lease (24h) uncontested renewal does NOT snowball the 25% baseline
        let long_lease = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 24 * 3600,
                    priority: Priority::Normal,
                    task_name: "long".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["1".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        // Uncontested renew +16h (total expiry now 40h from created_at, but initial_duration_secs stays 24h)
        store
            .renew_lease_detailed(&long_lease.lease_id, 16 * 3600, None, t0)
            .unwrap();

        // Now Dave queues behind Alice on GPU 1
        let dave_waiter = store
            .request_lease(
                &RequestParams {
                    platform_user: "dave".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 2 * 3600,
                    priority: Priority::Normal,
                    task_name: "wait-1".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["1".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        // Contested renew +3h then +3h = 6h total (baseline fixed at 24h, NOT 40h)
        let l1 = store
            .renew_lease_detailed(&long_lease.lease_id, 3 * 3600, None, t0)
            .unwrap();
        assert_eq!(l1.contested_renew_used_hours, Some(3.0));
        assert_eq!(l1.contested_renew_remaining_hours, Some(3.0));
        assert!(store.can_renew_lease(&l1.lease, t0).unwrap());

        let l2 = store
            .renew_lease_detailed(&long_lease.lease_id, 3 * 3600, None, t0)
            .unwrap();
        assert_eq!(l2.contested_renew_used_hours, Some(6.0));
        assert_eq!(l2.contested_renew_remaining_hours, Some(0.0));
        assert!(!store.can_renew_lease(&l2.lease, t0).unwrap());

        // MCP renew beyond 6h is rejected
        let err = store
            .renew_lease_detailed(&long_lease.lease_id, 3600, None, t0)
            .unwrap_err()
            .to_string();
        assert!(err.contains("contested finishing budget is exceeded"));
        assert!(err.contains("6.00h max"));

        // Human override without reason is rejected; with non-empty reason succeeds & extends waiter
        assert!(store
            .renew_lease_with_options(&long_lease.lease_id, 2 * 3600, Some("  "), true, t0)
            .is_err());
        let override_res = store
            .renew_lease_with_options(
                &long_lease.lease_id,
                2 * 3600,
                Some("last checkpoint"),
                true,
                t0,
            )
            .unwrap();
        assert_eq!(override_res.contested_renew_used_hours, Some(8.0));
        assert_eq!(override_res.extended_waiters, Some(1));
        assert_eq!(
            store
                .get_lease(&dave_waiter.lease_id)
                .unwrap()
                .unwrap()
                .expires_at,
            t0 + Duration::seconds((24 + 3 + 3 + 2) * 3600)
        );
    }

    #[test]
    fn legacy_row_without_initial_duration_falls_back_to_expires_minus_created() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        let t0 = Utc::now();
        store.record_node_heartbeat("n1", t0).unwrap();
        store
            .upsert_resource(&Resource {
                node: "n1".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: BTreeMap::new(),
                topo_group: "sw0".into(),
            })
            .unwrap();

        let lease = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 24 * 3600,
                    priority: Priority::Normal,
                    task_name: "legacy".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        // Simulate legacy DB row where initial_duration_secs = 0
        store
            .conn
            .execute(
                "UPDATE leases SET initial_duration_secs = 0 WHERE lease_id = ?1",
                params![lease.lease_id],
            )
            .unwrap();

        let _waiter = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 2 * 3600,
                    priority: Priority::Normal,
                    task_name: "wait".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("n1".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap();

        // Fallback baseline = 24h -> budget = 6h
        let res = store
            .renew_lease_detailed(&lease.lease_id, 5 * 3600, None, t0)
            .unwrap();
        assert_eq!(res.contested_renew_used_hours, Some(5.0));
        assert_eq!(res.contested_renew_remaining_hours, Some(1.0));
    }

    #[test]
    fn test_soft_overrun_grace_scoped_to_matching_candidates() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        store.set_soft_overrun_when_uncontested(true);
        let t0 = Utc::now();
        for user in ["alice", "bob", "charlie", "dave"] {
            store
                .upsert_user(user, &format!("tok-{user}"), false, 4, None, t0)
                .unwrap();
        }
        store
            .upsert_resource(&Resource {
                node: "node-small".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: BTreeMap::from([
                    ("model".into(), "RTX-4090".into()),
                    ("vram_gb".into(), "24".into()),
                ]),
                topo_group: "sw0".into(),
            })
            .unwrap();
        for rid in ["0", "1"] {
            store
                .upsert_resource(&Resource {
                    node: "node-big".into(),
                    kind: "gpu".into(),
                    resource_id: rid.into(),
                    labels: BTreeMap::from([
                        ("model".into(), "RTX-PRO-6000".into()),
                        ("vram_gb".into(), "96".into()),
                    ]),
                    topo_group: "sw0".into(),
                })
                .unwrap();
        }
        store.record_node_heartbeat("node-small", t0).unwrap();
        store.record_node_heartbeat("node-big", t0).unwrap();

        let alice = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "alice-small".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-small".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        let charlie = store
            .request_lease(
                &RequestParams {
                    platform_user: "charlie".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "charlie-big".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-big".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        let _dave = store
            .request_lease(
                &RequestParams {
                    platform_user: "dave".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 7200,
                    priority: Priority::Normal,
                    task_name: "dave-big".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-big".into()),
                    resource_ids: Some(vec!["1".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        // Advance past expires_at so Alice and Charlie are in soft-overrun (uncontested)
        let t1 = t0 + Duration::minutes(65);
        store.record_node_heartbeat("node-small", t1).unwrap();
        store.record_node_heartbeat("node-big", t1).unwrap();
        store.tick(t1).unwrap();
        assert_eq!(
            store.get_lease(&alice.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon
        );
        assert_eq!(
            store.get_lease(&charlie.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon
        );

        // 1. Mismatched label_selector must NOT evict anyone
        let out_label = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "want-h100".into(),
                    label_selector: BTreeMap::from([("model".into(), "H100".into())]),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t1 + Duration::seconds(1),
            )
            .unwrap();
        assert!(!out_label.granted);
        assert!(!out_label.soft_overrun_grace_triggered);
        assert_eq!(
            store.get_lease(&alice.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon
        );
        assert_eq!(
            store.get_lease(&charlie.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon
        );

        // 2. count=2 must NOT evict 1-GPU node-small (Alice), but MUST evict 2-GPU node-big (Charlie)
        let out_count2 = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 2,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "want-2gpu".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t1 + Duration::seconds(2),
            )
            .unwrap();
        assert!(!out_count2.granted);
        assert!(out_count2.soft_overrun_grace_triggered);
        assert_eq!(
            store.get_lease(&alice.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon,
            "1-GPU node must not be evicted by a 2-GPU request"
        );
        assert_eq!(
            store.get_lease(&charlie.lease_id).unwrap().unwrap().status,
            LeaseStatus::GracePeriod,
            "2-GPU node soft-overrun holder must transition to GRACE_PERIOD"
        );

        // 3. Shared vram_gb exceeding 24GB on node-small must NOT evict Alice
        let out_vram = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "want-48g-shared".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-small".into()),
                    resource_ids: None,
                    share_mode: ShareMode::Shared,
                    vram_gb: Some(48),
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t1 + Duration::seconds(3),
            )
            .unwrap();
        assert!(!out_vram.granted);
        assert!(!out_vram.soft_overrun_grace_triggered);
        assert_eq!(
            store.get_lease(&alice.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon
        );

        // 4. Matching label_selector + count=1 MUST evict Alice and set soft_overrun_grace_triggered
        let out_match = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "want-4090".into(),
                    label_selector: BTreeMap::from([("model".into(), "RTX-4090".into())]),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t1 + Duration::seconds(4),
            )
            .unwrap();
        assert!(!out_match.granted);
        assert!(out_match.soft_overrun_grace_triggered);
        assert_eq!(
            store.get_lease(&alice.lease_id).unwrap().unwrap().status,
            LeaseStatus::GracePeriod
        );
    }

    #[test]
    fn test_multi_gpu_queued_request_does_not_contest_smaller_node() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        store.set_soft_overrun_when_uncontested(true);
        let t0 = Utc::now();
        for user in ["alice", "bob", "charlie", "dave"] {
            store
                .upsert_user(user, &format!("tok-{user}"), false, 4, None, t0)
                .unwrap();
        }
        store
            .upsert_resource(&Resource {
                node: "node-1gpu".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: BTreeMap::from([
                    ("model".into(), "A100".into()),
                    ("vram_gb".into(), "80".into()),
                ]),
                topo_group: "sw0".into(),
            })
            .unwrap();
        for rid in ["0", "1"] {
            store
                .upsert_resource(&Resource {
                    node: "node-2gpu".into(),
                    kind: "gpu".into(),
                    resource_id: rid.into(),
                    labels: BTreeMap::from([
                        ("model".into(), "A100".into()),
                        ("vram_gb".into(), "80".into()),
                    ]),
                    topo_group: "sw0".into(),
                })
                .unwrap();
        }
        store.record_node_heartbeat("node-1gpu", t0).unwrap();
        store.record_node_heartbeat("node-2gpu", t0).unwrap();

        let alice = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "alice-1gpu".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-1gpu".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        let charlie = store
            .request_lease(
                &RequestParams {
                    platform_user: "charlie".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "charlie-2gpu-0".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-2gpu".into()),
                    resource_ids: Some(vec!["0".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();
        let _dave = store
            .request_lease(
                &RequestParams {
                    platform_user: "dave".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "dave-2gpu-1".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: Some("node-2gpu".into()),
                    resource_ids: Some(vec!["1".into()]),
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        let bob_q = store
            .request_lease(
                &RequestParams {
                    platform_user: "bob".into(),
                    kind: "gpu".into(),
                    count: 2,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "bob-2gpu-wait".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: true,
                    queue_ttl_secs: None,
                },
                t0 + Duration::seconds(5),
            )
            .unwrap();
        assert!(bob_q.queued);
        let bob_id = bob_q.lease.unwrap().lease_id;

        assert!(
            store
                .matching_waiting_queue_ids(&alice, t0 + Duration::seconds(10))
                .unwrap()
                .is_empty(),
            "2-GPU queued request must not contest 1-GPU node"
        );
        assert_eq!(
            store
                .matching_waiting_queue_ids(&charlie, t0 + Duration::seconds(10))
                .unwrap(),
            vec![bob_id],
            "2-GPU queued request must still contest 2-GPU node"
        );

        // Past expiry: Alice on 1-GPU node stays in soft-overrun (uncontested), while Charlie enters GRACE_PERIOD
        let t1 = t0 + Duration::minutes(65);
        store.record_node_heartbeat("node-1gpu", t1).unwrap();
        store.record_node_heartbeat("node-2gpu", t1).unwrap();
        store.tick(t1).unwrap();
        assert_eq!(
            store.get_lease(&alice.lease_id).unwrap().unwrap().status,
            LeaseStatus::ExpiringSoon
        );
        assert_eq!(
            store.get_lease(&charlie.lease_id).unwrap().unwrap().status,
            LeaseStatus::GracePeriod
        );
    }

    #[test]
    fn list_active_reservations_excludes_activated_with_released_lease() {
        let store = LeaseStore::open_in_memory().unwrap();
        let t0 = Utc::now();
        store
            .upsert_user("alice", "sk-alice", false, 0, None, t0)
            .unwrap();
        store
            .upsert_user("bob", "sk-bob", false, 0, None, t0)
            .unwrap();
        store
            .upsert_resource(&Resource {
                node: "node-a".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: BTreeMap::from([("vram_gb".into(), "24".into())]),
                topo_group: "sw0".into(),
            })
            .unwrap();
        store.record_node_heartbeat("node-a", t0).unwrap();

        let start = t0 + Duration::minutes(15);
        let end = start + Duration::hours(4);
        let r1 = store
            .create_reservation(
                &CreateReservationParams {
                    platform_user: "alice".into(),
                    node: "node-a".into(),
                    kind: "gpu".into(),
                    resource_ids: vec!["0".into()],
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    start_at: start,
                    end_at: end,
                    task_name: "alice-res".into(),
                    reason: None,
                },
                t0,
            )
            .unwrap();

        // Activate reservation at start
        store.record_node_heartbeat("node-a", start).unwrap();
        store.tick(start).unwrap();
        let active_before = store.list_active_reservations(Some("gpu"), start).unwrap();
        assert_eq!(active_before.len(), 1);
        assert_eq!(active_before[0].reservation_id, r1.reservation_id);
        assert_eq!(active_before[0].status, ReservationStatus::Activated);
        let lease_id = active_before[0].lease_id.clone().unwrap();

        // Alice releases the activated lease early
        let t_rel = start + Duration::minutes(30);
        assert!(store.release_lease(&lease_id).unwrap());

        assert!(
            store
                .list_active_reservations(Some("gpu"), t_rel)
                .unwrap()
                .is_empty(),
            "filtered list_active_reservations must hide ACTIVATED reservation whose lease is RELEASED"
        );
        assert!(
            store
                .list_active_reservations(None, t_rel)
                .unwrap()
                .is_empty(),
            "unfiltered list_active_reservations must hide ACTIVATED reservation whose lease is RELEASED"
        );

        // Bob can reserve the freed window without duplicate ghost reservation in overview
        let r2 = store
            .create_reservation(
                &CreateReservationParams {
                    platform_user: "bob".into(),
                    node: "node-a".into(),
                    kind: "gpu".into(),
                    resource_ids: vec!["0".into()],
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    start_at: t_rel + Duration::minutes(15),
                    end_at: end,
                    task_name: "bob-res".into(),
                    reason: None,
                },
                t_rel,
            )
            .unwrap();
        let active_after = store.list_active_reservations(Some("gpu"), t_rel).unwrap();
        assert_eq!(active_after.len(), 1);
        assert_eq!(active_after[0].reservation_id, r2.reservation_id);
    }

    #[test]
    fn soft_overrun_with_zero_grace_period_keeps_grace_deadline_in_future() {
        let mut store = LeaseStore::open_in_memory().unwrap();
        let policy: crate::policy::PolicyConfig = toml::from_str(
            r#"
[defaults]
grace_period_secs = 0
allow_soft_overrun = true
soft_overrun_idle_secs = 0
"#,
        )
        .unwrap();
        policy.validate().unwrap();
        store.set_policy_config(policy);

        let t0 = Utc::now();
        store
            .upsert_user("alice", "sk-alice", false, 0, None, t0)
            .unwrap();
        store
            .upsert_resource(&Resource {
                node: "node-a".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: BTreeMap::from([("vram_gb".into(), "24".into())]),
                topo_group: "sw0".into(),
            })
            .unwrap();
        store.record_node_heartbeat("node-a", t0).unwrap();

        let lease = store
            .request_lease(
                &RequestParams {
                    platform_user: "alice".into(),
                    kind: "gpu".into(),
                    count: 1,
                    duration_secs: 3600,
                    priority: Priority::Normal,
                    task_name: "zero-grace-soft-overrun".into(),
                    label_selector: BTreeMap::new(),
                    preferred_node: None,
                    resource_ids: None,
                    share_mode: ShareMode::Exclusive,
                    vram_gb: None,
                    idempotency_key: None,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                t0,
            )
            .unwrap()
            .lease
            .unwrap();

        let t1 = t0 + Duration::minutes(65);
        store.record_node_heartbeat("node-a", t1).unwrap();
        store.tick(t1).unwrap();

        let after_first = store.get_lease(&lease.lease_id).unwrap().unwrap();
        assert_eq!(after_first.status, LeaseStatus::ExpiringSoon);
        assert!(
            after_first.grace_ends_at > t1,
            "grace_ends_at ({}) must stay strictly > now ({}) during soft overrun even when grace_period_secs = 0",
            after_first.grace_ends_at,
            t1
        );

        let t2 = t1 + Duration::seconds(45);
        store.record_node_heartbeat("node-a", t2).unwrap();
        store.tick(t2).unwrap();
        let after_second = store.get_lease(&lease.lease_id).unwrap().unwrap();
        assert_eq!(after_second.status, LeaseStatus::ExpiringSoon);
        assert!(
            after_second.grace_ends_at > t2,
            "rolling soft overrun must keep extending grace_ends_at strictly past now"
        );
    }
}

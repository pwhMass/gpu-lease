use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use sha2::{Digest, Sha256};

use crate::model::{
    FeedbackMessage, Lease, LeaseStatus, NodeOverview, Priority, RenewOutcome, RequestOutcome,
    RequestParams, Resource, ResourceAvailability, ResourceStatusView, ResourceTelemetry,
    ShareMode, SharedHolderView, UserRecord,
};

const DEFAULT_WARN_SECS: i64 = 15 * 60;

fn effective_warn_secs(created_at: DateTime<Utc>, expires_at: DateTime<Utc>) -> i64 {
    let total_secs = (expires_at - created_at).num_seconds().max(0);
    DEFAULT_WARN_SECS.min(total_secs / 3)
}
const DEFAULT_NORMAL_GRACE_SECS: i64 = 10 * 60;
const DEFAULT_SPOT_PREEMPT_GRACE_SECS: i64 = 5;
pub const NODE_OFFLINE_SECS: i64 = 30;
pub const DEFAULT_MAX_SHARED_PER_RESOURCE: usize = 4;
pub const MAX_LEASE_DURATION_SECS: i64 = 7 * 24 * 3600;
pub const MAX_LEASE_TOTAL_REMAINING_SECS: i64 = 14 * 24 * 3600;
pub const MAX_TASK_NAME_CHARS: usize = 128;
pub const DEFAULT_QUEUE_TTL_SECS: i64 = 6 * 3600;
pub const MAX_QUEUE_TTL_SECS: i64 = 24 * 3600;
/// 半自觉模式：有其他用户排队等待时，当前持卡人累计最多可额外“收尾加时”的额度（2 小时）
pub const MAX_CONTESTED_RENEW_SECS: i64 = 2 * 3600;
pub const MAX_RENEW_REASON_CHARS: usize = 128;
/// 活跃租约超过 30 分钟且实机显存 < 512 MiB、计算进程为 0 时标记为疑似空转
pub const IDLE_LEASE_THRESHOLD_SECS: i64 = 30 * 60;
pub const IDLE_VRAM_THRESHOLD_MIB: u32 = 512;

pub fn hash_token(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub struct LeaseStore {
    conn: Connection,
}

impl LeaseStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path).context("open sqlite lease db")?;
        let store = Self { conn };
        store.init_schema()?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let store = Self { conn };
        store.init_schema()?;
        Ok(store)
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
                max_concurrent INTEGER NOT NULL DEFAULT 4,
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
                renew_reason         TEXT
            );

            CREATE TABLE IF NOT EXISTS feedback_messages (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                parent_id     INTEGER,
                platform_user TEXT NOT NULL,
                category      TEXT NOT NULL DEFAULT 'suggestion',
                content       TEXT NOT NULL,
                created_at    TEXT NOT NULL
            );
            "#,
        )?;
        self.migrate_leases_schema()?;
        Ok(())
    }

    /// 对已有 SQLite 数据库执行幂等无损迁移（补齐 share_mode / vram_gb / telemetry_json 列）
    fn migrate_leases_schema(&self) -> Result<()> {
        let mut stmt = self.conn.prepare("PRAGMA table_info(leases)")?;
        let cols: BTreeSet<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<std::result::Result<BTreeSet<_>, _>>()?;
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
                        max_concurrent: row.get::<_, i64>(2)?.max(1) as usize,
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

    /// 查询当前排队中的轻量队列条目（按 FIFO 创建顺序）
    pub fn list_queued_leases(&self) -> Result<Vec<Lease>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, platform_user, node, kind, resource_ids_json, priority, status,
                   task_name, created_at, expires_at, grace_ends_at, share_mode, vram_gb
            FROM leases
            WHERE status = 'QUEUED'
            ORDER BY created_at ASC, rowid ASC
            "#,
        )?;
        let rows = stmt.query_map([], row_to_lease)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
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
            ORDER BY created_at ASC, rowid ASC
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
        if !self.has_waiting_queue_for_lease(lease, now)? {
            return Ok(true);
        }
        let contested_secs: i64 = self
            .conn
            .query_row(
                "SELECT contested_renew_secs FROM leases WHERE lease_id = ?1",
                params![lease.lease_id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        Ok(contested_secs < MAX_CONTESTED_RENEW_SECS)
    }

    /// 申请通用资源租约：支持幂等 key、Label 过滤、拓扑亲和分配及高优抢占 Spot
    pub fn request_lease(
        &mut self,
        req: &RequestParams,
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
                });
            }
        }

        let all_resources = self.list_resources(Some(&req.kind))?;
        let active_leases = self.list_active_leases()?;
        let queued_leases = self.list_queued_leases()?;
        let heartbeats = self.list_node_heartbeats()?;
        let quota: Option<i64> = tx.query_row(
            "SELECT max_concurrent FROM users WHERE platform_user = ?1",
            [&req.platform_user],
            |row| row.get(0),
        ).optional()?;
        if let Some(quota) = quota {
            let concurrent = active_leases
                .iter()
                .chain(queued_leases.iter())
                .filter(|lease| lease.platform_user == req.platform_user)
                .count();
            if concurrent >= quota.max(1) as usize {
                return Ok(RequestOutcome {
                    granted: false,
                    queued: false,
                    lease: None,
                    preempted_lease_ids: vec![],
                    message: "Concurrent lease quota reached".into(),
                    next_actions: vec!["Release an existing lease or cancel a queued request".into()],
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
        let telemetry_map = self.list_resource_telemetry()?;
        let has_unregistered_procs = |node: &str, rid: &str, holders: &[Lease]| -> bool {
            holders.is_empty()
                && telemetry_map
                    .get(&(node.to_string(), req.kind.clone(), rid.to_string()))
                    .is_some_and(|t| !t.processes.is_empty())
        };
        let mut unregistered_warnings: Vec<String> = Vec::new();
        let mut chosen: Option<(String, Vec<String>, Vec<String>)> = None;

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
                });
            }
            if !blocked.is_empty() {
                if !req.wait_if_busy {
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
                            "Wait for current lease to expire, set wait_if_busy=true to queue, or pick another free node/GPU".into(),
                        ],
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
            // 跨节点遍历优选：先最小化被抢占 Spot 租约数，再最小化跨拓扑组数，
            // 在 Shared 模式下再优先拼装到已有共享卡以保留整卡给独占任务，最后按节点名字典序稳定决胜
            for allow_preempt in [false, true] {
                let mut best: Option<((usize, usize, usize), String, Vec<String>, Vec<String>)> =
                    None;
                for (node, resources) in &by_node {
                    let mut candidates: Vec<&Resource> = Vec::new();
                    let mut already_shared_ids: BTreeSet<&str> = BTreeSet::new();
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

                    let picked = if req.share_mode == ShareMode::Shared
                        && !already_shared_ids.is_empty()
                    {
                        let shared_cands: Vec<&Resource> = candidates
                            .iter()
                            .copied()
                            .filter(|r| already_shared_ids.contains(r.resource_id.as_str()))
                            .collect();
                        if shared_cands.len() >= req.count {
                            pick_topology_aware(&shared_cands, req.count)
                        } else {
                            let fresh_cands: Vec<&Resource> = candidates
                                .iter()
                                .copied()
                                .filter(|r| !already_shared_ids.contains(r.resource_id.as_str()))
                                .collect();
                            let mut combined: Vec<String> = shared_cands
                                .iter()
                                .map(|r| r.resource_id.clone())
                                .collect();
                            combined.extend(pick_topology_aware(
                                &fresh_cands,
                                req.count - combined.len(),
                            ));
                            combined.sort();
                            combined
                        }
                    } else {
                        pick_topology_aware(&candidates, req.count)
                    };

                    let mut to_preempt = BTreeSet::new();
                    let mut topo_groups_used = BTreeSet::new();
                    let mut fresh_converted = 0usize;
                    for rid in &picked {
                        if let Some(pids) = preempt_by_rid.get(rid.as_str()) {
                            for pid in pids {
                                to_preempt.insert(pid.clone());
                            }
                        }
                        if !already_shared_ids.contains(rid.as_str()) {
                            fresh_converted += 1;
                        }
                        if let Some(res) = resources.iter().find(|r| &r.resource_id == rid) {
                            topo_groups_used.insert(res.topo_group.as_str());
                        }
                    }
                    let score = (to_preempt.len(), topo_groups_used.len(), fresh_converted);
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
            if req.wait_if_busy {
                if req.priority == Priority::Spot {
                    return Ok(RequestOutcome {
                        granted: false,
                        queued: false,
                        lease: None,
                        preempted_lease_ids: vec![],
                        message: "Spot priority requests cannot enter the wait queue".into(),
                        next_actions: vec!["Use priority='normal' with wait_if_busy=true to queue".into()],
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
                let ttl_secs = req
                    .queue_ttl_secs
                    .unwrap_or(DEFAULT_QUEUE_TTL_SECS)
                    .clamp(60, MAX_QUEUE_TTL_SECS);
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
                        share_mode, vram_gb, queue_params_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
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
                    ],
                )?;
                tx.commit()?;
                return Ok(RequestOutcome {
                    granted: false,
                    queued: true,
                    lease: Some(queued_lease.clone()),
                    preempted_lease_ids: vec![],
                    message: format!(
                        "Resources busy; queued in FIFO wait queue (expires at {})",
                        queue_expires_at.to_rfc3339()
                    ),
                    next_actions: vec![
                        "Poll resource_overview() to check when this lease promotes to ACTIVE"
                            .into(),
                        format!(
                            "Call resource_release(lease_id='{}') to cancel queued request",
                            queued_lease.lease_id
                        ),
                    ],
                });
            }
            return Ok(RequestOutcome {
                granted: false,
                queued: false,
                lease: None,
                preempted_lease_ids: vec![],
                message: format!(
                    "No node currently has {} matching '{}' resources available",
                    req.count, req.kind
                ),
                next_actions: vec![
                    "Call resource_overview() to inspect active leases and remaining time".into(),
                    "Set wait_if_busy=true to join the FIFO wait queue, or retry after active leases expire"
                        .into(),
                ],
            });
        };

        let preempt_grace_end = now + Duration::seconds(DEFAULT_SPOT_PREEMPT_GRACE_SECS);
        for pid in &preempted_ids {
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
        let duration = Duration::try_seconds(req.duration_secs.max(60))
            .ok_or_else(|| anyhow!("requested lease duration is out of range"))?;
        let expires_at = now
            .checked_add_signed(duration)
            .ok_or_else(|| anyhow!("requested lease expiry overflows timestamp range"))?;
        let grace_secs = if req.priority == Priority::Spot {
            DEFAULT_SPOT_PREEMPT_GRACE_SECS
        } else {
            DEFAULT_NORMAL_GRACE_SECS
        };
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
                share_mode, vram_gb
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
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
            ],
        )?;
        tx.commit()?;

        let mut next_actions = vec![format!(
            "Optional (on the GPU node): run `gpu-lease-wait --lease-file /run/gpu-leases/$USER.json --lease-id {}` to watch local expiry/preemption events; remote MCP users can simply call `resource_renew` or `resource_release` before expiry",
            lease.lease_id
        )];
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

        Ok(RequestOutcome {
            granted: true,
            queued: false,
            lease: Some(lease),
            preempted_lease_ids: preempted_ids,
            message: "Lease granted".into(),
            next_actions,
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
    /// - 有其他用户排队时，允许最多累计 `MAX_CONTESTED_RENEW_SECS`（2 小时）收尾加时，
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
    /// 允许突破 2 小时自动加时封顶并同步顺延排队者 TTL；MCP 调用固定传 `false`。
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

        let (prev_contested_secs, prev_reason): (i64, Option<String>) = self.conn.query_row(
            "SELECT contested_renew_secs, renew_reason FROM leases WHERE lease_id = ?1",
            params![lease_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;

        let new_contested_secs = if is_contested {
            let remaining = (MAX_CONTESTED_RENEW_SECS - prev_contested_secs).max(0);
            if remaining == 0 || actual_add_secs > remaining {
                if allow_contested_override {
                    if cleaned_reason.is_none() {
                        return Err(anyhow!(
                            "human override beyond 2h contested budget requires a non-empty reason"
                        ));
                    }
                } else {
                    return Err(anyhow!(
                        "cannot renew lease {}: another user is waiting in queue and contested finishing budget is exceeded (used {:.2}h / {:.2}h max, remaining {:.2}h); save checkpoint and call resource_release, or ask the human owner to extend via Web UI with a reason",
                        lease_id,
                        prev_contested_secs as f64 / 3600.0,
                        MAX_CONTESTED_RENEW_SECS as f64 / 3600.0,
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
        let new_expires = base
            .checked_add_signed(add_duration)
            .ok_or_else(|| anyhow!("renewed lease expiry overflows timestamp range"))?;
        let max_allowed_expires = now + Duration::seconds(MAX_LEASE_TOTAL_REMAINING_SECS);
        if new_expires > max_allowed_expires {
            return Err(anyhow!(
                "renewed lease expiry exceeds maximum total horizon ({} hours from now)",
                MAX_LEASE_TOTAL_REMAINING_SECS / 3600
            ));
        }
        let new_grace = new_expires
            .checked_add_signed(lease.grace_ends_at - lease.expires_at)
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
            let max_waiter_exp =
                now + Duration::seconds(MAX_QUEUE_TTL_SECS + MAX_CONTESTED_RENEW_SECS);
            for waiter_id in &competing_waiters {
                if let Some(waiter) = self.get_lease(waiter_id)? {
                    let shifted = waiter
                        .expires_at
                        .checked_add_signed(add_duration)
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
            ((MAX_CONTESTED_RENEW_SECS - new_contested_secs).max(0) as f64) / 3600.0;
        let used_budget_hours = (new_contested_secs as f64) / 3600.0;
        let next_actions = if is_contested {
            vec![format!(
                "{} waiting user(s) had their queue TTL auto-extended; {:.2}h contested finishing budget remaining — please call resource_release(lease_id='{}') as soon as your job finishes",
                competing_waiters.len(),
                remaining_budget_hours,
                lease_id,
            )]
        } else {
            vec![]
        };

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
            }
        }

        let mut stmt = self.conn.prepare(
            r#"
            SELECT lease_id, queue_params_json
            FROM leases
            WHERE status = 'QUEUED'
            ORDER BY created_at ASC, rowid ASC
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
        let all_resources = self.list_resources(Some(&req.kind))?;
        let active_leases = self.list_active_leases()?;
        let heartbeats = self.list_node_heartbeats()?;
        let telemetry_map = self.list_resource_telemetry()?;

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
                let mut best: Option<((usize, usize, usize), String, Vec<String>, Vec<String>)> =
                    None;
                for (node, resources) in &by_node {
                    let mut eligible: Vec<&Resource> = Vec::new();
                    let mut preempt_by_rid: BTreeMap<&str, Vec<String>> = BTreeMap::new();
                    let mut shared_in_use: BTreeSet<&str> = BTreeSet::new();
                    for res in resources {
                        let holders = occupied
                            .get(&(node.clone(), res.resource_id.clone()))
                            .map(Vec::as_slice)
                            .unwrap_or(&[]);
                        if has_unregistered_procs(node, &res.resource_id, holders) {
                            continue;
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
                    let picked = if req.share_mode == ShareMode::Shared && !shared_in_use.is_empty()
                    {
                        let shared_cands: Vec<&Resource> = eligible
                            .iter()
                            .copied()
                            .filter(|r| shared_in_use.contains(r.resource_id.as_str()))
                            .collect();
                        if shared_cands.len() >= req.count {
                            pick_topology_aware(&shared_cands, req.count)
                        } else {
                            let fresh_cands: Vec<&Resource> = eligible
                                .iter()
                                .copied()
                                .filter(|r| !shared_in_use.contains(r.resource_id.as_str()))
                                .collect();
                            let mut combined: Vec<String> = shared_cands
                                .iter()
                                .map(|r| r.resource_id.clone())
                                .collect();
                            combined.extend(pick_topology_aware(
                                &fresh_cands,
                                req.count - combined.len(),
                            ));
                            combined
                        }
                    } else {
                        pick_topology_aware(&eligible, req.count)
                    };
                    let mut to_preempt = BTreeSet::new();
                    let mut topo_groups_used = BTreeSet::new();
                    let mut fresh_converted = 0usize;
                    for rid in &picked {
                        if let Some(pids) = preempt_by_rid.get(rid.as_str()) {
                            for pid in pids {
                                to_preempt.insert(pid.clone());
                            }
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
                    let score = (to_preempt.len(), topo_groups_used.len(), fresh_converted);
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

        let preempt_grace_end = now + Duration::seconds(DEFAULT_SPOT_PREEMPT_GRACE_SECS);
        for pid in &preempted_ids {
            tx.execute(
                "UPDATE leases SET status = 'PREEMPTED', grace_ends_at = ?2 WHERE lease_id = ?1",
                params![pid, preempt_grace_end.to_rfc3339()],
            )?;
        }

        let duration = Duration::try_seconds(req.duration_secs.clamp(60, MAX_LEASE_DURATION_SECS))
            .ok_or_else(|| anyhow!("queued lease duration out of range"))?;
        let expires_at = now + duration;
        let grace_secs = if req.priority == Priority::Spot {
            DEFAULT_SPOT_PREEMPT_GRACE_SECS
        } else {
            DEFAULT_NORMAL_GRACE_SECS
        };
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
                queue_params_json = NULL
            WHERE lease_id = ?1 AND status = 'QUEUED'
            "#,
            params![
                lease_id,
                node,
                serde_json::to_string(&resource_ids)?,
                now.to_rfc3339(),
                expires_at.to_rfc3339(),
                grace_ends_at.to_rfc3339(),
            ],
        )?;
        tx.commit()?;
        if updated == 0 {
            return Ok(None);
        }
        self.get_lease(lease_id)
    }

    pub fn tick(&self, now: DateTime<Utc>) -> Result<Vec<Lease>> {
        let mut transitioned = Vec::new();

        for mut q in self.list_queued_leases()? {
            if now >= q.expires_at {
                self.conn.execute(
                    "UPDATE leases SET status = 'RELEASED', queue_params_json = NULL WHERE lease_id = ?1 AND status = 'QUEUED'",
                    params![q.lease_id],
                )?;
                q.status = LeaseStatus::Released;
                transitioned.push(q);
            }
        }

        let leases = self.list_active_leases()?;
        for mut lease in leases {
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
                    if now >= lease.grace_ends_at {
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
                self.conn.execute(
                    "UPDATE leases SET status = ?2 WHERE lease_id = ?1",
                    params![lease.lease_id, new_st.as_str()],
                )?;
                lease.status = new_st;
                transitioned.push(lease);
            }
        }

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

fn row_to_lease(row: &rusqlite::Row<'_>) -> rusqlite::Result<Lease> {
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
                }),
            )
            .unwrap();
        let nodes = store.build_node_overviews(Some("gpu"), t_check).unwrap();
        let active = store.list_active_leases().unwrap();
        assert!(LeaseStore::find_idle_lease_ids(&nodes, &active, t_check).is_empty());
    }
}

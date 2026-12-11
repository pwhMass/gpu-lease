use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use chrono::{DateTime, Utc};
use rusqlite::params;
use tracing::warn;

use crate::model::{
    AnalyticsRange, EfficiencyGrade, GpuUtilizationRow, HourlyHeatmapBucket, LeaseStatus,
    LeaseTimeseriesPoint, LeaseTimeseriesResponse, LeaseUtilizationRow, Priority,
    ResourceTelemetry, UserUtilizationRow, UtilizationAnalyticsResponse, UtilizationSummary,
    UtilizationTrendPoint,
};
use crate::store::{row_to_lease, LeaseStore, IDLE_VRAM_THRESHOLD_MIB};

/// 有效计算判定阈值：显存 >= 512 MiB 且 GPU 算力利用率 >= 5%
pub const ACTIVE_GPU_UTIL_THRESHOLD_PCT: u32 = 5;
/// 历史遥测采样表保留天数（避免 SQLite 长期无限膨胀）
pub const TELEMETRY_RETENTION_DAYS: i64 = 95;

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn rate_pct(num: u64, den: u64) -> f64 {
    if den == 0 {
        0.0
    } else {
        round1((num as f64) * 100.0 / (den as f64))
    }
}

#[derive(Default, Clone)]
struct SampleAgg {
    samples: u64,
    leased_samples: u64,
    leased_active_compute_samples: u64,
    vram_occupied_samples: u64,
    active_compute_samples: u64,
    vram_held_idle_samples: u64,
    leased_vram_held_idle_samples: u64,
    spot_or_unleased_vram_idle_samples: u64,
    empty_idle_samples: u64,
    sum_gpu_util_pct: u64,
    sum_vram_ratio: f64,
}

impl SampleAgg {
    fn add(
        &mut self,
        mem_used_mib: u32,
        mem_total_mib: u32,
        gpu_util_pct: u32,
        peak_gpu_util_pct: u32,
        peak_mem_util_pct: u32,
        process_count: usize,
        is_leased: bool,
        has_non_spot_lease: bool,
    ) {
        self.samples += 1;
        let vram_occupied = mem_used_mib >= IDLE_VRAM_THRESHOLD_MIB;
        let active_compute = vram_occupied
            && (peak_gpu_util_pct >= ACTIVE_GPU_UTIL_THRESHOLD_PCT
                || peak_mem_util_pct >= ACTIVE_GPU_UTIL_THRESHOLD_PCT);
        let vram_held_idle = vram_occupied && !active_compute;
        let empty_idle = mem_used_mib < IDLE_VRAM_THRESHOLD_MIB && process_count == 0;
        if is_leased {
            self.leased_samples += 1;
            if active_compute {
                self.leased_active_compute_samples += 1;
            }
        }
        if vram_occupied {
            self.vram_occupied_samples += 1;
        }
        if active_compute {
            self.active_compute_samples += 1;
        }
        if vram_held_idle {
            self.vram_held_idle_samples += 1;
            if has_non_spot_lease {
                self.leased_vram_held_idle_samples += 1;
            } else {
                self.spot_or_unleased_vram_idle_samples += 1;
            }
        }
        if empty_idle {
            self.empty_idle_samples += 1;
        }
        self.sum_gpu_util_pct += u64::from(gpu_util_pct);
        if mem_total_mib > 0 {
            self.sum_vram_ratio +=
                (f64::from(mem_used_mib) / f64::from(mem_total_mib)).clamp(0.0, 1.0);
        }
    }

    fn leased_rate_pct(&self) -> f64 {
        rate_pct(self.leased_samples, self.samples)
    }

    fn vram_occupied_rate_pct(&self) -> f64 {
        rate_pct(self.vram_occupied_samples, self.samples)
    }

    fn active_compute_rate_pct(&self) -> f64 {
        rate_pct(self.active_compute_samples, self.samples)
    }

    fn vram_held_idle_rate_pct(&self) -> f64 {
        rate_pct(self.vram_held_idle_samples, self.samples)
    }

    fn leased_vram_held_idle_rate_pct(&self) -> f64 {
        rate_pct(self.leased_vram_held_idle_samples, self.samples)
    }

    fn spot_or_unleased_vram_idle_rate_pct(&self) -> f64 {
        rate_pct(self.spot_or_unleased_vram_idle_samples, self.samples)
    }

    fn empty_idle_rate_pct(&self) -> f64 {
        rate_pct(self.empty_idle_samples, self.samples)
    }

    fn leased_waste_rate_pct(&self) -> f64 {
        if self.leased_samples == 0 {
            0.0
        } else {
            let waste = self
                .leased_samples
                .saturating_sub(self.leased_active_compute_samples);
            rate_pct(waste, self.leased_samples)
        }
    }

    fn avg_gpu_util_pct(&self) -> f64 {
        if self.samples == 0 {
            0.0
        } else {
            round1((self.sum_gpu_util_pct as f64) / (self.samples as f64))
        }
    }

    fn avg_vram_util_pct(&self) -> f64 {
        if self.samples == 0 {
            0.0
        } else {
            round1(self.sum_vram_ratio * 100.0 / (self.samples as f64))
        }
    }
}

#[derive(Default)]
struct UserLeaseAgg {
    lease_count: usize,
    sample_count: u64,
    vram_occupied_samples: u64,
    active_compute_samples: u64,
    vram_held_idle_samples: u64,
    empty_idle_samples: u64,
    sum_gpu_util_pct: u64,
    sum_vram_ratio: f64,
}

impl LeaseStore {
    /// 记录节点上报的实机遥测（按分钟桶去重），并在新分钟桶落库时增量累加覆盖该卡的活跃租期统计。
    /// 调用方（如 `/api/node/sync`）应以 best-effort 方式调用，失败仅记日志而不阻断主链路。
    pub fn record_telemetry_samples(
        &self,
        node: &str,
        telemetry: &BTreeMap<String, ResourceTelemetry>,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        if telemetry.is_empty() {
            return Ok(0);
        }
        let bucket_ts = now.timestamp().div_euclid(60) * 60;
        let now_iso = now.to_rfc3339();
        let conn = self.conn();

        // 仅统计当前节点上处于 ACTIVE / EXPIRING_SOON / GRACE_PERIOD 的租约
        let mut active_stmt = conn.prepare(
            "SELECT lease_id, kind, resource_ids_json, created_at
             FROM leases
             WHERE node = ?1 AND status IN ('ACTIVE', 'EXPIRING_SOON', 'GRACE_PERIOD')",
        )?;
        let active_rows = active_stmt.query_map(params![node], |row| {
            let lease_id: String = row.get(0)?;
            let kind: String = row.get(1)?;
            let ids_json: String = row.get(2)?;
            let created_at_str: String = row.get(3)?;
            Ok((lease_id, kind, ids_json, created_at_str))
        })?;
        let mut active_leases: Vec<(String, String, Vec<String>, bool)> = Vec::new();
        for row in active_rows {
            let (lease_id, kind, ids_json, created_at_str) = row?;
            let ids: Vec<String> = serde_json::from_str(&ids_json).unwrap_or_default();
            // For brand-new leases (< 60s old), only trust instant telemetry
            // so a 60s sliding-window peak from a just-released previous lease cannot pollute lease_utilization_stats.
            let lease_age_secs = DateTime::parse_from_rfc3339(&created_at_str)
                .map(|dt| (now - dt.with_timezone(&Utc)).num_seconds())
                .unwrap_or(60);
            let allow_window_peak = lease_age_secs >= 60;
            active_leases.push((lease_id, kind, ids, allow_window_peak));
        }

        let mut inserted = 0usize;
        for (key, tel) in telemetry {
            let (kind, resource_id) = match key.split_once(':') {
                Some((k, r)) if !k.is_empty() && !r.is_empty() => (k, r),
                _ => ("gpu", key.as_str()),
            };
            let mut covering_leases: Vec<(String, bool)> = active_leases
                .iter()
                .filter(|(_, l_kind, l_ids, _)| {
                    l_kind == kind && l_ids.iter().any(|id| id == resource_id)
                })
                .map(|(lid, _, _, allow_window_peak)| (lid.clone(), *allow_window_peak))
                .collect();
            covering_leases.sort_by(|a, b| a.0.cmp(&b.0));
            covering_leases.dedup_by(|a, b| a.0 == b.0);
            let covering_ids: Vec<&str> = covering_leases
                .iter()
                .map(|(lid, _)| lid.as_str())
                .collect();

            let is_leased = if covering_ids.is_empty() { 0i64 } else { 1i64 };
            let lease_ids_json = serde_json::to_string(&covering_ids)?;

            let peak_gpu_util = tel.effective_peak_gpu_util_pct();
            let peak_mem_util = tel.effective_peak_mem_util_pct();

            let changed = conn.execute(
                "INSERT OR IGNORE INTO gpu_telemetry_samples (
                    node, kind, resource_id, bucket_ts,
                    mem_used_mib, mem_total_mib, gpu_util_pct, max_gpu_util_pct, max_mem_util_pct,
                    process_count, is_leased, lease_ids_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    node,
                    kind,
                    resource_id,
                    bucket_ts,
                    i64::from(tel.mem_used_mib),
                    i64::from(tel.mem_total_mib),
                    i64::from(tel.gpu_util_pct),
                    i64::from(peak_gpu_util),
                    i64::from(peak_mem_util),
                    tel.processes.len() as i64,
                    is_leased,
                    lease_ids_json,
                ],
            )?;

            if changed > 0 {
                inserted += 1;
                if !covering_leases.is_empty() {
                    let vram_occupied = i64::from(tel.mem_used_mib >= IDLE_VRAM_THRESHOLD_MIB);
                    let empty_idle = i64::from(
                        tel.mem_used_mib < IDLE_VRAM_THRESHOLD_MIB && tel.processes.is_empty(),
                    );
                    let vram_ratio = if tel.mem_total_mib > 0 {
                        (f64::from(tel.mem_used_mib) / f64::from(tel.mem_total_mib))
                            .clamp(0.0, 1.0)
                    } else {
                        0.0
                    };
                    let instant_gpu_util = tel.gpu_util_pct.min(100);
                    let instant_mem_util = tel.mem_util_pct.unwrap_or(0).min(100);

                    for (lease_id, allow_window_peak) in &covering_leases {
                        let (lease_peak_gpu_util, lease_peak_mem_util) = if *allow_window_peak {
                            (peak_gpu_util, peak_mem_util)
                        } else {
                            (instant_gpu_util, instant_mem_util)
                        };
                        let is_active = if *allow_window_peak {
                            tel.is_compute_active(
                                IDLE_VRAM_THRESHOLD_MIB,
                                ACTIVE_GPU_UTIL_THRESHOLD_PCT,
                            )
                        } else {
                            tel.mem_used_mib >= IDLE_VRAM_THRESHOLD_MIB
                                && (lease_peak_gpu_util >= ACTIVE_GPU_UTIL_THRESHOLD_PCT
                                    || lease_peak_mem_util >= ACTIVE_GPU_UTIL_THRESHOLD_PCT)
                        };
                        let active_compute = i64::from(is_active);
                        let vram_held_idle =
                            i64::from(tel.mem_used_mib >= IDLE_VRAM_THRESHOLD_MIB && !is_active);

                        conn.execute(
                            "INSERT INTO lease_utilization_stats (
                                lease_id, sample_count, vram_occupied_samples, active_compute_samples,
                                vram_held_idle_samples, empty_idle_samples, sum_gpu_util_pct, max_gpu_util_pct,
                                sum_vram_ratio, max_vram_used_mib, mem_total_mib, first_sample_at, last_sample_at
                            ) VALUES (?1, 1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)
                            ON CONFLICT(lease_id) DO UPDATE SET
                                sample_count = sample_count + 1,
                                vram_occupied_samples = vram_occupied_samples + excluded.vram_occupied_samples,
                                active_compute_samples = active_compute_samples + excluded.active_compute_samples,
                                vram_held_idle_samples = vram_held_idle_samples + excluded.vram_held_idle_samples,
                                empty_idle_samples = empty_idle_samples + excluded.empty_idle_samples,
                                sum_gpu_util_pct = sum_gpu_util_pct + excluded.sum_gpu_util_pct,
                                max_gpu_util_pct = MAX(max_gpu_util_pct, excluded.max_gpu_util_pct),
                                sum_vram_ratio = sum_vram_ratio + excluded.sum_vram_ratio,
                                max_vram_used_mib = MAX(max_vram_used_mib, excluded.max_vram_used_mib),
                                mem_total_mib = CASE WHEN excluded.mem_total_mib > 0 THEN excluded.mem_total_mib ELSE mem_total_mib END,
                                first_sample_at = COALESCE(first_sample_at, excluded.first_sample_at),
                                last_sample_at = excluded.last_sample_at",
                            params![
                                lease_id,
                                vram_occupied,
                                active_compute,
                                vram_held_idle,
                                empty_idle,
                                i64::from(tel.gpu_util_pct),
                                i64::from(lease_peak_gpu_util),
                                vram_ratio,
                                i64::from(tel.mem_used_mib),
                                i64::from(tel.mem_total_mib),
                                now_iso,
                            ],
                        )?;
                    }
                }
            }
        }

        if inserted > 0 {
            if let Err(e) = self.prune_old_telemetry_samples(now) {
                warn!("best-effort prune_old_telemetry_samples failed: {e}");
            }
        }
        Ok(inserted)
    }

    /// 清理超过 95 天的历史分钟桶遥测，防止 SQLite 长期膨胀
    pub fn prune_old_telemetry_samples(&self, now: DateTime<Utc>) -> Result<usize> {
        let cutoff = now.timestamp() - TELEMETRY_RETENTION_DAYS * 86_400;
        let deleted = self.conn().execute(
            "DELETE FROM gpu_telemetry_samples WHERE bucket_ts < ?1",
            params![cutoff],
        )?;
        Ok(deleted)
    }

    /// Admin 专属：聚合 GPU 利用效率看板数据（趋势、24h 峰谷热力、单卡拆解、用户排行与每段租期明细）
    pub fn query_utilization_analytics(
        &self,
        range: AnalyticsRange,
        node_filter: Option<&str>,
        user_filter: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<UtilizationAnalyticsResponse> {
        let (first_bucket_ts, bucket_step, bucket_count) = match range {
            AnalyticsRange::Day => {
                let last_hour = now.timestamp().div_euclid(3600) * 3600;
                (last_hour - 23 * 3600, 3600i64, 24usize)
            }
            AnalyticsRange::Week => {
                let last_day = now.timestamp().div_euclid(86_400) * 86_400;
                (last_day - 6 * 86_400, 86_400i64, 7usize)
            }
            AnalyticsRange::Month => {
                let last_day = now.timestamp().div_euclid(86_400) * 86_400;
                (last_day - 29 * 86_400, 86_400i64, 30usize)
            }
        };
        let window_start = DateTime::from_timestamp(first_bucket_ts, 0).unwrap_or(now);
        let window_end = now;
        let conn = self.conn();

        // 1. 加载资源型号映射 (node, kind, resource_id) -> model
        let mut model_map: BTreeMap<(String, String, String), String> = BTreeMap::new();
        for res in self.list_resources(None)? {
            let model = res.labels.get("model").cloned().unwrap_or_default();
            model_map.insert((res.node, res.kind, res.resource_id), model);
        }

        // 2. 加载 SPOT 租约集合（用于将「Spot/无租约常驻显存」与「正式租约低效空占」区分开）
        let spot_lease_ids: BTreeSet<String> = {
            let mut stmt = conn.prepare("SELECT lease_id FROM leases WHERE priority = ?1")?;
            let set = stmt
                .query_map(params![Priority::Spot.as_i64()], |row| row.get::<_, String>(0))?
                .collect::<std::result::Result<BTreeSet<_>, _>>()?;
            set
        };

        // 若指定了 user 筛选，先查该用户拥有的所有 lease_id 集合，用于过滤样本视角
        let user_lease_ids: Option<BTreeSet<String>> = if let Some(u) = user_filter {
            let mut stmt = conn.prepare("SELECT lease_id FROM leases WHERE platform_user = ?1")?;
            let set = stmt
                .query_map(params![u], |row| row.get::<_, String>(0))?
                .collect::<std::result::Result<BTreeSet<_>, _>>()?;
            Some(set)
        } else {
            None
        };

        // 3. 扫描窗口内所有遥测分钟桶
        let mut total_agg = SampleAgg::default();
        let mut trend_aggs = vec![SampleAgg::default(); bucket_count];
        let mut heatmap_aggs = vec![SampleAgg::default(); 24];
        let mut gpu_aggs: BTreeMap<(String, String, String), SampleAgg> = BTreeMap::new();

        let (sample_sql, sample_params): (&str, Vec<rusqlite::types::Value>) =
            if let Some(n) = node_filter {
                (
                    "SELECT node, kind, resource_id, bucket_ts, mem_used_mib, mem_total_mib, gpu_util_pct,
                            COALESCE(max_gpu_util_pct, gpu_util_pct), COALESCE(max_mem_util_pct, 0),
                            process_count, is_leased, lease_ids_json
                     FROM gpu_telemetry_samples
                     WHERE bucket_ts >= ?1 AND bucket_ts <= ?2 AND node = ?3",
                    vec![
                        first_bucket_ts.into(),
                        now.timestamp().into(),
                        n.to_string().into(),
                    ],
                )
            } else {
                (
                    "SELECT node, kind, resource_id, bucket_ts, mem_used_mib, mem_total_mib, gpu_util_pct,
                            COALESCE(max_gpu_util_pct, gpu_util_pct), COALESCE(max_mem_util_pct, 0),
                            process_count, is_leased, lease_ids_json
                     FROM gpu_telemetry_samples
                     WHERE bucket_ts >= ?1 AND bucket_ts <= ?2",
                    vec![first_bucket_ts.into(), now.timestamp().into()],
                )
            };

        let mut stmt = conn.prepare(sample_sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(sample_params), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, i64>(7)?,
                row.get::<_, i64>(8)?,
                row.get::<_, i64>(9)?,
                row.get::<_, i64>(10)?,
                row.get::<_, String>(11)?,
            ))
        })?;

        for row in rows {
            let (
                node,
                kind,
                resource_id,
                bucket_ts,
                mem_used_i64,
                mem_total_i64,
                gpu_util_i64,
                peak_gpu_util_i64,
                peak_mem_util_i64,
                proc_cnt_i64,
                is_leased_i64,
                lease_ids_json,
            ) = row?;

            let ids: Vec<String> = serde_json::from_str(&lease_ids_json).unwrap_or_default();
            if let Some(ref allowed) = user_lease_ids {
                if !ids.iter().any(|id| allowed.contains(id)) {
                    continue;
                }
            }

            let mem_used = u32::try_from(mem_used_i64.max(0)).unwrap_or(0);
            let mem_total = u32::try_from(mem_total_i64.max(0)).unwrap_or(0);
            let gpu_util = u32::try_from(gpu_util_i64.max(0)).unwrap_or(0);
            let peak_gpu_util = u32::try_from(peak_gpu_util_i64.max(0))
                .unwrap_or(0)
                .max(gpu_util);
            let peak_mem_util = u32::try_from(peak_mem_util_i64.max(0)).unwrap_or(0);
            let proc_cnt = usize::try_from(proc_cnt_i64.max(0)).unwrap_or(0);
            let is_leased = is_leased_i64 != 0;
            let has_non_spot_lease = is_leased && ids.iter().any(|id| !spot_lease_ids.contains(id));

            total_agg.add(
                mem_used,
                mem_total,
                gpu_util,
                peak_gpu_util,
                peak_mem_util,
                proc_cnt,
                is_leased,
                has_non_spot_lease,
            );

            let idx = ((bucket_ts - first_bucket_ts) / bucket_step)
                .clamp(0, (bucket_count - 1) as i64) as usize;
            trend_aggs[idx].add(
                mem_used,
                mem_total,
                gpu_util,
                peak_gpu_util,
                peak_mem_util,
                proc_cnt,
                is_leased,
                has_non_spot_lease,
            );

            let hour = bucket_ts.div_euclid(3600).rem_euclid(24) as usize;
            heatmap_aggs[hour].add(
                mem_used,
                mem_total,
                gpu_util,
                peak_gpu_util,
                peak_mem_util,
                proc_cnt,
                is_leased,
                has_non_spot_lease,
            );

            gpu_aggs.entry((node, kind, resource_id)).or_default().add(
                mem_used,
                mem_total,
                gpu_util,
                peak_gpu_util,
                peak_mem_util,
                proc_cnt,
                is_leased,
                has_non_spot_lease,
            );
        }

        // 4. 构造时间序列 trend
        let trend: Vec<UtilizationTrendPoint> = trend_aggs
            .iter()
            .enumerate()
            .map(|(i, agg)| {
                let ts = first_bucket_ts + (i as i64) * bucket_step;
                let dt = DateTime::from_timestamp(ts, 0).unwrap_or(window_start);
                let label = match range {
                    AnalyticsRange::Day => dt.format("%H:00").to_string(),
                    AnalyticsRange::Week | AnalyticsRange::Month => dt.format("%m-%d").to_string(),
                };
                UtilizationTrendPoint {
                    label,
                    bucket_start: dt,
                    samples: agg.samples,
                    leased_rate_pct: agg.leased_rate_pct(),
                    vram_occupied_rate_pct: agg.vram_occupied_rate_pct(),
                    active_compute_rate_pct: agg.active_compute_rate_pct(),
                    vram_held_idle_rate_pct: agg.vram_held_idle_rate_pct(),
                    avg_gpu_util_pct: agg.avg_gpu_util_pct(),
                    avg_vram_util_pct: agg.avg_vram_util_pct(),
                }
            })
            .collect();

        // 5. 构造 24 小时峰谷热力
        let hourly_heatmap: Vec<HourlyHeatmapBucket> = heatmap_aggs
            .iter()
            .enumerate()
            .map(|(h, agg)| HourlyHeatmapBucket {
                hour: h as u32,
                samples: agg.samples,
                leased_rate_pct: agg.leased_rate_pct(),
                vram_occupied_rate_pct: agg.vram_occupied_rate_pct(),
                active_compute_rate_pct: agg.active_compute_rate_pct(),
                avg_gpu_util_pct: agg.avg_gpu_util_pct(),
            })
            .collect();

        // 6. 构造单卡汇总 by_gpu
        let by_gpu: Vec<GpuUtilizationRow> = gpu_aggs
            .into_iter()
            .map(|((node, kind, resource_id), agg)| {
                let model = model_map
                    .get(&(node.clone(), kind.clone(), resource_id.clone()))
                    .cloned()
                    .unwrap_or_default();
                GpuUtilizationRow {
                    node,
                    kind,
                    resource_id,
                    model,
                    samples: agg.samples,
                    sampled_gpu_hours: round2((agg.samples as f64) / 60.0),
                    leased_rate_pct: agg.leased_rate_pct(),
                    vram_occupied_rate_pct: agg.vram_occupied_rate_pct(),
                    active_compute_rate_pct: agg.active_compute_rate_pct(),
                    vram_held_idle_rate_pct: agg.vram_held_idle_rate_pct(),
                    leased_vram_held_idle_rate_pct: agg.leased_vram_held_idle_rate_pct(),
                    spot_or_unleased_vram_idle_rate_pct: agg.spot_or_unleased_vram_idle_rate_pct(),
                    avg_gpu_util_pct: agg.avg_gpu_util_pct(),
                    avg_vram_util_pct: agg.avg_vram_util_pct(),
                }
            })
            .collect();

        // 7. 查询窗口内有交集的租期明细 + 按用户汇总
        let mut lease_sql = String::from(
            "SELECT l.lease_id, l.platform_user, l.node, l.kind, l.resource_ids_json,
                    l.priority, l.status, l.task_name, l.created_at, l.expires_at,
                    l.grace_ends_at, l.share_mode, l.vram_gb,
                    COALESCE(s.sample_count, 0),
                    COALESCE(s.vram_occupied_samples, 0),
                    COALESCE(s.active_compute_samples, 0),
                    COALESCE(s.vram_held_idle_samples, 0),
                    COALESCE(s.empty_idle_samples, 0),
                    COALESCE(s.sum_gpu_util_pct, 0),
                    COALESCE(s.max_gpu_util_pct, 0),
                    COALESCE(s.sum_vram_ratio, 0.0),
                    COALESCE(s.max_vram_used_mib, 0),
                    COALESCE(s.mem_total_mib, 0),
                    s.last_sample_at
             FROM leases l
             LEFT JOIN lease_utilization_stats s ON l.lease_id = s.lease_id
             WHERE l.status != 'QUEUED'",
        );
        let mut lease_params: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(n) = node_filter {
            lease_sql.push_str(" AND l.node = ?");
            lease_params.push(n.to_string().into());
        }
        if let Some(u) = user_filter {
            lease_sql.push_str(" AND l.platform_user = ?");
            lease_params.push(u.to_string().into());
        }
        lease_sql.push_str(
            " ORDER BY CASE WHEN l.status IN ('ACTIVE', 'EXPIRING_SOON', 'GRACE_PERIOD') THEN 0 ELSE 1 END ASC, l.created_at DESC",
        );

        let mut lease_stmt = conn.prepare(&lease_sql)?;
        let lease_rows = lease_stmt.query_map(rusqlite::params_from_iter(lease_params), |row| {
            let lease = row_to_lease(row)?;
            let sample_count = u64::try_from(row.get::<_, i64>(13)?.max(0)).unwrap_or(0);
            let vram_occupied_samples = u64::try_from(row.get::<_, i64>(14)?.max(0)).unwrap_or(0);
            let active_compute_samples = u64::try_from(row.get::<_, i64>(15)?.max(0)).unwrap_or(0);
            let vram_held_idle_samples = u64::try_from(row.get::<_, i64>(16)?.max(0)).unwrap_or(0);
            let empty_idle_samples = u64::try_from(row.get::<_, i64>(17)?.max(0)).unwrap_or(0);
            let sum_gpu_util_pct = u64::try_from(row.get::<_, i64>(18)?.max(0)).unwrap_or(0);
            let max_gpu_util_pct = u32::try_from(row.get::<_, i64>(19)?.max(0)).unwrap_or(0);
            let sum_vram_ratio: f64 = row.get(20)?;
            let max_vram_used_mib = u32::try_from(row.get::<_, i64>(21)?.max(0)).unwrap_or(0);
            let mem_total_mib = u32::try_from(row.get::<_, i64>(22)?.max(0)).unwrap_or(0);
            let last_sample_at: Option<String> = row.get(23)?;
            Ok((
                lease,
                sample_count,
                vram_occupied_samples,
                active_compute_samples,
                vram_held_idle_samples,
                empty_idle_samples,
                sum_gpu_util_pct,
                max_gpu_util_pct,
                sum_vram_ratio,
                max_vram_used_mib,
                mem_total_mib,
                last_sample_at,
            ))
        })?;

        let mut user_aggs: BTreeMap<String, UserLeaseAgg> = BTreeMap::new();
        let mut lease_breakdown: Vec<LeaseUtilizationRow> = Vec::new();
        let mut total_lease_count = 0usize;
        let mut low_efficiency_lease_count = 0usize;

        for item in lease_rows {
            let (
                lease,
                sample_count,
                vram_occupied_samples,
                active_compute_samples,
                vram_held_idle_samples,
                empty_idle_samples,
                sum_gpu_util_pct,
                max_gpu_util_pct,
                sum_vram_ratio,
                max_vram_used_mib,
                mem_total_mib,
                last_sample_at_str,
            ) = item?;

            let last_sample_at = last_sample_at_str
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|d| d.with_timezone(&Utc));

            let is_live = matches!(
                lease.status,
                LeaseStatus::Active
                    | LeaseStatus::ExpiringSoon
                    | LeaseStatus::GracePeriod
                    | LeaseStatus::Preempted
            );
            let effective_end = last_sample_at
                .map(|t| t.min(lease.grace_ends_at).max(lease.created_at))
                .unwrap_or(lease.created_at);
            let overlaps =
                lease.created_at <= window_end && (is_live || effective_end >= window_start);
            if !overlaps {
                continue;
            }

            total_lease_count += 1;

            let vram_occupied_rate_pct = rate_pct(vram_occupied_samples, sample_count);
            let active_compute_rate_pct = rate_pct(active_compute_samples, sample_count);
            let vram_held_idle_rate_pct = rate_pct(vram_held_idle_samples, sample_count);
            let empty_idle_rate_pct = rate_pct(empty_idle_samples, sample_count);
            let avg_gpu_util_pct = if sample_count == 0 {
                0.0
            } else {
                round1((sum_gpu_util_pct as f64) / (sample_count as f64))
            };
            let avg_vram_util_pct = if sample_count == 0 {
                0.0
            } else {
                round1(sum_vram_ratio * 100.0 / (sample_count as f64))
            };
            let efficiency_grade = EfficiencyGrade::classify(
                sample_count,
                active_compute_rate_pct,
                vram_held_idle_rate_pct,
            );
            if matches!(
                efficiency_grade,
                EfficiencyGrade::VramIdle | EfficiencyGrade::LowIdle
            ) {
                low_efficiency_lease_count += 1;
            }

            let uagg = user_aggs.entry(lease.platform_user.clone()).or_default();
            uagg.lease_count += 1;
            uagg.sample_count += sample_count;
            uagg.vram_occupied_samples += vram_occupied_samples;
            uagg.active_compute_samples += active_compute_samples;
            uagg.vram_held_idle_samples += vram_held_idle_samples;
            uagg.empty_idle_samples += empty_idle_samples;
            uagg.sum_gpu_util_pct += sum_gpu_util_pct;
            uagg.sum_vram_ratio += sum_vram_ratio;

            if lease_breakdown.len() < 200 {
                let gpu_cnt = lease.resource_ids.len().max(1) as f64;
                let sampled_minutes = if sample_count == 0 {
                    0
                } else {
                    ((sample_count as f64) / gpu_cnt).round().max(1.0) as u64
                };
                lease_breakdown.push(LeaseUtilizationRow {
                    lease_id: lease.lease_id,
                    platform_user: lease.platform_user,
                    node: lease.node,
                    kind: lease.kind,
                    resource_ids: lease.resource_ids,
                    share_mode: lease.share_mode,
                    priority: lease.priority,
                    status: lease.status,
                    task_name: lease.task_name,
                    created_at: lease.created_at,
                    expires_at: lease.expires_at,
                    sample_count,
                    sampled_minutes,
                    vram_occupied_rate_pct,
                    active_compute_rate_pct,
                    vram_held_idle_rate_pct,
                    empty_idle_rate_pct,
                    avg_gpu_util_pct,
                    max_gpu_util_pct,
                    avg_vram_util_pct,
                    max_vram_used_mib,
                    mem_total_mib,
                    efficiency_grade,
                });
            }
        }

        let mut by_user: Vec<UserUtilizationRow> = user_aggs
            .into_iter()
            .map(|(platform_user, uagg)| UserUtilizationRow {
                platform_user,
                lease_count: uagg.lease_count,
                sampled_gpu_hours: round2((uagg.sample_count as f64) / 60.0),
                vram_occupied_rate_pct: rate_pct(uagg.vram_occupied_samples, uagg.sample_count),
                active_compute_rate_pct: rate_pct(uagg.active_compute_samples, uagg.sample_count),
                vram_held_idle_rate_pct: rate_pct(uagg.vram_held_idle_samples, uagg.sample_count),
                empty_idle_rate_pct: rate_pct(uagg.empty_idle_samples, uagg.sample_count),
                avg_gpu_util_pct: if uagg.sample_count == 0 {
                    0.0
                } else {
                    round1((uagg.sum_gpu_util_pct as f64) / (uagg.sample_count as f64))
                },
                avg_vram_util_pct: if uagg.sample_count == 0 {
                    0.0
                } else {
                    round1(uagg.sum_vram_ratio * 100.0 / (uagg.sample_count as f64))
                },
            })
            .collect();
        by_user.sort_by(|a, b| {
            b.sampled_gpu_hours
                .partial_cmp(&a.sampled_gpu_hours)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.lease_count.cmp(&a.lease_count))
                .then_with(|| a.platform_user.cmp(&b.platform_user))
        });

        let insights = build_utilization_insights(
            &total_agg,
            &by_gpu,
            &hourly_heatmap,
            total_lease_count,
            low_efficiency_lease_count,
        );

        let summary = UtilizationSummary {
            total_samples: total_agg.samples,
            sampled_gpu_hours: round2((total_agg.samples as f64) / 60.0),
            leased_rate_pct: total_agg.leased_rate_pct(),
            vram_occupied_rate_pct: total_agg.vram_occupied_rate_pct(),
            active_compute_rate_pct: total_agg.active_compute_rate_pct(),
            vram_held_idle_rate_pct: total_agg.vram_held_idle_rate_pct(),
            leased_vram_held_idle_rate_pct: total_agg.leased_vram_held_idle_rate_pct(),
            spot_or_unleased_vram_idle_rate_pct: total_agg.spot_or_unleased_vram_idle_rate_pct(),
            empty_idle_rate_pct: total_agg.empty_idle_rate_pct(),
            leased_waste_rate_pct: total_agg.leased_waste_rate_pct(),
            avg_gpu_util_pct: total_agg.avg_gpu_util_pct(),
            avg_vram_util_pct: total_agg.avg_vram_util_pct(),
            lease_count: total_lease_count,
            low_efficiency_lease_count,
            insights,
        };

        Ok(UtilizationAnalyticsResponse {
            range: range.as_str().to_string(),
            window_start,
            window_end,
            generated_at: now,
            bucket_granularity: range.bucket_granularity().to_string(),
            summary,
            trend,
            hourly_heatmap,
            by_gpu,
            by_user,
            lease_breakdown,
        })
    }

    /// Admin 专属：查询单段租期按时间序列展开的 GPU 算力与显存利用率曲线
    pub fn query_lease_timeseries(
        &self,
        lease_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<LeaseTimeseriesResponse>> {
        let conn = self.conn();
        let mut lease_stmt = conn.prepare(
            "SELECT l.lease_id, l.platform_user, l.node, l.kind, l.resource_ids_json,
                    l.priority, l.status, l.task_name, l.created_at, l.expires_at,
                    l.grace_ends_at, l.share_mode, l.vram_gb,
                    COALESCE(s.sample_count, 0),
                    COALESCE(s.vram_occupied_samples, 0),
                    COALESCE(s.active_compute_samples, 0),
                    COALESCE(s.vram_held_idle_samples, 0),
                    COALESCE(s.empty_idle_samples, 0),
                    COALESCE(s.sum_gpu_util_pct, 0),
                    COALESCE(s.max_gpu_util_pct, 0),
                    COALESCE(s.sum_vram_ratio, 0.0),
                    COALESCE(s.max_vram_used_mib, 0),
                    COALESCE(s.mem_total_mib, 0),
                    s.first_sample_at,
                    s.last_sample_at
             FROM leases l
             LEFT JOIN lease_utilization_stats s ON l.lease_id = s.lease_id
             WHERE l.lease_id = ?1",
        )?;

        let mut rows = lease_stmt.query(params![lease_id])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };

        let lease = row_to_lease(row)?;
        let sample_count = u64::try_from(row.get::<_, i64>(13)?.max(0)).unwrap_or(0);
        let vram_occupied_samples = u64::try_from(row.get::<_, i64>(14)?.max(0)).unwrap_or(0);
        let active_compute_samples = u64::try_from(row.get::<_, i64>(15)?.max(0)).unwrap_or(0);
        let vram_held_idle_samples = u64::try_from(row.get::<_, i64>(16)?.max(0)).unwrap_or(0);
        let empty_idle_samples = u64::try_from(row.get::<_, i64>(17)?.max(0)).unwrap_or(0);
        let sum_gpu_util_pct = u64::try_from(row.get::<_, i64>(18)?.max(0)).unwrap_or(0);
        let max_gpu_util_pct = u32::try_from(row.get::<_, i64>(19)?.max(0)).unwrap_or(0);
        let sum_vram_ratio: f64 = row.get(20)?;
        let max_vram_used_mib = u32::try_from(row.get::<_, i64>(21)?.max(0)).unwrap_or(0);
        let mem_total_mib = u32::try_from(row.get::<_, i64>(22)?.max(0)).unwrap_or(0);
        let first_sample_at_str: Option<String> = row.get(23)?;
        let last_sample_at_str: Option<String> = row.get(24)?;
        drop(rows);
        drop(lease_stmt);

        let stats_first = first_sample_at_str
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.with_timezone(&Utc));
        let stats_last = last_sample_at_str
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.with_timezone(&Utc));

        let vram_occupied_rate_pct = rate_pct(vram_occupied_samples, sample_count);
        let active_compute_rate_pct = rate_pct(active_compute_samples, sample_count);
        let vram_held_idle_rate_pct = rate_pct(vram_held_idle_samples, sample_count);
        let empty_idle_rate_pct = rate_pct(empty_idle_samples, sample_count);
        let avg_gpu_util_pct = if sample_count == 0 {
            0.0
        } else {
            round1((sum_gpu_util_pct as f64) / (sample_count as f64))
        };
        let avg_vram_util_pct = if sample_count == 0 {
            0.0
        } else {
            round1(sum_vram_ratio * 100.0 / (sample_count as f64))
        };
        let efficiency_grade = EfficiencyGrade::classify(
            sample_count,
            active_compute_rate_pct,
            vram_held_idle_rate_pct,
        );
        let gpu_cnt = lease.resource_ids.len().max(1) as f64;
        let sampled_minutes = if sample_count == 0 {
            0
        } else {
            ((sample_count as f64) / gpu_cnt).round().max(1.0) as u64
        };

        let mut min_ts = lease.created_at.timestamp() - 60;
        if let Some(t) = stats_first {
            min_ts = min_ts.min(t.timestamp() - 60);
        }
        let mut max_ts = lease
            .expires_at
            .timestamp()
            .max(lease.grace_ends_at.timestamp())
            .max(now.timestamp())
            + 60;
        if let Some(t) = stats_last {
            max_ts = max_ts.max(t.timestamp() + 60);
        }

        let mut sample_stmt = conn.prepare(
            "SELECT bucket_ts, mem_used_mib, mem_total_mib, gpu_util_pct,
                    COALESCE(max_gpu_util_pct, gpu_util_pct), COALESCE(max_mem_util_pct, 0),
                    process_count, lease_ids_json
             FROM gpu_telemetry_samples
             WHERE node = ?1 AND kind = ?2 AND bucket_ts >= ?3 AND bucket_ts <= ?4
             ORDER BY bucket_ts ASC",
        )?;
        let sample_rows = sample_stmt.query_map(
            params![&lease.node, &lease.kind, min_ts, max_ts],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, String>(7)?,
                ))
            },
        )?;

        struct RawSample {
            bucket_ts: i64,
            mem_used: u32,
            mem_total: u32,
            gpu_util: u32,
            peak_gpu_util: u32,
            peak_mem_util: u32,
            proc_cnt: u32,
        }

        let mut matched: Vec<RawSample> = Vec::new();
        for item in sample_rows {
            let (
                bucket_ts,
                mem_used_i64,
                mem_total_i64,
                gpu_util_i64,
                peak_gpu_util_i64,
                peak_mem_util_i64,
                proc_cnt_i64,
                ids_json,
            ) = item?;
            let ids: Vec<String> = serde_json::from_str(&ids_json).unwrap_or_default();
            if !ids.iter().any(|id| id == lease_id) {
                continue;
            }
            let gpu_util = u32::try_from(gpu_util_i64.max(0)).unwrap_or(0);
            matched.push(RawSample {
                bucket_ts,
                mem_used: u32::try_from(mem_used_i64.max(0)).unwrap_or(0),
                mem_total: u32::try_from(mem_total_i64.max(0)).unwrap_or(0),
                gpu_util,
                peak_gpu_util: u32::try_from(peak_gpu_util_i64.max(0))
                    .unwrap_or(0)
                    .max(gpu_util),
                peak_mem_util: u32::try_from(peak_mem_util_i64.max(0)).unwrap_or(0),
                proc_cnt: u32::try_from(proc_cnt_i64.max(0)).unwrap_or(0),
            });
        }

        let total_samples = matched.len() as u64;
        let first_sample_at = matched
            .first()
            .and_then(|s| DateTime::from_timestamp(s.bucket_ts, 0))
            .or(stats_first);
        let last_sample_at = matched
            .last()
            .and_then(|s| DateTime::from_timestamp(s.bucket_ts, 0))
            .or(stats_last);

        let span_secs = match (matched.first(), matched.last()) {
            (Some(a), Some(b)) => (b.bucket_ts - a.bucket_ts).max(0),
            _ => 0,
        };
        let bucket_secs: i64 = if span_secs <= 3 * 3600 {
            60
        } else if span_secs <= 15 * 3600 {
            300
        } else if span_secs <= 48 * 3600 {
            900
        } else if span_secs <= 7 * 86_400 {
            1800
        } else {
            3600
        };

        #[derive(Default)]
        struct BucketAgg {
            samples: u64,
            sum_gpu_util: u64,
            max_gpu_util: u32,
            sum_vram_ratio: f64,
            sum_vram_used_mib: u64,
            max_vram_used_mib: u32,
            mem_total_mib: u32,
            vram_occupied_samples: u64,
            active_compute_samples: u64,
            vram_held_idle_samples: u64,
            sum_proc_cnt: u64,
        }

        let mut buckets: BTreeMap<i64, BucketAgg> = BTreeMap::new();
        for s in matched {
            let bts = s.bucket_ts.div_euclid(bucket_secs) * bucket_secs;
            let agg = buckets.entry(bts).or_default();
            agg.samples += 1;
            agg.sum_gpu_util += u64::from(s.gpu_util);
            agg.max_gpu_util = agg.max_gpu_util.max(s.peak_gpu_util);
            if s.mem_total > 0 {
                agg.sum_vram_ratio +=
                    (f64::from(s.mem_used) / f64::from(s.mem_total)).clamp(0.0, 1.0);
                agg.mem_total_mib = agg.mem_total_mib.max(s.mem_total);
            }
            agg.sum_vram_used_mib += u64::from(s.mem_used);
            agg.max_vram_used_mib = agg.max_vram_used_mib.max(s.mem_used);
            let vram_occ = s.mem_used >= IDLE_VRAM_THRESHOLD_MIB;
            if vram_occ {
                agg.vram_occupied_samples += 1;
                if s.peak_gpu_util >= ACTIVE_GPU_UTIL_THRESHOLD_PCT
                    || s.peak_mem_util >= ACTIVE_GPU_UTIL_THRESHOLD_PCT
                {
                    agg.active_compute_samples += 1;
                } else {
                    agg.vram_held_idle_samples += 1;
                }
            }
            agg.sum_proc_cnt += u64::from(s.proc_cnt);
        }

        let points: Vec<LeaseTimeseriesPoint> = buckets
            .into_iter()
            .map(|(bts, agg)| {
                let dt = DateTime::from_timestamp(bts, 0).unwrap_or(now);
                let den = agg.samples.max(1) as f64;
                LeaseTimeseriesPoint {
                    bucket_start: dt,
                    samples: agg.samples,
                    avg_gpu_util_pct: round1((agg.sum_gpu_util as f64) / den),
                    max_gpu_util_pct: agg.max_gpu_util,
                    avg_vram_util_pct: round1(agg.sum_vram_ratio * 100.0 / den),
                    avg_vram_used_mib: ((agg.sum_vram_used_mib as f64) / den).round() as u32,
                    max_vram_used_mib: agg.max_vram_used_mib,
                    mem_total_mib: agg.mem_total_mib,
                    active_compute_rate_pct: rate_pct(agg.active_compute_samples, agg.samples),
                    vram_occupied_rate_pct: rate_pct(agg.vram_occupied_samples, agg.samples),
                    vram_held_idle_rate_pct: rate_pct(agg.vram_held_idle_samples, agg.samples),
                    avg_process_count: round1((agg.sum_proc_cnt as f64) / den),
                }
            })
            .collect();

        let lease_row = LeaseUtilizationRow {
            lease_id: lease.lease_id,
            platform_user: lease.platform_user,
            node: lease.node,
            kind: lease.kind,
            resource_ids: lease.resource_ids,
            share_mode: lease.share_mode,
            priority: lease.priority,
            status: lease.status,
            task_name: lease.task_name,
            created_at: lease.created_at,
            expires_at: lease.expires_at,
            sample_count,
            sampled_minutes,
            vram_occupied_rate_pct,
            active_compute_rate_pct,
            vram_held_idle_rate_pct,
            empty_idle_rate_pct,
            avg_gpu_util_pct,
            max_gpu_util_pct,
            avg_vram_util_pct,
            max_vram_used_mib,
            mem_total_mib,
            efficiency_grade,
        };

        Ok(Some(LeaseTimeseriesResponse {
            lease: lease_row,
            bucket_secs,
            total_samples,
            first_sample_at,
            last_sample_at,
            points,
        }))
    }
}

fn build_utilization_insights(
    total: &SampleAgg,
    by_gpu: &[GpuUtilizationRow],
    heatmap: &[HourlyHeatmapBucket],
    lease_count: usize,
    low_eff_leases: usize,
) -> Vec<String> {
    if total.samples == 0 {
        return vec![
            "当前窗口暂无 GPU 遥测采样数据，节点每分钟心跳上报后将自动累计趋势与租期效率指标。"
                .to_string(),
        ];
    }

    let mut insights = Vec::new();

    if let Some(worst_vram_idle) = by_gpu
        .iter()
        .filter(|g| g.samples > 0 && g.leased_vram_held_idle_rate_pct >= 25.0)
        .max_by(|a, b| {
            a.leased_vram_held_idle_rate_pct
                .partial_cmp(&b.leased_vram_held_idle_rate_pct)
                .unwrap_or(std::cmp::Ordering::Equal)
        })
    {
        insights.push(format!(
            "已租显存空占偏高：{} {}#{} 正式租约显存空占率达 {:.1}%（集群正式租约 {:.1}%），建议排查用户交互式进程或未释放显存。",
            worst_vram_idle.node,
            worst_vram_idle.kind,
            worst_vram_idle.resource_id,
            worst_vram_idle.leased_vram_held_idle_rate_pct,
            total.leased_vram_held_idle_rate_pct()
        ));
    } else if total.leased_vram_held_idle_rate_pct() >= 20.0 {
        insights.push(format!(
            "窗口整体正式租约显存空占率达 {:.1}%，存在“占着显存不计算”现象，可引导及时释放或改用共享模式。",
            total.leased_vram_held_idle_rate_pct()
        ));
    }

    if total.spot_or_unleased_vram_idle_rate_pct() >= 20.0 {
        insights.push(format!(
            "Spot / 无租约常驻显存占 {:.1}%（如空闲推理服务待命），有正式申请时可自动让位，不计入用户低效空占。",
            total.spot_or_unleased_vram_idle_rate_pct()
        ));
    }

    let leased_waste = total.leased_waste_rate_pct();
    if total.leased_samples > 0 && leased_waste >= 35.0 {
        insights.push(format!(
            "已租用采样中有 {:.1}% 未达到有效计算（显存 ≥ 512 MiB 且 GPU ≥ 5%），建议关注低效租期或优化数据加载瓶颈。",
            leased_waste
        ));
    }

    let populated_hours: Vec<&HourlyHeatmapBucket> =
        heatmap.iter().filter(|h| h.samples > 0).collect();
    if populated_hours.len() >= 2 {
        if let (Some(busiest), Some(quietest)) = (
            populated_hours.iter().max_by(|a, b| {
                a.active_compute_rate_pct
                    .partial_cmp(&b.active_compute_rate_pct)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }),
            populated_hours.iter().min_by(|a, b| {
                a.active_compute_rate_pct
                    .partial_cmp(&b.active_compute_rate_pct)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }),
        ) {
            if busiest.hour != quietest.hour {
                insights.push(format!(
                    "昼夜峰谷：{:02}:00 UTC 最忙（有效计算 {:.1}%），{:02}:00 UTC 最空闲（有效计算 {:.1}%），适合引导批量任务错峰预约。",
                    busiest.hour,
                    busiest.active_compute_rate_pct,
                    quietest.hour,
                    quietest.active_compute_rate_pct
                ));
            }
        }
    }

    if lease_count > 0 && low_eff_leases > 0 {
        let ratio = rate_pct(low_eff_leases as u64, lease_count as u64);
        insights.push(format!(
            "窗口内共 {} 段租期，其中 {} 段（{:.1}%）为显存空占/低效空转，可在下方明细表一键筛选定位。",
            lease_count, low_eff_leases, ratio
        ));
    }

    if insights.is_empty() {
        insights.push(format!(
            "集群 GPU 利用状态良好：有效计算率 {:.1}%，平均算力 {:.1}%，平均显存占比 {:.1}%。",
            total.active_compute_rate_pct(),
            total.avg_gpu_util_pct(),
            total.avg_vram_util_pct()
        ));
    }

    insights.truncate(4);
    insights
}

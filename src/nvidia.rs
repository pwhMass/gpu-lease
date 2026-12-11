use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};

use crate::docker_guard::{
    infer_docker_container_display_user, inspect_docker_container_meta,
    read_pid_docker_container_id, DockerContainerMeta,
};
use crate::model::{Resource, ResourceProcessView, ResourceTelemetry};
use crate::reconcile::ReconcileMode;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GpuInfo {
    pub index: String,
    pub uuid: String,
    pub name: String,
    pub vram_gb: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GpuProcess {
    pub gpu_id: String,
    pub pid: u32,
    pub used_mem_mib: u32,
}

/// 采集本机 NVIDIA GPU 列表 + 拓扑分组，转换为通用 `Resource`
pub fn probe_local_gpus(node: &str) -> Result<Vec<Resource>> {
    let list_out = Command::new("nvidia-smi")
        .args([
            "--query-gpu=index,uuid,name,memory.total",
            "--format=csv,noheader,nounits",
        ])
        .output()
        .context("failed to execute nvidia-smi --query-gpu")?;
    if !list_out.status.success() {
        anyhow::bail!("nvidia-smi --query-gpu failed: {}", list_out.status);
    }
    let infos = parse_gpu_list(&String::from_utf8_lossy(&list_out.stdout));

    let topo_map = Command::new("nvidia-smi")
        .args(["topo", "-m"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| parse_topo_groups(&String::from_utf8_lossy(&o.stdout)))
        .unwrap_or_default();

    Ok(infos
        .into_iter()
        .map(|g| {
            let topo_group = topo_map
                .get(&g.index)
                .cloned()
                .unwrap_or_else(|| format!("gpu{}", g.index));
            let mut labels = BTreeMap::new();
            labels.insert("model".into(), g.name);
            labels.insert("vram_gb".into(), g.vram_gb.to_string());
            labels.insert("uuid".into(), g.uuid);
            Resource {
                node: node.to_string(),
                kind: "gpu".into(),
                resource_id: g.index,
                labels,
                topo_group,
            }
        })
        .collect())
}

/// 采集本机 NVIDIA GPU 列表 + 拓扑分组 + 实时显存/利用率/计算进程（纯只读观测，默认穿透 `/var/run/docker.sock`）
pub fn probe_local_gpus_with_telemetry(
    node: &str,
) -> Result<(Vec<Resource>, BTreeMap<String, ResourceTelemetry>)> {
    probe_local_gpus_with_telemetry_and_docker(node, Some(Path::new("/var/run/docker.sock")))
}

/// 采集本机 NVIDIA GPU 列表 + 拓扑分组 + 实时显存/利用率/计算进程，并按需穿透 Docker 容器归属
pub fn probe_local_gpus_with_telemetry_and_docker(
    node: &str,
    docker_socket: Option<&Path>,
) -> Result<(Vec<Resource>, BTreeMap<String, ResourceTelemetry>)> {
    let list_out = match Command::new("nvidia-smi")
        .args([
            "--query-gpu=index,uuid,name,memory.total,memory.used,utilization.gpu,utilization.memory",
            "--format=csv,noheader,nounits",
        ])
        .output()
    {
        Ok(out) if out.status.success() => out,
        Ok(failed_7col) => {
            tracing::warn!(
                status = %failed_7col.status,
                stderr = %String::from_utf8_lossy(&failed_7col.stderr).trim(),
                "nvidia-smi 7-column query (with utilization.memory) failed; falling back to 6-column query"
            );
            let fallback = Command::new("nvidia-smi")
                .args([
                    "--query-gpu=index,uuid,name,memory.total,memory.used,utilization.gpu",
                    "--format=csv,noheader,nounits",
                ])
                .output()
                .context("failed to execute fallback nvidia-smi --query-gpu")?;
            if !fallback.status.success() {
                anyhow::bail!("nvidia-smi --query-gpu failed: {}", fallback.status);
            }
            fallback
        }
        Err(e) => return Err(e).context("failed to execute nvidia-smi --query-gpu"),
    };
    let (infos, mut telemetry_by_idx) =
        parse_gpu_telemetry_list(&String::from_utf8_lossy(&list_out.stdout));

    let topo_map = Command::new("nvidia-smi")
        .args(["topo", "-m"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| parse_topo_groups(&String::from_utf8_lossy(&o.stdout)))
        .unwrap_or_default();

    let uuid_to_idx: BTreeMap<String, String> = infos
        .iter()
        .map(|g| (g.uuid.clone(), g.index.clone()))
        .collect();

    if let Ok(app_out) = Command::new("nvidia-smi")
        .args([
            "--query-compute-apps=gpu_uuid,pid,used_memory,process_name",
            "--format=csv,noheader,nounits",
        ])
        .output()
    {
        if app_out.status.success() {
            let mut uid_cache: BTreeMap<u32, Option<String>> = read_passwd_uid_map()
                .into_iter()
                .map(|(uid, name)| (uid, Some(name)))
                .collect();
            let mut docker_meta_cache: BTreeMap<String, Option<DockerContainerMeta>> =
                BTreeMap::new();
            let by_gpu = parse_compute_app_views(
                &String::from_utf8_lossy(&app_out.stdout),
                &uuid_to_idx,
                |pid| {
                    if let Some(container_id) = read_pid_docker_container_id(pid) {
                        let meta = docker_meta_cache
                            .entry(container_id.clone())
                            .or_insert_with(|| {
                                docker_socket
                                    .and_then(|sock| inspect_docker_container_meta(sock, &container_id))
                            })
                            .clone()
                            .unwrap_or_default();
                        return Some(infer_docker_container_display_user(
                            &container_id,
                            &meta,
                            |src_path| {
                                let uid = std::fs::metadata(src_path).ok()?.uid();
                                if uid == 0 {
                                    return None;
                                }
                                resolve_uid_name_cached(uid, &mut uid_cache)
                            },
                        ));
                    }
                    read_pid_uid(pid).and_then(|uid| resolve_uid_name_cached(uid, &mut uid_cache))
                },
            );
            for (idx, procs) in by_gpu {
                if let Some(tel) = telemetry_by_idx.get_mut(&idx) {
                    tel.processes = procs;
                }
            }
        }
    }

    let resources = infos
        .into_iter()
        .map(|g| {
            let topo_group = topo_map
                .get(&g.index)
                .cloned()
                .unwrap_or_else(|| format!("gpu{}", g.index));
            let mut labels = BTreeMap::new();
            labels.insert("model".into(), g.name);
            labels.insert("vram_gb".into(), g.vram_gb.to_string());
            labels.insert("uuid".into(), g.uuid);
            Resource {
                node: node.to_string(),
                kind: "gpu".into(),
                resource_id: g.index,
                labels,
                topo_group,
            }
        })
        .collect();

    let telemetry = telemetry_by_idx
        .into_iter()
        .map(|(idx, tel)| (format!("gpu:{idx}"), tel))
        .collect();

    Ok((resources, telemetry))
}

pub fn read_passwd_uid_map() -> BTreeMap<u32, String> {
    std::fs::read_to_string("/etc/passwd")
        .map(|raw| parse_passwd_uid_map(&raw))
        .unwrap_or_default()
}

/// 优先从本地 `/etc/passwd` 缓存解析 UID；未命中时回退 `getent passwd <uid>` 兼容 LDAP/SSSD 用户
fn resolve_uid_name_cached(uid: u32, cache: &mut BTreeMap<u32, Option<String>>) -> Option<String> {
    if let Some(cached) = cache.get(&uid) {
        return cached.clone();
    }
    let resolved = Command::new("getent")
        .args(["passwd", &uid.to_string()])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            let raw = String::from_utf8_lossy(&o.stdout);
            raw.lines()
                .next()
                .and_then(|line| line.split(':').next())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
    cache.insert(uid, resolved.clone());
    resolved
}

pub fn parse_passwd_uid_map(passwd: &str) -> BTreeMap<u32, String> {
    let mut map = BTreeMap::new();
    for line in passwd.lines() {
        let mut parts = line.split(':');
        let Some(name) = parts.next().filter(|s| !s.is_empty()) else {
            continue;
        };
        let _pw = parts.next();
        if let Some(uid) = parts.next().and_then(|u| u.parse::<u32>().ok()) {
            map.entry(uid).or_insert_with(|| name.to_string());
        }
    }
    map
}

pub fn parse_gpu_telemetry_list(csv: &str) -> (Vec<GpuInfo>, BTreeMap<String, ResourceTelemetry>) {
    let mut infos = Vec::new();
    let mut telemetry = BTreeMap::new();
    for line in csv.lines() {
        let parts = split_csv_fields(line);
        if parts.len() < 4
            || parts[0].parse::<u32>().is_err()
            || parts[1].is_empty()
            || parts[2].is_empty()
        {
            continue;
        }
        let total_mib: u32 = parts[3].parse().unwrap_or(0);
        let used_mib: u32 = parts.get(4).and_then(|v| v.parse().ok()).unwrap_or(0);
        let util_pct: u32 = parts.get(5).and_then(|v| v.parse().ok()).unwrap_or(0);
        let idx = parts[0].clone();
        infos.push(GpuInfo {
            index: idx.clone(),
            uuid: parts[1].clone(),
            name: parts[2].clone(),
            vram_gb: ((u64::from(total_mib) + 512) / 1024) as u32,
        });
        let mem_util_pct = parts
            .get(6)
            .and_then(|s| s.parse::<u32>().ok())
            .map(|v| v.min(100));
        let clamped_gpu_util = util_pct.min(100);
        telemetry.insert(
            idx,
            ResourceTelemetry {
                mem_used_mib: used_mib,
                mem_total_mib: total_mib,
                gpu_util_pct: clamped_gpu_util,
                max_gpu_util_pct: Some(clamped_gpu_util),
                mem_util_pct,
                max_mem_util_pct: mem_util_pct,
                window_samples: Some(1),
                processes: Vec::new(),
            },
        );
    }
    (infos, telemetry)
}

#[derive(Debug, Clone)]
struct TelemetrySamplePoint {
    ts: DateTime<Utc>,
    gpu_util_pct: u32,
    mem_util_pct: Option<u32>,
}

/// 高频本地滑窗遥测聚合器（如每 5s 采样一次，聚合最近 60s 内的均值与峰值，避免 1 分钟瞬时快照踩空）
#[derive(Debug, Default)]
pub struct TelemetryWindowAggregator {
    window_secs: i64,
    history: BTreeMap<String, VecDeque<TelemetrySamplePoint>>,
}

impl TelemetryWindowAggregator {
    const MAX_POINTS_PER_GPU: usize = 128;

    pub fn new(window_secs: i64) -> Self {
        Self {
            window_secs: window_secs.clamp(0, 600),
            history: BTreeMap::new(),
        }
    }

    /// 清空指定 GPU 的滑窗历史（例如租约交接时防止旧租期峰值串味到新租期）
    pub fn reset_key(&mut self, key: &str) {
        self.history.remove(key);
    }

    /// 推入最新一次采样并输出聚合后的遥测：`mem_used_mib` 与 `processes` 严格保持最新快照，
    /// `gpu_util_pct` / `mem_util_pct` 取窗口均值，`max_gpu_util_pct` / `max_mem_util_pct` 取窗口峰值。
    pub fn record_and_aggregate(
        &mut self,
        now: DateTime<Utc>,
        latest: BTreeMap<String, ResourceTelemetry>,
    ) -> BTreeMap<String, ResourceTelemetry> {
        if self.window_secs <= 0 {
            return latest;
        }
        self.history.retain(|k, _| latest.contains_key(k));

        let mut out = BTreeMap::new();
        for (key, mut tel) in latest {
            let q = self.history.entry(key.clone()).or_default();
            while q.back().is_some_and(|p| p.ts > now) {
                q.pop_back();
            }
            q.push_back(TelemetrySamplePoint {
                ts: now,
                gpu_util_pct: tel.gpu_util_pct.min(100),
                mem_util_pct: tel.mem_util_pct.map(|v| v.min(100)),
            });
            while q.len() > Self::MAX_POINTS_PER_GPU
                || q.front()
                    .is_some_and(|p| (now - p.ts).num_seconds() > self.window_secs)
            {
                if q.len() <= 1 {
                    break;
                }
                q.pop_front();
            }

            let count = q.len() as u32;
            let mut sum_gpu: u64 = 0;
            let mut max_gpu: u32 = 0;
            let mut sum_mem: u64 = 0;
            let mut cnt_mem: u64 = 0;
            let mut max_mem: u32 = 0;
            for p in q.iter() {
                sum_gpu += u64::from(p.gpu_util_pct);
                max_gpu = max_gpu.max(p.gpu_util_pct);
                if let Some(m) = p.mem_util_pct {
                    sum_mem += u64::from(m);
                    cnt_mem += 1;
                    max_mem = max_mem.max(m);
                }
            }
            let avg_gpu = ((sum_gpu as f64) / (count.max(1) as f64)).round() as u32;
            tel.gpu_util_pct = avg_gpu.min(100);
            tel.max_gpu_util_pct = Some(max_gpu.min(100));
            if cnt_mem > 0 {
                let avg_mem = ((sum_mem as f64) / (cnt_mem as f64)).round() as u32;
                tel.mem_util_pct = Some(avg_mem.min(100));
                tel.max_mem_util_pct = Some(max_mem.min(100));
            }
            tel.window_samples = Some(count);
            out.insert(key, tel);
        }
        out
    }
}

pub fn parse_compute_app_views<F>(
    csv: &str,
    uuid_to_idx: &BTreeMap<String, String>,
    mut resolve_pid_user: F,
) -> BTreeMap<String, Vec<ResourceProcessView>>
where
    F: FnMut(u32) -> Option<String>,
{
    let mut by_gpu: BTreeMap<String, Vec<ResourceProcessView>> = BTreeMap::new();
    for line in csv.lines() {
        let parts = split_csv_fields(line);
        if parts.len() < 3 {
            continue;
        }
        let Some(gpu_id) = uuid_to_idx.get(&parts[0]) else {
            continue;
        };
        let Ok(pid) = parts[1].parse::<u32>() else {
            continue;
        };
        if pid == 0 {
            continue;
        }
        let used_mem_mib: u32 = parts[2].parse().unwrap_or(0);
        let raw_name = parts.get(3).map(String::as_str).unwrap_or("unknown");
        let short_name = raw_name
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or(raw_name)
            .to_string();
        by_gpu
            .entry(gpu_id.clone())
            .or_default()
            .push(ResourceProcessView {
                pid,
                user: resolve_pid_user(pid),
                used_mem_mib,
                process_name: short_name,
            });
    }
    by_gpu
}

/// 从 Linux `/proc/<pid>/status` 解析进程真实 UID（用于共享卡按用户精准清场，零外部子进程开销）
pub fn read_pid_uid(pid: u32) -> Option<u32> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    parse_proc_status_uid(&status)
}

pub fn parse_proc_status_uid(status: &str) -> Option<u32> {
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Uid:") {
            return rest.split_whitespace().next()?.parse::<u32>().ok();
        }
    }
    None
}

/// 采集每张 GPU 上当前正在占用显存的计算进程 PID
pub fn probe_compute_pids() -> Result<Vec<GpuProcess>> {
    let list_out = Command::new("nvidia-smi")
        .args([
            "--query-gpu=index,uuid,name,memory.total",
            "--format=csv,noheader,nounits",
        ])
        .output()
        .context("failed to execute nvidia-smi --query-gpu")?;
    if !list_out.status.success() {
        anyhow::bail!("nvidia-smi --query-gpu failed");
    }
    let uuid_to_idx: BTreeMap<String, String> = parse_gpu_list(&String::from_utf8_lossy(&list_out.stdout))
        .into_iter()
        .map(|g| (g.uuid, g.index))
        .collect();

    let app_out = Command::new("nvidia-smi")
        .args([
            "--query-compute-apps=gpu_uuid,pid,used_memory",
            "--format=csv,noheader,nounits",
        ])
        .output()
        .context("failed to execute nvidia-smi --query-compute-apps")?;
    if !app_out.status.success() {
        anyhow::bail!("nvidia-smi --query-compute-apps failed");
    }
    Ok(parse_compute_apps(
        &String::from_utf8_lossy(&app_out.stdout),
        &uuid_to_idx,
    ))
}

fn split_csv_fields(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => {
                if in_quotes && chars.peek() == Some(&'"') {
                    chars.next();
                    current.push('"');
                } else {
                    in_quotes = !in_quotes;
                }
            }
            ',' if !in_quotes => {
                fields.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(ch),
        }
    }
    fields.push(current.trim().to_string());
    fields
}

pub fn parse_gpu_list(csv: &str) -> Vec<GpuInfo> {
    let mut out = Vec::new();
    for line in csv.lines() {
        let parts = split_csv_fields(line);
        if parts.len() < 4 || parts[0].parse::<u32>().is_err() || parts[1].is_empty() || parts[2].is_empty() {
            continue;
        }
        let mib: u32 = parts[3].parse().unwrap_or(0);
        out.push(GpuInfo {
            index: parts[0].clone(),
            uuid: parts[1].clone(),
            name: parts[2].clone(),
            vram_gb: ((u64::from(mib) + 512) / 1024) as u32,
        });
    }
    out
}

/// 解析 `nvidia-smi topo -m`，把互联为 NV* / PIX / PXB / PHB 的卡聚为同一亲和组（sw0, sw1...）
pub fn parse_topo_groups(topo_output: &str) -> BTreeMap<String, String> {
    let mut adj: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    let mut gpu_indices: Vec<usize> = Vec::new();

    let mut gpu_columns = Vec::new();
    for line in topo_output.lines() {
        let line = strip_ansi_csi(line);
        let tokens: Vec<&str> = line.split_whitespace().collect();
        if tokens.is_empty() || !tokens[0].starts_with("GPU") {
            continue;
        }
        let Ok(row_idx) = tokens[0].trim_start_matches("GPU").parse::<usize>() else {
            continue;
        };
        let header: Vec<_> = tokens.iter()
            .map_while(|token| token.strip_prefix("GPU")?.parse::<usize>().ok())
            .collect();
        if header.len() == tokens.len() || header.len() >= 2 || tokens.get(1) == Some(&"CPU") {
            gpu_columns = header;
            continue;
        }
        gpu_indices.push(row_idx);
        adj.entry(row_idx).or_default();

        for (col_pos, tok) in tokens.iter().skip(1).enumerate() {
            // 仅考虑前 N 列（GPU 列），遇 CPU/NIC 亲和列自动跳过
            let is_fast_link = tok.starts_with("NV")
                || *tok == "PIX"
                || *tok == "PXB"
                || *tok == "PHB";
            let col_idx = if gpu_columns.is_empty() {
                col_pos
            } else if let Some(&id) = gpu_columns.get(col_pos) {
                id
            } else {
                break;
            };
            if is_fast_link && col_idx != row_idx {
                adj.entry(row_idx).or_default().insert(col_idx);
                adj.entry(col_idx).or_default().insert(row_idx);
            }
        }
    }

    gpu_indices.sort_unstable();
    let mut visited = BTreeSet::new();
    let mut result = BTreeMap::new();
    let mut group_id = 0usize;

    for &start in &gpu_indices {
        if visited.contains(&start) {
            continue;
        }
        let mut stack = vec![start];
        let group_name = format!("sw{group_id}");
        group_id += 1;

        while let Some(u) = stack.pop() {
            if !visited.insert(u) {
                continue;
            }
            result.insert(u.to_string(), group_name.clone());
            if let Some(neighbors) = adj.get(&u) {
                for &v in neighbors {
                    if gpu_indices.contains(&v) && !visited.contains(&v) {
                        stack.push(v);
                    }
                }
            }
        }
    }
    result
}

fn strip_ansi_csi(line: &str) -> String {
    let mut chars = line.chars().peekable();
    let mut plain = String::new();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.next_if_eq(&'[').is_some() {
            for code in chars.by_ref() {
                if ('@'..='~').contains(&code) {
                    break;
                }
            }
        } else {
            plain.push(ch);
        }
    }
    plain
}

pub fn parse_compute_apps(
    csv: &str,
    uuid_to_idx: &BTreeMap<String, String>,
) -> Vec<GpuProcess> {
    let mut out = Vec::new();
    for line in csv.lines() {
        let parts: Vec<&str> = line.split(',').map(str::trim).collect();
        if parts.len() < 3 {
            continue;
        }
        let Some(gpu_id) = uuid_to_idx.get(parts[0]) else {
            continue;
        };
        let Ok(pid) = parts[1].parse::<u32>() else {
            continue;
        };
        let used_mem_mib: u32 = parts[2].parse().unwrap_or(0);
        out.push(GpuProcess {
            gpu_id: gpu_id.clone(),
            pid,
            used_mem_mib,
        });
    }
    out
}

/// 三段式精准清场：SIGUSR1（触发存 checkpoint）→ 等 delay → SIGTERM → 等 delay → SIGKILL
pub fn evict_pids_gracefully(pids: &[u32], delay_secs: u64, mode: ReconcileMode) {
    if pids.is_empty() || mode == ReconcileMode::Audit {
        return;
    }

    for sig in ["-USR1", "-TERM", "-KILL"] {
        let alive: Vec<u32> = pids
            .iter()
            .copied()
            .filter(|pid| std::path::Path::new(&format!("/proc/{pid}")).exists())
            .collect();
        if alive.is_empty() {
            return;
        }
        for pid in &alive {
            let _ = Command::new("kill").args([sig, &pid.to_string()]).status();
        }
        if sig != "-KILL" {
            thread::sleep(Duration::from_secs(delay_secs.max(1)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_gpu_list_and_compute_apps() {
        let csv = "0, GPU-aaa, NVIDIA RTX PRO 6000 Blackwell, 98304\n1, GPU-bbb, NVIDIA RTX PRO 6000 Blackwell, 98304\n";
        let list = parse_gpu_list(csv);
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].index, "0");
        assert_eq!(list[0].vram_gb, 96);

        let uuid_map: BTreeMap<String, String> =
            list.into_iter().map(|g| (g.uuid, g.index)).collect();
        let apps = parse_compute_apps("GPU-aaa, 42100, 44210\n", &uuid_map);
        assert_eq!(apps.len(), 1);
        assert_eq!(apps[0].gpu_id, "0");
        assert_eq!(apps[0].pid, 42100);
    }

    #[test]
    fn test_parse_topo_groups_two_switches() {
        let sample = "\
        GPU0    GPU1    GPU2    GPU3    CPU Affinity
GPU0     X      PIX     SYS     SYS     0-31
GPU1    PIX      X      SYS     SYS     0-31
GPU2    SYS     SYS      X      PIX     32-63
GPU3    SYS     SYS     PIX      X      32-63
";
        let groups = parse_topo_groups(sample);
        assert_eq!(groups.get("0"), groups.get("1"));
        assert_eq!(groups.get("2"), groups.get("3"));
        assert_ne!(groups.get("0"), groups.get("2"));
    }

    #[test]
    fn test_parse_gpu_telemetry_list_supports_6_and_7_columns_and_na() {
        let csv = "\
0, GPU-aaa, NVIDIA RTX 5060 Ti, 16311, 10240, 42, 18
1, GPU-bbb, NVIDIA RTX 5060 Ti, 16311, 512, 0, [N/A]
2, GPU-ccc, NVIDIA RTX 4090, 24576, 8000, 75
";
        let (infos, tels) = parse_gpu_telemetry_list(csv);
        assert_eq!(infos.len(), 3);
        assert_eq!(tels["0"].gpu_util_pct, 42);
        assert_eq!(tels["0"].max_gpu_util_pct, Some(42));
        assert_eq!(tels["0"].mem_util_pct, Some(18));
        assert_eq!(tels["0"].max_mem_util_pct, Some(18));
        assert_eq!(tels["1"].mem_util_pct, None);
        assert_eq!(tels["2"].gpu_util_pct, 75);
        assert_eq!(tels["2"].mem_util_pct, None);
    }

    #[test]
    fn test_telemetry_window_aggregator_captures_short_burst_and_expires_old_samples() {
        let mut agg = TelemetryWindowAggregator::new(60);
        let t0 = DateTime::from_timestamp(1_700_000_000, 0).unwrap();

        let make = |gpu: u32, mem_u: Option<u32>, mem_mib: u32, procs: Vec<u32>| {
            let mut map = BTreeMap::new();
            map.insert(
                "gpu:0".to_string(),
                ResourceTelemetry {
                    mem_used_mib: mem_mib,
                    mem_total_mib: 24576,
                    gpu_util_pct: gpu,
                    max_gpu_util_pct: Some(gpu),
                    mem_util_pct: mem_u,
                    max_mem_util_pct: mem_u,
                    window_samples: Some(1),
                    processes: procs
                        .into_iter()
                        .map(|pid| ResourceProcessView {
                            pid,
                            user: Some("alice".into()),
                            used_mem_mib: mem_mib,
                            process_name: "python".into(),
                        })
                        .collect(),
                },
            );
            map
        };

        // 0s: short compute burst (gpu=90%, mem_util=30%)
        let r0 = agg.record_and_aggregate(t0, make(90, Some(30), 12000, vec![101]));
        assert_eq!(r0["gpu:0"].gpu_util_pct, 90);
        assert_eq!(r0["gpu:0"].max_gpu_util_pct, Some(90));
        assert_eq!(r0["gpu:0"].window_samples, Some(1));

        // 5s..15s: 0% snapshots while VRAM still held (simulates intermittent burst)
        let _ = agg.record_and_aggregate(t0 + chrono::Duration::seconds(5), make(0, Some(0), 12000, vec![101]));
        let r2 = agg.record_and_aggregate(t0 + chrono::Duration::seconds(10), make(0, Some(0), 12000, vec![]));
        // Mean is (90+0+0)/3 = 30, peak is still 90, latest processes is strictly latest (empty!)
        assert_eq!(r2["gpu:0"].gpu_util_pct, 30);
        assert_eq!(r2["gpu:0"].max_gpu_util_pct, Some(90));
        assert_eq!(r2["gpu:0"].max_mem_util_pct, Some(30));
        assert_eq!(r2["gpu:0"].window_samples, Some(3));
        assert!(r2["gpu:0"].processes.is_empty());

        // 70s later: t0 burst expired (>60s), window only has recent 0% sample
        let r3 = agg.record_and_aggregate(t0 + chrono::Duration::seconds(75), make(0, Some(0), 12000, vec![]));
        assert_eq!(r3["gpu:0"].gpu_util_pct, 0);
        assert_eq!(r3["gpu:0"].max_gpu_util_pct, Some(0));
        assert_eq!(r3["gpu:0"].window_samples, Some(1));
    }
}

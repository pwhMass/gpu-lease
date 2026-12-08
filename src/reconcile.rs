use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};

use crate::model::{ActionPayload, Lease, LeaseStatus};
use crate::nvidia::GpuProcess;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileMode {
    /// 只计算计划，不修改宿主机 systemd cgroups
    Audit,
    /// 真实执行 `systemctl set-property --runtime user-<UID>.slice`
    Enforce,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserSlicePlan {
    pub linux_username: String,
    pub uid: u32,
    pub kind: String,
    pub allowed_ids: Vec<String>,
    pub command_args: Vec<String>,
}

/// 通用资源隔离驱动 Trait：当前实现 GPU systemd cgroups v2，后续可扩展 CPU/内存/开发板等
pub trait ResourceDriver {
    fn kind(&self) -> &'static str;
    fn build_args(&self, uid: u32, allowed_ids: &[String]) -> Vec<String>;
    fn apply(&self, plan: &UserSlicePlan, mode: ReconcileMode) -> Result<()>;
}

pub struct GpuSystemdDriver;

impl ResourceDriver for GpuSystemdDriver {
    fn kind(&self) -> &'static str {
        "gpu"
    }

    fn build_args(&self, uid: u32, allowed_ids: &[String]) -> Vec<String> {
        let mut args = vec![
            "set-property".into(),
            "--runtime".into(),
            format!("user-{uid}.slice"),
            "DevicePolicy=closed".into(),
            "DeviceAllow=".into(),
            "DeviceAllow=char-pts rwm".into(),
            "DeviceAllow=char-tty rwm".into(),
            "DeviceAllow=char-console rwm".into(),
            "DeviceAllow=char-fuse rwm".into(),
        ];

        if !allowed_ids.is_empty() {
            args.push("DeviceAllow=/dev/nvidiactl rwm".into());
            args.push("DeviceAllow=/dev/nvidia-uvm rwm".into());
            args.push("DeviceAllow=/dev/nvidia-uvm-tools rwm".into());
            for gid in allowed_ids {
                args.push(format!("DeviceAllow=/dev/nvidia{gid} rwm"));
            }
        }
        args
    }

    fn apply(&self, plan: &UserSlicePlan, mode: ReconcileMode) -> Result<()> {
        if mode == ReconcileMode::Audit {
            return Ok(());
        }
        let status = Command::new("systemctl")
            .args(&plan.command_args)
            .status()
            .with_context(|| format!("failed to invoke systemctl for user-{}", plan.uid))?;
        if !status.success() {
            anyhow::bail!("systemctl exited with status {status}");
        }
        Ok(())
    }
}

/// 按用户聚合本机某类资源的所有有效租约并集，生成声明式调谐计划
pub fn build_node_reconcile_plan<D, F>(
    driver: &D,
    node: &str,
    active_leases: &[Lease],
    resolve_linux_user: F,
    resolve_uid: impl Fn(&str) -> Option<u32>,
) -> Vec<UserSlicePlan>
where
    D: ResourceDriver,
    F: Fn(&str, &str) -> String,
{
    let mut user_resources: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for lease in active_leases {
        if lease.node != node || lease.kind != driver.kind() {
            continue;
        }
        let linux_user = resolve_linux_user(&lease.platform_user, node);
        let entry = user_resources.entry(linux_user).or_default();
        if lease.status.allows_new_open() {
            for rid in &lease.resource_ids {
                entry.insert(rid.clone());
            }
        }
    }

    let mut plans = Vec::new();
    for (linux_username, ids_set) in user_resources {
        let Some(uid) = resolve_uid(&linux_username) else {
            continue;
        };
        let allowed_ids: Vec<String> = ids_set.into_iter().collect();
        let command_args = driver.build_args(uid, &allowed_ids);
        plans.push(UserSlicePlan {
            linux_username,
            uid,
            kind: driver.kind().into(),
            allowed_ids,
            command_args,
        });
    }
    plans
}

/// PIDs on any held GPU are protected, even if also present on an unleased GPU.
pub fn plan_gpu_evictions(
    node: &str,
    leases: &[Lease],
    processes: &[GpuProcess],
    now: DateTime<Utc>,
) -> Vec<u32> {
    let held: BTreeSet<_> = leases.iter()
        .filter(|lease| lease.node == node && lease.kind == "gpu"
            && !matches!(lease.status, LeaseStatus::Released | LeaseStatus::Queued)
            && now < lease.grace_ends_at)
        .flat_map(|lease| lease.resource_ids.iter().map(String::as_str))
        .collect();
    let protected: BTreeSet<_> = processes.iter()
        .filter(|process| held.contains(process.gpu_id.as_str()))
        .map(|process| process.pid)
        .collect();
    processes.iter()
        .map(|process| process.pid)
        .filter(|pid| *pid > 0 && !protected.contains(pid))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// 支持共享 GPU 的按 `(gpu_id, uid)` 精准清场计划：
/// - 若某卡没有任何未过宽限期的租约，该卡上的进程直接进入清场候选；
/// - 若某卡有活跃/宽限期租约（含共享卡场景），且能解析出进程 UID：仅放行在该卡上持有有效租约的 UID，
///   同一张共享卡上已到期/未获批的其他用户残留进程仍会被精准清理，绝不误杀同卡合法租户；
/// - 若无法解析进程 UID（如权限不足或进程已退出），只要该卡存在合法租约则保守放行，防止误杀。
pub fn plan_gpu_evictions_with_owners<F, U, P>(
    node: &str,
    leases: &[Lease],
    processes: &[GpuProcess],
    now: DateTime<Utc>,
    resolve_linux_user: F,
    resolve_user_uid: U,
    resolve_pid_uid: P,
) -> Vec<u32>
where
    F: Fn(&str, &str) -> String,
    U: Fn(&str) -> Option<u32>,
    P: Fn(u32) -> Option<u32>,
{
    plan_gpu_evictions_with_exempt_uids(
        node,
        leases,
        processes,
        now,
        &BTreeSet::new(),
        resolve_linux_user,
        resolve_user_uid,
        resolve_pid_uid,
    )
}

/// 进程归属解析结果：区分普通宿主机进程、受门禁托管的 Docker 容器与未托管存量容器
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessOwnership {
    /// 普通宿主机进程（按 Linux UID 判定）
    HostUid(u32),
    /// 通过 Docker GPU 门禁创建的容器（带有不可伪造的 `gpu-lease.owner` 标签）
    DockerOwned {
        owner_user: String,
        container_id: String,
    },
    /// 未打 `gpu-lease.owner` 标签或显式标记 `gpu-lease.exempt=true` 的容器（默认豁免，防止误杀存量/非 root 容器）
    DockerUnmanaged { container_id: String },
    /// 进程归属暂时无法识别（例如 `/proc/<pid>/cgroup` 或 `status` 不可读）：一律保守保护，防止误杀
    Unknown,
}

/// 精准清场计划：区分宿主机 PID 与受托管的过期 Docker 容器
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvictionPlan {
    pub pids: Vec<u32>,
    pub docker_containers: Vec<String>,
}

/// 同 `plan_gpu_evictions_with_owners`，但允许通过配置注入豁免驱逐的 UID 集合（如 `root` UID 0 或基础服务账号）
#[allow(clippy::too_many_arguments)]
pub fn plan_gpu_evictions_with_exempt_uids<F, U, P>(
    node: &str,
    leases: &[Lease],
    processes: &[GpuProcess],
    now: DateTime<Utc>,
    exempt_uids: &BTreeSet<u32>,
    resolve_linux_user: F,
    resolve_user_uid: U,
    resolve_pid_uid: P,
) -> Vec<u32>
where
    F: Fn(&str, &str) -> String,
    U: Fn(&str) -> Option<u32>,
    P: Fn(u32) -> Option<u32>,
{
    plan_gpu_evictions_with_ownership(
        node,
        leases,
        processes,
        now,
        exempt_uids,
        resolve_linux_user,
        resolve_user_uid,
        |pid| resolve_pid_uid(pid).map(ProcessOwnership::HostUid),
    )
    .pids
}

/// 容器感知的按 `(gpu_id, owner)` 精准清场计划：
/// - `DockerUnmanaged`（未经过门禁或标记豁免的 Docker 容器）：**无条件豁免**，彻底杜绝容器内非 root UID 导致的误杀；
/// - `DockerOwned`（门禁注入 `gpu-lease.owner` 的容器）：按 `owner_user` 核对租约——有租约则无条件放行（无论容器内 UID 是 0 还是 1000），过期后进入 `docker_containers` 精准停止；
/// - `HostUid`（裸机进程）：沿用原 `(gpu_id, uid)` + `exempt_uids` 逻辑。
#[allow(clippy::too_many_arguments)]
pub fn plan_gpu_evictions_with_ownership<F, U, O>(
    node: &str,
    leases: &[Lease],
    processes: &[GpuProcess],
    now: DateTime<Utc>,
    exempt_uids: &BTreeSet<u32>,
    resolve_linux_user: F,
    resolve_user_uid: U,
    resolve_pid_ownership: O,
) -> EvictionPlan
where
    F: Fn(&str, &str) -> String,
    U: Fn(&str) -> Option<u32>,
    O: Fn(u32) -> Option<ProcessOwnership>,
{
    let mut held_gpus: BTreeSet<&str> = BTreeSet::new();
    let mut held_gpu_uids: BTreeMap<&str, BTreeSet<u32>> = BTreeMap::new();
    let mut held_gpu_users: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();

    for lease in leases {
        if lease.node != node
            || lease.kind != "gpu"
            || matches!(lease.status, LeaseStatus::Released | LeaseStatus::Queued)
            || now >= lease.grace_ends_at
        {
            continue;
        }
        let linux_user = resolve_linux_user(&lease.platform_user, node);
        let owner_uid = resolve_user_uid(&linux_user);
        for rid in &lease.resource_ids {
            held_gpus.insert(rid.as_str());
            held_gpu_users
                .entry(rid.as_str())
                .or_default()
                .insert(linux_user.clone());
            if let Some(uid) = owner_uid {
                held_gpu_uids.entry(rid.as_str()).or_default().insert(uid);
            }
        }
    }

    let mut protected_pids: BTreeSet<u32> = BTreeSet::new();
    let mut protected_containers: BTreeSet<String> = BTreeSet::new();
    let mut candidate_containers: BTreeSet<String> = BTreeSet::new();
    let mut docker_pids: BTreeSet<u32> = BTreeSet::new();

    for process in processes {
        match resolve_pid_ownership(process.pid) {
            Some(ProcessOwnership::DockerUnmanaged { container_id }) => {
                // 未受门禁托管或显式豁免的 Docker 容器一律保护，防止误杀
                protected_pids.insert(process.pid);
                protected_containers.insert(container_id);
                docker_pids.insert(process.pid);
            }
            Some(ProcessOwnership::DockerOwned {
                owner_user,
                container_id,
            }) => {
                docker_pids.insert(process.pid);
                let allowed = held_gpus.contains(process.gpu_id.as_str())
                    && held_gpu_users
                        .get(process.gpu_id.as_str())
                        .is_some_and(|users| users.contains(&owner_user));
                if allowed {
                    protected_pids.insert(process.pid);
                    protected_containers.insert(container_id);
                } else {
                    candidate_containers.insert(container_id);
                }
            }
            Some(ProcessOwnership::HostUid(pid_uid)) if exempt_uids.contains(&pid_uid) => {
                // 配置化豁免名单（例如由 agent.env 的 GPU_LEASE_EVICT_EXEMPT_USERS 注入 root）
                protected_pids.insert(process.pid);
            }
            Some(ProcessOwnership::HostUid(pid_uid)) => {
                if !held_gpus.contains(process.gpu_id.as_str()) {
                    continue;
                }
                let allowed_uids = held_gpu_uids.get(process.gpu_id.as_str());
                if allowed_uids.is_some_and(|uids| uids.contains(&pid_uid)) {
                    protected_pids.insert(process.pid);
                }
            }
            Some(ProcessOwnership::Unknown) => {
                // 明确归属未知（读 cgroup/UID 失败）一律保守保护，避免误杀
                protected_pids.insert(process.pid);
            }
            None => {
                // 无法解析 PID 归属且该卡有合法租约时保守放行，避免误杀
                if held_gpus.contains(process.gpu_id.as_str()) {
                    protected_pids.insert(process.pid);
                }
            }
        }
    }

    let pids = processes
        .iter()
        .map(|process| process.pid)
        .filter(|pid| *pid > 0 && !protected_pids.contains(pid) && !docker_pids.contains(pid))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let docker_containers = candidate_containers
        .into_iter()
        .filter(|cid| !protected_containers.contains(cid))
        .collect();

    EvictionPlan {
        pids,
        docker_containers,
    }
}

/// 将用户本机租约状态原子写入 `<dir>/<linux_user>.json`，供 `gpu-lease-wait` 监听
pub fn write_user_lease_state(
    dir: impl AsRef<Path>,
    linux_user: &str,
    payloads: &[ActionPayload],
    now: DateTime<Utc>,
) -> Result<()> {
    let dir = dir.as_ref();
    fs::create_dir_all(dir)?;
    let path = dir.join(format!("{linux_user}.json"));
    let tmp = dir.join(format!(".{linux_user}.json.tmp"));

    let doc = serde_json::json!({
        "updated_at": now.to_rfc3339(),
        "user": linux_user,
        "leases": payloads,
    });
    fs::write(&tmp, serde_json::to_vec_pretty(&doc)?)?;
    if let Err(err) = fs::rename(&tmp, &path) {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    Ok(())
}

/// 将用户当前在本机获批的 GPU 列表写入 `<dir>/<linux_user>.env`（供 `/etc/profile.d/gpu-lease-env.sh` 无感同步 `CUDA_VISIBLE_DEVICES`）
pub fn write_user_env_file(
    dir: impl AsRef<Path>,
    linux_user: &str,
    allowed_gpus: &[String],
) -> Result<()> {
    let dir = dir.as_ref();
    fs::create_dir_all(dir)?;
    let path = dir.join(format!("{linux_user}.env"));
    let tmp = dir.join(format!(".{linux_user}.env.tmp"));

    let content = if allowed_gpus.is_empty() {
        "export CUDA_VISIBLE_DEVICES=\"\"\n".to_string()
    } else {
        format!("export CUDA_VISIBLE_DEVICES=\"{}\"\n", allowed_gpus.join(","))
    };
    fs::write(&tmp, content)?;
    if let Err(err) = fs::rename(&tmp, &path) {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{LeaseStatus, Priority};
    use chrono::Duration;

    #[test]
    fn test_multi_lease_union_and_grace_revocation() {
        let now = Utc::now();
        let leases = vec![
            Lease {
                lease_id: "ls_1".into(),
                platform_user: "zhangsan".into(),
                node: "node-a".into(),
                kind: "gpu".into(),
                resource_ids: vec!["0".into()],
                priority: Priority::Normal,
                share_mode: crate::model::ShareMode::Exclusive,
                vram_gb: None,
                status: LeaseStatus::GracePeriod,
                task_name: "old".into(),
                created_at: now,
                expires_at: now,
                grace_ends_at: now + Duration::minutes(10),
            },
            Lease {
                lease_id: "ls_2".into(),
                platform_user: "zhangsan".into(),
                node: "node-a".into(),
                kind: "gpu".into(),
                resource_ids: vec!["2".into(), "3".into()],
                priority: Priority::Normal,
                share_mode: crate::model::ShareMode::Exclusive,
                vram_gb: None,
                status: LeaseStatus::Active,
                task_name: "new".into(),
                created_at: now,
                expires_at: now + Duration::hours(2),
                grace_ends_at: now + Duration::hours(2),
            },
        ];

        let driver = GpuSystemdDriver;
        let plans = build_node_reconcile_plan(
            &driver,
            "node-a",
            &leases,
            |u, _| u.to_string(),
            |_| Some(1001),
        );
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].allowed_ids, vec!["2", "3"]);
        assert!(plans[0]
            .command_args
            .contains(&"DeviceAllow=/dev/nvidia2 rwm".to_string()));
        assert!(!plans[0]
            .command_args
            .contains(&"DeviceAllow=/dev/nvidia0 rwm".to_string()));
    }

    #[test]
    fn test_configurable_evict_exempt_uids_protects_root_and_evicts_others() {
        let now = Utc::now();
        let procs = vec![
            GpuProcess {
                gpu_id: "0".into(),
                pid: 100,
                used_mem_mib: 1024,
            },
            GpuProcess {
                gpu_id: "0".into(),
                pid: 200,
                used_mem_mib: 512,
            },
        ];
        let mut exempt = BTreeSet::new();
        exempt.insert(0u32);
        let to_evict = plan_gpu_evictions_with_exempt_uids(
            "node-a",
            &[],
            &procs,
            now,
            &exempt,
            |u, _| u.to_string(),
            |_| None,
            |pid| match pid {
                100 => Some(0),
                200 => Some(1001),
                _ => None,
            },
        );
        assert_eq!(to_evict, vec![200]);
    }

    #[test]
    fn test_queued_leases_do_not_protect_processes_from_eviction() {
        let now = Utc::now();
        let queued = Lease {
            lease_id: "ls_queued".into(),
            platform_user: "alice".into(),
            node: "node-a".into(),
            kind: "gpu".into(),
            resource_ids: vec!["0".into()],
            priority: Priority::Normal,
            share_mode: crate::model::ShareMode::Exclusive,
            vram_gb: None,
            status: LeaseStatus::Queued,
            task_name: "waiting".into(),
            created_at: now,
            expires_at: now + Duration::hours(1),
            grace_ends_at: now + Duration::hours(1),
        };
        let procs = vec![
            GpuProcess {
                gpu_id: "0".into(),
                pid: 301,
                used_mem_mib: 1024,
            },
            GpuProcess {
                gpu_id: "0".into(),
                pid: 302,
                used_mem_mib: 512,
            },
        ];

        // plan_gpu_evictions must NOT treat a QUEUED lease as holding GPU 0
        let evicted_basic =
            plan_gpu_evictions("node-a", std::slice::from_ref(&queued), &procs, now);
        assert_eq!(evicted_basic, vec![301, 302]);

        // plan_gpu_evictions_with_ownership must NOT protect host UID or DockerOwned container of queued user
        let plan = plan_gpu_evictions_with_ownership(
            "node-a",
            std::slice::from_ref(&queued),
            &procs,
            now,
            &BTreeSet::new(),
            |u, _| u.to_string(),
            |u| (u == "alice").then_some(1001),
            |pid| match pid {
                301 => Some(ProcessOwnership::HostUid(1001)),
                302 => Some(ProcessOwnership::DockerOwned {
                    owner_user: "alice".into(),
                    container_id: "cid_alice".into(),
                }),
                _ => None,
            },
        );
        assert_eq!(plan.pids, vec![301]);
        assert_eq!(plan.docker_containers, vec!["cid_alice".to_string()]);
    }
}

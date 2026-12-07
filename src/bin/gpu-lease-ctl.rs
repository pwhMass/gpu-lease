use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::Result;
use chrono::Utc;
use clap::{Parser, Subcommand};

use gpu_lease::model::{ActionPayload, Priority, RequestParams, Resource, ShareMode};
use gpu_lease::store::LeaseStore;

#[derive(Parser)]
#[command(name = "gpu-lease-ctl", about = "Lightweight resource/GPU lease control CLI")]
struct Cli {
    #[arg(long, default_value = "/tmp/gpu-lease.db")]
    db: PathBuf,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// 写入 1 台 4 卡 PRO 6000 演示拓扑（sw0: 0,1; sw1: 2,3）
    SeedDemo,
    /// 写入贴合典型多机实验室结构的演示拓扑（gpu-workstation-1 + gpu-node-1..5）
    SeedLab,
    /// 创建或更新平台用户与个人 Token（仅存 SHA-256 哈希）
    AddUser {
        platform_user: String,
        #[arg(long)]
        token: String,
        #[arg(long, default_value_t = false)]
        admin: bool,
        #[arg(long, default_value_t = 4)]
        max_concurrent: usize,
        #[arg(long)]
        webhook_url: Option<String>,
    },
    /// 绑定平台用户到某节点的 Linux 用户名
    Bind {
        platform_user: String,
        node: String,
        linux_username: String,
    },
    /// 申请资源租约
    Request {
        #[arg(long)]
        user: String,
        #[arg(long, default_value = "gpu")]
        kind: String,
        #[arg(long)]
        count: Option<usize>,
        #[arg(long, default_value_t = 2.0)]
        hours: f64,
        #[arg(long, default_value = "normal")]
        priority: String,
        #[arg(long, default_value = "experiment")]
        task: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        node: Option<String>,
        /// 精确指定卡号（逗号分隔，例如 "0" 或 "0,2"，需配合 --node）
        #[arg(long)]
        resource_ids: Option<String>,
        /// 占用模式：exclusive（整卡独占，默认）或 shared（按显存预算共享）
        #[arg(long, default_value = "exclusive")]
        share_mode: String,
        /// shared 模式下的预计显存预算（GB，可选）
        #[arg(long)]
        vram_gb: Option<u32>,
        #[arg(long)]
        idempotency_key: Option<String>,
    },
    /// 查询租约历史（含已释放）
    History {
        #[arg(long)]
        user: Option<String>,
        #[arg(long)]
        node: Option<String>,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long, default_value_t = 30)]
        limit: usize,
    },
    /// 续约
    Renew {
        lease_id: String,
        #[arg(long, default_value_t = 1.0)]
        add_hours: f64,
    },
    /// 主动释放租约
    Release { lease_id: String },
    /// 推进一次租约状态机（预警 / 宽限期 / 超时释放）
    Tick,
    /// 查看全集群资源与活跃租约概览
    Overview {
        #[arg(long)]
        kind: Option<String>,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut store = LeaseStore::open(&cli.db)?;
    let now = Utc::now();

    match cli.cmd {
        Cmd::SeedDemo => {
            for (gid, topo) in [("0", "sw0"), ("1", "sw0"), ("2", "sw1"), ("3", "sw1")] {
                let mut labels = BTreeMap::new();
                labels.insert("model".into(), "RTX-PRO-6000".into());
                labels.insert("vram_gb".into(), "96".into());
                store.upsert_resource(&Resource {
                    node: "node-a".into(),
                    kind: "gpu".into(),
                    resource_id: gid.into(),
                    labels,
                    topo_group: topo.into(),
                })?;
            }
            println!(r#"{{"seeded": true, "node": "node-a", "kind": "gpu", "count": 4}}"#);
        }
        Cmd::SeedLab => {
            let mut pro_labels = BTreeMap::new();
            pro_labels.insert("model".into(), "NVIDIA RTX PRO 6000 Blackwell".into());
            pro_labels.insert("vram_gb".into(), "96".into());
            store.upsert_resource(&Resource {
                node: "gpu-workstation-1".into(),
                kind: "gpu".into(),
                resource_id: "0".into(),
                labels: pro_labels,
                topo_group: "sw0".into(),
            })?;
            for i in 1..=5 {
                let mut labels = BTreeMap::new();
                labels.insert("model".into(), "NVIDIA GeForce RTX 5060 Ti".into());
                labels.insert("vram_gb".into(), "16".into());
                store.upsert_resource(&Resource {
                    node: format!("gpu-node-{i}"),
                    kind: "gpu".into(),
                    resource_id: "0".into(),
                    labels,
                    topo_group: "sw0".into(),
                })?;
            }
            println!(r#"{{"seeded": true, "nodes": 6}}"#);
        }
        Cmd::AddUser {
            platform_user,
            token,
            admin,
            max_concurrent,
            webhook_url,
        } => {
            store.upsert_user(
                &platform_user,
                &token,
                admin,
                max_concurrent,
                webhook_url.as_deref(),
                now,
            )?;
            println!(
                "{}",
                serde_json::json!({
                    "ok": true,
                    "platform_user": platform_user,
                    "is_admin": admin,
                    "max_concurrent": max_concurrent
                })
            );
        }
        Cmd::Bind {
            platform_user,
            node,
            linux_username,
        } => {
            store.bind_user_node(&platform_user, &node, &linux_username)?;
            println!(
                "{}",
                serde_json::json!({
                    "bound": true,
                    "platform_user": platform_user,
                    "node": node,
                    "linux_username": linux_username
                })
            );
        }
        Cmd::Request {
            user,
            kind,
            count,
            hours,
            priority,
            task,
            model,
            node,
            resource_ids,
            share_mode,
            vram_gb,
            idempotency_key,
        } => {
            let parsed_share_mode = ShareMode::parse(&share_mode).ok_or_else(|| {
                anyhow::anyhow!(
                    "invalid --share-mode '{share_mode}': expected 'exclusive' or 'shared'"
                )
            })?;
            let mut label_selector = BTreeMap::new();
            if let Some(m) = model {
                label_selector.insert("model".into(), m);
            }
            let parsed_ids = resource_ids.map(|s| {
                s.split(',')
                    .map(|x| x.trim().to_string())
                    .filter(|x| !x.is_empty())
                    .collect::<Vec<_>>()
            });
            let resolved_count = count.unwrap_or_else(|| {
                parsed_ids
                    .as_ref()
                    .filter(|ids| !ids.is_empty())
                    .map_or(1, Vec::len)
            });
            let outcome = store.request_lease(
                &RequestParams {
                    platform_user: user,
                    kind,
                    count: resolved_count,
                    duration_secs: (hours * 3600.0) as i64,
                    priority: Priority::parse(&priority),
                    task_name: task,
                    label_selector,
                    preferred_node: node,
                    resource_ids: parsed_ids,
                    share_mode: parsed_share_mode,
                    vram_gb,
                    idempotency_key,
                    wait_if_busy: false,
                    queue_ttl_secs: None,
                },
                now,
            )?;
            println!("{}", serde_json::to_string_pretty(&outcome)?);
        }
        Cmd::History {
            user,
            node,
            kind,
            limit,
        } => {
            let hist = store.list_lease_history(
                user.as_deref(),
                node.as_deref(),
                kind.as_deref(),
                limit,
            )?;
            println!("{}", serde_json::to_string_pretty(&hist)?);
        }
        Cmd::Renew {
            lease_id,
            add_hours,
        } => {
            let lease = store.renew_lease(&lease_id, (add_hours * 3600.0) as i64, now)?;
            println!("{}", serde_json::to_string_pretty(&lease)?);
        }
        Cmd::Release { lease_id } => {
            let released = store.release_lease(&lease_id)?;
            println!("{}", serde_json::json!({"lease_id": lease_id, "released": released}));
        }
        Cmd::Tick => {
            let moved = store.tick(now)?;
            let payloads: Vec<ActionPayload> = moved
                .iter()
                .map(|l| ActionPayload::from_lease(l, now, true))
                .collect();
            println!("{}", serde_json::to_string_pretty(&payloads)?);
        }
        Cmd::Overview { kind } => {
            let resources = store.list_resources(kind.as_deref())?;
            let leases = store.list_active_leases()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "resources": resources,
                    "active_leases": leases,
                }))?
            );
        }
    }
    Ok(())
}

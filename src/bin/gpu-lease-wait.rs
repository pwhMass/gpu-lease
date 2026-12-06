use std::fs;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use serde::Deserialize;

use gpu_lease::model::ActionPayload;

#[derive(Parser)]
#[command(
    name = "gpu-lease-wait",
    about = "Background watcher for AI Agents: blocks until lease needs attention, then prints actionable JSON and exits."
)]
struct Cli {
    /// 宿主机租约状态文件，例如 /run/gpu-leases/<user>.json
    #[arg(long)]
    lease_file: PathBuf,

    /// 要监听的 lease_id
    #[arg(long)]
    lease_id: String,

    /// 轮询间隔（秒）
    #[arg(long, default_value_t = 2)]
    poll_secs: u64,
}

#[derive(Deserialize)]
struct LeaseStateFile {
    leases: Vec<ActionPayload>,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let sleep_dur = Duration::from_secs(cli.poll_secs.max(1));

    loop {
        if let Ok(raw) = fs::read_to_string(&cli.lease_file) {
            if let Ok(doc) = serde_json::from_str::<LeaseStateFile>(&raw) {
                match doc.leases.into_iter().find(|l| l.lease_id == cli.lease_id) {
                    Some(payload) if payload.event.requires_agent_attention() => {
                        println!("{}", serde_json::to_string_pretty(&payload)?);
                        return Ok(());
                    }
                    None => {
                        println!(
                            "{}",
                            serde_json::json!({
                                "event": "RELEASED",
                                "lease_id": cli.lease_id,
                                "next_actions": ["Lease no longer present in state file; exiting watcher."]
                            })
                        );
                        return Ok(());
                    }
                    Some(_) => {}
                }
            }
        }
        thread::sleep(sleep_dur);
    }
}

mod common;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::io::Read;
use std::path::Path;

use chrono::Duration;
use common::{lease, now, TestDir};
use gpu_lease::model::{ActionPayload, LeaseStatus::*, NodeSyncResponse};
use gpu_lease::nvidia::{parse_compute_apps, parse_gpu_list, parse_topo_groups, GpuProcess};
use gpu_lease::reconcile::{
    build_node_reconcile_plan, plan_gpu_evictions, write_user_env_file, write_user_lease_state,
    GpuSystemdDriver,
};
use serde_json::{json, Value};

#[test]
fn inventory_and_compute_rows_agree_on_a_mixed_crlf_fixture() {
    let mut inventory = String::from(
        "0, GPU-rtx, NVIDIA GeForce RTX 5060 Ti, 16311\r\n\
         1, GPU-pro, NVIDIA RTX PRO 6000 Blackwell (Workstation Edition), 97887\r\n\
         2, GPU-na, NVIDIA Engineering Sample [Édition #2] + Lab, [N/A]\r\n",
    );
    for gpu in 0..8 {
        write!(
            inventory,
            "{}, GPU-h{gpu}, NVIDIA H100 80GB HBM3, 81559\r\n",
            gpu + 3
        )
        .unwrap();
    }
    let cards = parse_gpu_list(&inventory);
    assert_eq!(cards.len(), 11);
    assert_eq!(
        cards.iter().map(|gpu| gpu.vram_gb).collect::<Vec<_>>(),
        [16, 96, 0, 80, 80, 80, 80, 80, 80, 80, 80]
    );
    assert_eq!(
        cards[2].name,
        "NVIDIA Engineering Sample [Édition #2] + Lab"
    );

    let uuid_map = cards.into_iter().map(|gpu| (gpu.uuid, gpu.index)).collect();
    let mut apps = String::new();
    let mut expected = Vec::new();
    for i in 0..128 {
        let gpu = i % 8;
        let pid = 40_000 + i;
        write!(apps, " GPU-h{gpu}, {pid}, {}\r\n", 512 + i).unwrap();
        expected.push(process(&(gpu + 3).to_string(), pid, 512 + i));
    }
    apps.push_str(
        "GPU-rtx,40000,[N/A]\r\nGPU-h0,40000,512\r\nGPU-pro,4294967295,0\r\n\
         GPU-pro,4294967296,20\r\nGPU-h1,-1,16\r\nGPU-missing,40000,1\r\nGPU-h2,5\r\n",
    );
    expected.extend([
        process("0", 40_000, 0),
        process("3", 40_000, 512),
        process("1", u32::MAX, 0),
    ]);
    assert_eq!(parse_compute_apps(&apps, &uuid_map), expected);
}

fn process(gpu_id: &str, pid: u32, used_mem_mib: u32) -> GpuProcess {
    GpuProcess {
        gpu_id: gpu_id.into(),
        pid,
        used_mem_mib,
    }
}

#[test]
fn inventory_accepts_a_quoted_model_name_with_a_comma() {
    let cards = parse_gpu_list("0,GPU-test,\"NVIDIA Test Board, rev. B\",1024\r\n");
    assert_eq!(
        (cards[0].name.as_str(), cards[0].vram_gb),
        ("NVIDIA Test Board, rev. B", 1)
    );
}

#[test]
fn topology_matrix_ignores_network_columns_and_accepts_nvlink_widths() {
    for (size, group_size, link) in [(1, 1, "PIX"), (4, 2, "NV4"), (8, 4, "NV12"), (8, 8, "NV18")] {
        let mut topo = String::new();
        // Rotate the columns so a position-based parser cannot infer the GPU IDs.
        let columns = (0..size).map(|col| (col + 1) % size);
        for col in columns.clone() {
            write!(topo, "\t\x1b[1;36mGPU{col}\x1b[0m").unwrap();
        }
        topo.push_str("\tNIC0\tNIC1\tCPU Affinity\tNUMA Affinity\tGPU NUMA ID\r\n");
        for row in (0..size).rev() {
            let group = row / group_size;
            write!(topo, "GPU{row}").unwrap();
            for col in columns.clone() {
                let cell = if col == row {
                    "X"
                } else if col / group_size == group {
                    link
                } else {
                    "SYS"
                };
                write!(topo, "\t\x1b[38;5;45m{cell}\x1b[0m").unwrap();
            }
            write!(topo, "\tPIX\tPHB\t0-31,64-95\t{group}\tN/A\r\n").unwrap();
        }
        for nic in 0..2 {
            write!(topo, "NIC{nic}{}\tX\tPIX\r\n", "\tPIX".repeat(size)).unwrap();
        }
        topo.push_str(
            "\r\nLegend:\r\n  X = Self\r\n  NV# = Bonded NVLinks\r\n\
             NIC Legend:\r\n  NIC0: mlx5_0\r\n  NIC1: mlx5_1\r\n",
        );
        let expected: BTreeMap<_, _> = (0..size)
            .map(|id| (id.to_string(), format!("sw{}", id / group_size)))
            .collect();
        assert_eq!(parse_topo_groups(&topo), expected, "{size} GPUs, {link}");
    }
}

#[test]
fn reconcile_churn_keeps_device_and_per_user_state_in_sync_across_ticks() {
    let scratch = TestDir::new();
    let dir = scratch.join("state");
    let mut first = lease("alice", Active, &["2", "0"]);
    let mut second = lease("alice", ExpiringSoon, &["3", "2"]);
    second.lease_id = "lease-alice-next".into();
    let mut bob = lease("bob", GracePeriod, &["1"]);
    bob.expires_at = now();
    let driver = GpuSystemdDriver;

    for (tick, alice_ids, bob_ids, alice_events, bob_events) in [
        (
            0,
            &["0", "2", "3"][..],
            &[][..],
            &["ACTIVE", "EXPIRING_SOON"][..],
            &["GRACE_PERIOD"][..],
        ),
        (
            1,
            &["2", "3"][..],
            &["0", "1"][..],
            &["GRACE_PERIOD", "ACTIVE"][..],
            &["ACTIVE"][..],
        ),
        (
            2,
            &[][..],
            &["0", "1"][..],
            &["RELEASED", "GRACE_PERIOD"][..],
            &["EXPIRING_SOON"][..],
        ),
    ] {
        let time = now() + Duration::seconds(tick * 30);
        if tick == 1 {
            first.status = GracePeriod;
            second.status = Active;
            second.expires_at = time + Duration::seconds(15);
            bob = lease("bob", Active, &["1", "0"]);
            bob.expires_at = time + Duration::seconds(60);
        }
        if tick == 2 {
            first.status = Released;
            second.status = GracePeriod;
            bob.status = ExpiringSoon;
        }
        let leases = [first.clone(), second.clone(), bob.clone()];
        let plans = build_node_reconcile_plan(
            &driver,
            "alpha",
            &leases,
            |user, _| format!("local-{user}"),
            |user| match user {
                "local-alice" => Some(7101),
                "local-bob" => Some(7102),
                _ => None,
            },
        );
        assert_eq!(plans.len(), 2);
        for ((plan, user), (ids, events, uid)) in plans
            .iter()
            .zip(["alice", "bob"])
            .zip([(alice_ids, alice_events, 7101), (bob_ids, bob_events, 7102)])
        {
            assert_eq!(plan.linux_username, format!("local-{user}"));
            assert_eq!(plan.uid, uid);
            assert_eq!(plan.allowed_ids, ids);
            assert_eq!(
                plan.command_args[..5],
                [
                    "set-property",
                    "--runtime",
                    &format!("user-{uid}.slice"),
                    "DevicePolicy=closed",
                    "DeviceAllow="
                ]
            );
            let mut devices = Vec::new();
            if !ids.is_empty() {
                devices.extend(["nvidiactl", "nvidia-uvm", "nvidia-uvm-tools"].map(str::to_string));
            }
            devices.extend(ids.iter().map(|id| format!("nvidia{id}")));
            assert_eq!(
                plan.command_args
                    .iter()
                    .filter(|arg| arg.starts_with("DeviceAllow=/dev/"))
                    .cloned()
                    .collect::<Vec<_>>(),
                devices
                    .iter()
                    .map(|dev| format!("DeviceAllow=/dev/{dev} rwm"))
                    .collect::<Vec<_>>()
            );
            let payloads: Vec<_> = leases
                .iter()
                .filter(|lease| lease.platform_user == user)
                .map(|lease| ActionPayload::from_lease(lease, time, true))
                .collect();
            write_user_env_file(&dir, &plan.linux_username, &plan.allowed_ids).unwrap();
            write_user_lease_state(&dir, &plan.linux_username, &payloads, time).unwrap();
            let doc = read_state(&dir, &plan.linux_username);
            assert_eq!(doc["updated_at"], time.to_rfc3339());
            assert_eq!(doc["user"], plan.linux_username);
            assert_eq!(doc["leases"], serde_json::to_value(payloads).unwrap());
            let actual_events: Vec<_> = doc["leases"]
                .as_array()
                .unwrap()
                .iter()
                .map(|lease| lease["event"].as_str().unwrap())
                .collect();
            assert_eq!(actual_events, events);
            assert_eq!(
                fs::read_to_string(dir.join(format!("{}.env", plan.linux_username))).unwrap(),
                format!("export CUDA_VISIBLE_DEVICES=\"{}\"\n", ids.join(","))
            );
        }
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 4, "tick {tick}");
    }
}

fn read_state(dir: &Path, user: &str) -> Value {
    serde_json::from_slice(&fs::read(dir.join(format!("{user}.json"))).unwrap()).unwrap()
}

#[test]
fn eviction_recomputes_process_protection_at_each_lease_deadline() {
    let mut kept = lease("alice", Active, &["0"]);
    kept.grace_ends_at = now() + Duration::seconds(60);
    let mut ending = lease("alice", GracePeriod, &["1"]);
    ending.grace_ends_at = now() + Duration::seconds(30);
    let mut cpu = lease("bob", Active, &["3"]);
    cpu.kind = "cpu".into();
    let leases = [kept, ending, lease("bob", Released, &["2"]), cpu];
    let rows = [
        process("1", 2102, 32), // Same user as PID 2101, but only on the expiring GPU.
        process("0", 2101, 64),
        process("1", 2101, 64),
        process("2", 2103, 64),
        process("3", 2103, 64),
        process("3", 2104, 64),
    ];
    for (seconds, expected) in [
        (29, &[2103, 2104][..]),
        (30, &[2102, 2103, 2104][..]),
        (60, &[2101, 2102, 2103, 2104][..]),
    ] {
        assert_eq!(
            plan_gpu_evictions("alpha", &leases, &rows, now() + Duration::seconds(seconds)),
            expected
        );
    }
}

#[test]
fn atomic_replacement_keeps_open_readers_on_the_previous_snapshot() {
    let scratch = TestDir::new();
    let dir = scratch.join("state");
    let payload = ActionPayload::from_lease(&lease("alice", Active, &["7"]), now(), true);
    write_user_lease_state(&dir, "alice", &[payload], now()).unwrap();
    write_user_env_file(&dir, "alice", &["7".into()]).unwrap();
    let mut old_json = fs::File::open(dir.join("alice.json")).unwrap();
    let mut old_env = fs::File::open(dir.join("alice.env")).unwrap();

    let next_tick = now() + Duration::seconds(1);
    write_user_lease_state(&dir, "alice", &[], next_tick).unwrap();
    write_user_env_file(&dir, "alice", &[]).unwrap();

    let mut content = String::new();
    old_json.read_to_string(&mut content).unwrap();
    let old_doc: Value = serde_json::from_str(&content).unwrap();
    assert_eq!(old_doc["leases"][0]["resource_ids"], json!(["7"]));
    assert_eq!(old_doc["updated_at"], now().to_rfc3339());
    content.clear();
    old_env.read_to_string(&mut content).unwrap();
    assert_eq!(content, "export CUDA_VISIBLE_DEVICES=\"7\"\n");
    assert_eq!(read_state(&dir, "alice")["leases"], json!([]));
    assert_eq!(
        fs::read_to_string(dir.join("alice.env")).unwrap(),
        "export CUDA_VISIBLE_DEVICES=\"\"\n"
    );
    assert_eq!(fs::read_dir(dir).unwrap().count(), 2);
}

#[test]
fn rename_failure_cleans_up_both_state_file_temporaries() {
    let scratch = TestDir::new();
    let dir = scratch.join("state");
    fs::create_dir_all(dir.join("alice.json")).unwrap();
    fs::create_dir(dir.join("alice.env")).unwrap();
    assert!(write_user_lease_state(&dir, "alice", &[], now()).is_err());
    assert!(write_user_env_file(&dir, "alice", &[]).is_err());
    let leftover: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".tmp"))
        .collect();
    assert!(leftover.is_empty(), "leftover files: {leftover:?}");
}

#[test]
fn model_round_trips_extreme_wire_dates_empty_vectors_and_escaped_text() {
    let mut wire = json!({
        "node": "alpha-🧪",
        "server_time": "9999-12-31T23:59:59.999999999Z",
        "linux_user_map": {},
        "active_leases": [{
            "lease_id": "lease-\"实验\"\\\n",
            "platform_user": "用户\tα",
            "node": "alpha-🧪",
            "kind": "gpu",
            "resource_ids": [],
            "priority": "NORMAL",
            "status": "ACTIVE",
            "task_name": "checkpoints/训练\n\"best\"\\\u{0000}",
            "created_at": "0001-01-01T00:00:00.000000001Z",
            "expires_at": "9999-12-31T23:59:58Z",
            "grace_ends_at": "9999-12-31T23:59:59.999999999Z"
        }]
    });
    let mut expected = wire.clone();
    expected["active_leases"][0]["share_mode"] = json!("EXCLUSIVE");
    wire["future_fields"] = json!({"revision": 2});
    wire["active_leases"][0]["future_fields"] = json!([false, null]);
    let decoded: NodeSyncResponse = serde_json::from_value(wire).unwrap();
    let old = decoded.active_leases[0].created_at;
    let action = ActionPayload::from_lease(&decoded.active_leases[0], old, false);
    assert!(action.resource_ids.is_empty());
    assert!(action.next_actions.is_empty());
    assert!(action.grace_remaining_seconds > 300_000_000_000);
    assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
    let mut empty = expected;
    empty["active_leases"] = json!([]);
    let decoded: NodeSyncResponse = serde_json::from_value(empty.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), empty);
}

#[cfg(unix)]
mod agent_ticks {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::process::{Child, Command, Stdio};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{routing::post, Json, Router};
    use tokio::sync::Notify;
    use tokio::time::timeout;

    struct Agent(Child);

    impl Drop for Agent {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    async fn run_agent_ticks(root: &Path, mode: &str) {
        fs::create_dir_all(root).unwrap();
        // A private PATH keeps every external command confined to these stubs.
        for (name, script) in [
            ("id", "#!/bin/sh\nprintf '%s\\n' 7101\n"),
            (
                "systemctl",
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$MOCK_SYSTEMCTL_LOG\"\n",
            ),
        ] {
            let path = root.join(name);
            fs::write(&path, script).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let ticks = std::sync::Arc::new(AtomicUsize::new(0));
        let two_ticks_done = std::sync::Arc::new(Notify::new());
        let app = Router::new().route(
            "/api/node/sync",
            post({
                let two_ticks_done = two_ticks_done.clone();
                move || {
                    let tick = ticks.fetch_add(1, Ordering::Relaxed);
                    let two_ticks_done = two_ticks_done.clone();
                    async move {
                        if tick >= 2 {
                            // The agent only sends this request after it finished the first two ticks.
                            two_ticks_done.notify_one();
                        }
                        Json(NodeSyncResponse {
                            node: "alpha".into(),
                            server_time: now() + Duration::seconds(tick as i64),
                            active_leases: if tick == 0 {
                                vec![lease("alice", Active, &["0"])]
                            } else {
                                vec![]
                            },
                            linux_user_map: [("alice".into(), "local-alice".into())].into(),
                        })
                    }
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let agent = Agent(
            Command::new(env!("CARGO_BIN_EXE_gpu-lease-agent"))
                .args(["--server", &url, "--token", "fixture", "--node", "alpha"])
                .args(["--mock-gpus", "1", "--interval-secs", "1", "--mode", mode])
                .arg("--state-dir")
                .arg(root.join("state"))
                .env("PATH", root)
                .env("NO_PROXY", "127.0.0.1")
                .env("MOCK_SYSTEMCTL_LOG", root.join("systemctl.log"))
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let completed = timeout(
            std::time::Duration::from_secs(10),
            two_ticks_done.notified(),
        )
        .await;
        drop(agent);
        server.abort();
        completed.expect("agent never finished the two scripted ticks");
    }

    #[tokio::test]
    async fn agent_revokes_stale_user_and_clears_their_state_after_disappearance() {
        let scratch = TestDir::new();
        let root = scratch.join("agent");
        run_agent_ticks(&root, "enforce").await;

        let log = fs::read_to_string(root.join("systemctl.log")).unwrap();
        let commands: Vec<_> = log.lines().collect();
        assert_eq!(commands.len(), 2);
        assert!(commands[0].contains("DeviceAllow=/dev/nvidia0 rwm"));
        assert!(commands[1].starts_with(
            "set-property --runtime user-7101.slice DevicePolicy=closed DeviceAllow="
        ));
        assert!(!commands[1].contains("/dev/nvidia"));

        let state = root.join("state");
        assert_eq!(
            fs::read_to_string(state.join("local-alice.env")).unwrap(),
            "export CUDA_VISIBLE_DEVICES=\"\"\n"
        );
        let doc = read_state(&state, "local-alice");
        assert_eq!(doc["leases"], json!([]));
        assert_eq!(
            doc["updated_at"],
            (now() + Duration::seconds(1)).to_rfc3339()
        );
        assert_eq!(fs::read_dir(state).unwrap().count(), 2);
    }

    #[tokio::test]
    async fn audit_updates_lease_json_for_wait_without_touching_env_or_systemctl() {
        let scratch = TestDir::new();
        let root = scratch.join("agent");
        let state = root.join("state");
        fs::create_dir_all(&state).unwrap();
        let json = state.join("local-alice.json");
        let env = state.join("local-alice.env");
        fs::write(&json, "{}\n").unwrap();
        fs::write(&env, "export CUDA_VISIBLE_DEVICES=\"7\"\n").unwrap();

        run_agent_ticks(&root, "audit").await;

        assert!(!root.join("systemctl.log").exists());
        assert_eq!(
            fs::read_to_string(env).unwrap(),
            "export CUDA_VISIBLE_DEVICES=\"7\"\n"
        );
        let doc = read_state(&state, "local-alice");
        assert_eq!(doc["user"], "local-alice");
        assert_eq!(doc["leases"], json!([]));
        assert_eq!(
            doc["updated_at"],
            (now() + Duration::seconds(1)).to_rfc3339()
        );
        assert_eq!(fs::read_dir(state).unwrap().count(), 2);
    }
}

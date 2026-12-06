mod common;

use std::fs;

use common::{lease, now, TestDir};
use gpu_lease::model::{ActionPayload, LeaseStatus::*};
use gpu_lease::nvidia::{evict_pids_gracefully, GpuProcess};
use gpu_lease::reconcile::*;
use serde_json::{json, Value};

#[test]
fn plans_merge_bindings_by_linux_user_and_filter_node_kind_and_missing_uid() {
    let mut remote = lease("alice", Active, &["9"]);
    remote.node = "beta".into();
    let mut npu = lease("alice", Active, &["8"]);
    npu.kind = "npu".into();
    let leases = [
        lease("alice", Active, &["2", "0"]),
        lease("alias", ExpiringSoon, &["2", "4"]),
        lease("bob", GracePeriod, &["1"]),
        lease("bob", Preempted, &["3"]),
        lease("missing", Active, &["6"]),
        remote,
        npu,
    ];
    let driver = GpuSystemdDriver;
    let plans = build_node_reconcile_plan(&driver, "alpha", &leases,
        |user, node| {
            assert_eq!(node, "alpha");
            if matches!(user, "alice" | "alias") { "alice-local".into() } else { user.into() }
        },
        |user| match user { "alice-local" => Some(1001), "bob" => Some(2001), _ => None }
    );
    assert_eq!(plans.len(), 2);
    assert_eq!(plans[0].linux_username, "alice-local");
    assert_eq!(plans[0].allowed_ids, ["0", "2", "4"]);
    assert_eq!(plans[0].command_args[2], "user-1001.slice");
    assert!(plans[0].command_args.contains(&"DeviceAllow=/dev/nvidia-uvm rwm".into()));
    assert!(plans[0].command_args.contains(&"DeviceAllow=/dev/nvidia4 rwm".into()));
    assert!(plans[1].allowed_ids.is_empty());
    assert!(plans[1].command_args.contains(&"DeviceAllow=".into()));
    assert!(!plans[1].command_args.iter().any(|arg| arg.contains("/dev/nvidia")));
}

#[test]
fn audit_skips_systemctl_even_for_invalid_arguments_and_never_signals() {
    let plan = UserSlicePlan {
        linux_username: "example".into(), uid: 1000, kind: "gpu".into(),
        allowed_ids: vec![], command_args: vec!["invalid-subcommand".into()],
    };
    GpuSystemdDriver.apply(&plan, ReconcileMode::Audit).unwrap();
    evict_pids_gracefully(&[std::process::id()], 0, ReconcileMode::Audit);
    evict_pids_gracefully(&[], 0, ReconcileMode::Enforce);
}

#[test]
fn eviction_keeps_pids_with_any_live_grant_and_deduplicates_orphans() {
    let mut other = lease("remote", Active, &["5"]);
    other.node = "beta".into();
    let leases = [
        lease("alice", Active, &["0"]),
        lease("bob", GracePeriod, &["1"]),
        lease("carol", Preempted, &["2"]),
        lease("released", Released, &["3"]),
        other,
    ];
    let procs: Vec<_> = [
        ("0", 10), ("4", 10), ("1", 20), ("2", 21), ("3", 30),
        ("4", 40), ("4", 40), ("5", 50), ("6", 0),
    ].into_iter().map(|(gpu_id, pid)| GpuProcess { gpu_id: gpu_id.into(), pid, used_mem_mib: 1 }).collect();
    assert_eq!(plan_gpu_evictions("alpha", &leases, &procs, now()), [30, 40, 50]);
    assert_eq!(plan_gpu_evictions("alpha", &leases, &procs, leases[1].grace_ends_at), [10, 20, 21, 30, 40, 50]);
}

#[test]
fn state_and_env_files_are_replaced_and_cleared_without_temp_files() {
    let dir = TestDir::new();
    let state = dir.join("nested");
    let payload = ActionPayload::from_lease(&lease("alice", ExpiringSoon, &["3", "4"]), now(), true);
    write_user_lease_state(&state, "local-alice", &[payload], now()).unwrap();
    write_user_env_file(&state, "local-alice", &["3".into(), "4".into()]).unwrap();
    let json_path = state.join("local-alice.json");
    let env_path = state.join("local-alice.env");
    let document: Value = serde_json::from_slice(&fs::read(&json_path).unwrap()).unwrap();
    assert_eq!(document["updated_at"], now().to_rfc3339());
    assert_eq!(document["user"], "local-alice");
    assert_eq!(document["leases"][0]["resource_ids"], json!(["3", "4"]));
    assert_eq!(fs::read_to_string(&env_path).unwrap(), "export CUDA_VISIBLE_DEVICES=\"3,4\"\n");

    write_user_lease_state(&state, "local-alice", &[], now()).unwrap();
    write_user_env_file(&state, "local-alice", &[]).unwrap();
    let document: Value = serde_json::from_slice(&fs::read(json_path).unwrap()).unwrap();
    assert_eq!(document["leases"], json!([]));
    assert_eq!(fs::read_to_string(env_path).unwrap(), "export CUDA_VISIBLE_DEVICES=\"\"\n");
    assert_eq!(fs::read_dir(state).unwrap().count(), 2);
}

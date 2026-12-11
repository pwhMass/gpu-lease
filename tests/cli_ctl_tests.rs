mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Command, Output};

use chrono::Duration;
use common::TestDir;
use gpu_lease::model::{ActionPayload, Lease, LeaseStatus, Priority, RequestOutcome};
use gpu_lease::store::LeaseStore;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

struct Cli {
    db: PathBuf,
    _dir: TestDir,
}

impl Cli {
    fn new() -> Self {
        let dir = TestDir::new();
        Self {
            db: dir.join("leases.db"),
            _dir: dir,
        }
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_gpu-lease-ctl"))
            .arg("--db")
            .arg(&self.db)
            .args(args)
            .output()
            .unwrap()
    }

    fn json<T: DeserializeOwned>(&self, args: &[&str]) -> T {
        let output = self.run(args);
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap_or_else(|err| {
            panic!(
                "{args:?}: {err}: {}",
                String::from_utf8_lossy(&output.stdout)
            )
        })
    }

    fn error(&self, args: &[&str], code: i32, message: &str) {
        let output = self.run(args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(code), "{args:?}: {stderr}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
        assert!(output.stdout.is_empty());
    }

    fn demo(&self) {
        assert_eq!(
            self.json::<Value>(&["seed-demo"]),
            json!({"seeded": true, "node": "node-a", "kind": "gpu", "count": 4})
        );
    }

    fn store(&self) -> LeaseStore {
        LeaseStore::open(&self.db).unwrap()
    }

    fn request(&self, flags: &[&str]) -> RequestOutcome {
        let mut args = vec!["request"];
        args.extend_from_slice(flags);
        self.json(&args)
    }
}

#[test]
fn add_user_updates_token_admin_quota_and_webhook_and_bind_persists() {
    let cli = Cli::new();
    assert_eq!(
        cli.json::<Value>(&["add-user", "alice", "--token", "original"]),
        json!({"ok": true, "platform_user": "alice", "is_admin": false, "max_concurrent": 0})
    );
    let user = cli.store().auth_by_token("original").unwrap().unwrap();
    assert!(!user.is_admin);
    assert_eq!(user.max_concurrent, 0);
    assert_eq!(user.webhook_url, None);

    let webhook = "https://example.invalid/leases";
    assert_eq!(
        cli.json::<Value>(&[
            "add-user",
            "alice",
            "--token",
            "updated",
            "--admin",
            "--max-concurrent",
            "2",
            "--webhook-url",
            webhook
        ]),
        json!({"ok": true, "platform_user": "alice", "is_admin": true, "max_concurrent": 2})
    );
    assert_eq!(
        cli.json::<Value>(&["bind", "alice", "node-a", "local-alice"]),
        json!({"bound": true, "platform_user": "alice", "node": "node-a", "linux_username": "local-alice"})
    );

    let store = cli.store();
    assert!(store.auth_by_token("original").unwrap().is_none());
    let updated = store.auth_by_token("updated").unwrap().unwrap();
    assert_eq!(updated.platform_user, "alice");
    assert!(updated.is_admin);
    assert_eq!(updated.max_concurrent, 2);
    assert_eq!(updated.webhook_url.as_deref(), Some(webhook));
    assert_eq!(
        store.resolve_linux_user("alice", "node-a").unwrap(),
        "local-alice"
    );
}

#[test]
fn demo_seed_is_repeatable_and_overview_filters_resource_kind() {
    let cli = Cli::new();
    cli.demo();
    cli.demo();
    cli.store()
        .upsert_resource(&common::resource("node-a", "npu", "n0", "sw0"))
        .unwrap();

    let gpu: Value = cli.json(&["overview", "--kind", "gpu"]);
    let gpus = gpu["resources"].as_array().unwrap();
    assert_eq!(gpus.len(), 4);
    for (resource, (id, group)) in
        gpus.iter()
            .zip([("0", "sw0"), ("1", "sw0"), ("2", "sw1"), ("3", "sw1")])
    {
        assert_eq!(resource["node"], "node-a");
        assert_eq!(resource["kind"], "gpu");
        assert_eq!(resource["resource_id"], id);
        assert_eq!(resource["topo_group"], group);
        assert_eq!(resource["labels"]["model"], "RTX-PRO-6000");
    }
    assert_eq!(gpu["active_leases"], json!([]));
    assert_eq!(
        cli.json::<Value>(&["overview"])["resources"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    assert_eq!(
        cli.json::<Value>(&["overview", "--kind", "npu"])["resources"][0]["resource_id"],
        "n0"
    );
}

#[test]
fn lab_seed_exposes_one_gpu_per_expected_node() {
    let cli = Cli::new();
    assert_eq!(
        cli.json::<Value>(&["seed-lab"]),
        json!({"seeded": true, "nodes": 6})
    );
    let overview: Value = cli.json(&["overview", "--kind", "gpu"]);
    let mut counts = BTreeMap::new();
    for gpu in overview["resources"].as_array().unwrap() {
        *counts
            .entry(gpu["node"].as_str().unwrap().to_owned())
            .or_insert(0) += 1;
        assert_eq!(gpu["resource_id"], "0");
    }
    let mut expected: BTreeMap<_, _> = (1..=5).map(|n| (format!("gpu-node-{n}"), 1)).collect();
    expected.insert("gpu-workstation-1".to_owned(), 1);
    assert_eq!(counts, expected);
}

#[test]
fn request_flags_are_applied_and_idempotent_retries_reuse_the_lease() {
    let cli = Cli::new();
    cli.demo();
    let flags = [
        "--user",
        "alice",
        "--kind",
        "gpu",
        "--count",
        "2",
        "--hours",
        "1.5",
        "--priority",
        "spot",
        "--task",
        "training",
        "--model",
        "RTX-PRO-6000",
        "--node",
        "node-a",
        "--resource-ids",
        "0, 2",
        "--idempotency-key",
        "training-1",
    ];
    let first = cli.request(&flags);
    assert!(first.granted);
    let lease = first.lease.unwrap();
    assert_eq!(lease.platform_user, "alice");
    assert_eq!(lease.kind, "gpu");
    assert_eq!(lease.node, "node-a");
    assert_eq!(lease.resource_ids, ["0", "2"]);
    assert_eq!(lease.priority, Priority::Spot);
    assert_eq!(lease.task_name, "training");
    assert_eq!(lease.expires_at - lease.created_at, Duration::minutes(90));
    let retry = cli.request(&flags);
    assert!(retry.granted);
    assert_eq!(retry.lease.unwrap().lease_id, lease.lease_id);
    let mismatch = cli.request(&["--user", "bob", "--model", "unavailable"]);
    assert!(!mismatch.granted);
    assert!(mismatch.message.contains("matching"));
    assert_eq!(
        cli.json::<Value>(&["overview"])["active_leases"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn renew_release_tick_and_history_show_the_lease_lifecycle() {
    let cli = Cli::new();
    cli.demo();
    let lease = cli
        .request(&["--user", "alice", "--hours", "0.1"])
        .lease
        .unwrap();
    let id = lease.lease_id.as_str();
    assert_eq!(lease.priority, Priority::Normal);
    assert_eq!(lease.task_name, "experiment");
    assert_eq!(lease.resource_ids.len(), 1);

    // Simulate a 1h+ lease that now has ~6m remaining so `tick` transitions it to ExpiringSoon
    let conn = rusqlite::Connection::open(&cli.db).unwrap();
    conn.execute(
        "UPDATE leases SET created_at = ?2 WHERE lease_id = ?1",
        rusqlite::params![id, (lease.created_at - Duration::hours(1)).to_rfc3339()],
    )
    .unwrap();
    drop(conn);

    let transitions: Vec<ActionPayload> = cli.json(&["tick"]);
    assert_eq!(transitions.len(), 1);
    assert_eq!(transitions[0].lease_id, id);
    assert_eq!(transitions[0].event, LeaseStatus::ExpiringSoon);
    assert!(cli.json::<Vec<ActionPayload>>(&["tick"]).is_empty());
    let renewed: Lease = cli.json(&["renew", id, "--add-hours", "1.25"]);
    assert_eq!(renewed.status, LeaseStatus::Active);
    assert_eq!(renewed.expires_at - lease.expires_at, Duration::minutes(75));
    assert_eq!(
        renewed.grace_ends_at - lease.grace_ends_at,
        Duration::minutes(75)
    );
    assert_eq!(
        cli.json::<Value>(&["release", id]),
        json!({"lease_id": id, "released": true})
    );
    assert_eq!(
        cli.json::<Value>(&["release", id]),
        json!({"lease_id": id, "released": false})
    );

    cli.json::<Value>(&["seed-lab"]);
    let other = cli
        .request(&["--user", "alice", "--node", "gpu-node-1"])
        .lease
        .unwrap();
    cli.request(&["--user", "bob", "--node", "node-a"])
        .lease
        .unwrap();
    cli.store()
        .upsert_resource(&common::resource("node-a", "npu", "0", "sw0"))
        .unwrap();
    cli.request(&["--user", "alice", "--kind", "npu"])
        .lease
        .unwrap();
    let history: Vec<Lease> = cli.json(&[
        "history", "--user", "alice", "--node", "node-a", "--kind", "gpu", "--limit", "10",
    ]);
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].lease_id, id);
    assert_eq!(history[0].status, LeaseStatus::Released);
    let filtered: Vec<Lease> = cli.json(&["history", "--user", "alice", "--kind", "gpu"]);
    assert_eq!(filtered.len(), 2, "{filtered:?}");
    assert!(filtered
        .iter()
        .any(|entry| entry.lease_id == other.lease_id));
    assert!(filtered.iter().any(|entry| entry.lease_id == id));
    assert!(
        filtered[0].created_at >= filtered[1].created_at,
        "{filtered:?}"
    );
    let recent: Vec<Lease> = cli.json(&[
        "history", "--user", "alice", "--kind", "gpu", "--limit", "1",
    ]);
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].lease_id, filtered[0].lease_id);
}

#[test]
fn quota_and_conflicting_pin_return_actionable_denials() {
    let cli = Cli::new();
    cli.demo();
    cli.json::<Value>(&[
        "add-user",
        "alice",
        "--token",
        "alice-token",
        "--max-concurrent",
        "1",
    ]);
    let original = cli.request(&["--user", "alice", "--node", "node-a", "--resource-ids", "0"]);
    assert!(original.granted);

    let quota = cli.request(&["--user", "alice", "--node", "node-a", "--resource-ids", "1"]);
    assert!(!quota.granted);
    assert!(quota.lease.is_none());
    assert!(quota.message.contains("quota"));
    assert!(!quota.next_actions.is_empty());

    let conflict = cli.request(&["--user", "bob", "--node", "node-a", "--resource-ids", "0"]);
    assert!(!conflict.granted);
    assert!(conflict.lease.is_none());
    assert!(conflict.message.contains("gpu#0 held by alice"));
    assert!(!conflict.next_actions.is_empty());
    let active: Value = cli.json(&["overview"]);
    assert_eq!(
        active["active_leases"][0]["lease_id"],
        original.lease.unwrap().lease_id
    );
    assert_eq!(active["active_leases"].as_array().unwrap().len(), 1);
}

#[test]
fn invalid_arguments_and_unknown_renewal_report_nonzero_exit_codes() {
    let cli = Cli::new();
    cli.error(&["renew"], 2, "<LEASE_ID>");
    cli.error(&["release"], 2, "<LEASE_ID>");
    cli.error(&["renew", "missing-id"], 1, "lease not found: missing-id");
    assert_eq!(
        cli.json::<Value>(&["release", "missing-id"]),
        json!({"lease_id": "missing-id", "released": false})
    );
    cli.error(
        &["request", "--user", "alice", "--count", "0"],
        1,
        "count must be >= 1",
    );
    cli.error(
        &["request", "--user", "alice", "--resource-ids", "0"],
        1,
        "preferred_node is required",
    );
}

#[test]
fn unrecognized_priority_currently_falls_back_to_normal() {
    let cli = Cli::new();
    cli.demo();
    let outcome = cli.request(&["--user", "alice", "--priority", "typo"]);
    assert!(outcome.granted);
    assert_eq!(outcome.lease.unwrap().priority, Priority::Normal);
}

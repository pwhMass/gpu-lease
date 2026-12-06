mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Barrier;
use std::thread;

use chrono::{DateTime, Duration, Utc};
use common::{now, pin, request, resource, seed, TestDir};
use gpu_lease::model::{
    Lease, LeaseStatus::*, Priority::*, RequestParams, ResourceAvailability::*,
};
use gpu_lease::store::LeaseStore;
use rusqlite::Connection;

const WORKSTATION: &str = "gpu-workstation-1";
const FABRIC: &str = "nvlink-lab";
const PRO_MODEL: &str = "RTX PRO 6000";
const DESKTOP_MODEL: &str = "GeForce RTX 5060 Ti";

fn grant(store: &mut LeaseStore, req: &RequestParams, at: DateTime<Utc>) -> Lease {
    let result = store.request_lease(req, at).unwrap();
    assert!(result.granted, "{result:?}");
    result.lease.unwrap()
}

fn deny(store: &mut LeaseStore, req: &RequestParams, at: DateTime<Utc>) {
    let result = store.request_lease(req, at).unwrap();
    assert!(!result.granted && result.lease.is_none(), "{result:?}");
    assert!(result.preempted_lease_ids.is_empty());
}

fn report_gpu(store: &LeaseStore, node: &str, id: usize, model: &str, vram: &str, group: &str) {
    let mut gpu = resource(node, "gpu", &id.to_string(), group);
    gpu.labels = [
        ("model".into(), model.into()),
        ("vram_gb".into(), vram.into()),
    ]
    .into();
    store.upsert_resource(&gpu).unwrap();
}

fn lab() -> LeaseStore {
    let store = LeaseStore::open_in_memory().unwrap();
    report_gpu(&store, WORKSTATION, 0, PRO_MODEL, "96", "pcie0");
    for index in 1..=5 {
        report_gpu(
            &store,
            &format!("gpu-node-{index}"),
            0,
            DESKTOP_MODEL,
            "16",
            "pcie0",
        );
    }
    for id in 0..8 {
        let group = if id < 4 { "switch0" } else { "switch1" };
        report_gpu(&store, FABRIC, id, "A100", "80", group);
    }
    for kind in ["cpu", "npu", "fpga"] {
        store
            .upsert_resource(&resource(WORKSTATION, kind, "0", "numa0"))
            .unwrap();
    }
    for node in store.list_node_heartbeats().unwrap().keys() {
        store.record_node_heartbeat(node, now()).unwrap();
    }
    store
}

#[test]
fn lab_matrix_combines_model_vram_topology_and_node_local_capacity() {
    let mut store = lab();
    assert_eq!(store.list_node_heartbeats().unwrap().len(), 7);
    assert_eq!(store.list_resources(Some("gpu")).unwrap().len(), 14);

    let mut req = request("scientist");
    for (model, vram, count, expected) in [
        ("rtx pro 6000", "96", 1, Some((WORKSTATION, vec!["0"]))),
        (DESKTOP_MODEL, "16", 1, Some(("gpu-node-1", vec!["0"]))),
        ("5060 Ti", "16", 1, None),
        (DESKTOP_MODEL, "96", 1, None),
        (DESKTOP_MODEL, "16", 2, None),
        ("A100", "80", 4, Some((FABRIC, vec!["0", "1", "2", "3"]))),
        (
            "A100",
            "80",
            5,
            Some((FABRIC, vec!["0", "1", "2", "3", "4"])),
        ),
        (
            "A100",
            "80",
            8,
            Some((FABRIC, vec!["0", "1", "2", "3", "4", "5", "6", "7"])),
        ),
        ("A100", "80", 9, None),
    ] {
        req.count = count;
        req.label_selector = [
            ("model".into(), model.into()),
            ("vram_gb".into(), vram.into()),
        ]
        .into();
        if let Some((node, ids)) = expected {
            let lease = grant(&mut store, &req, now());
            assert_eq!(lease.node, node);
            assert_eq!(lease.resource_ids, ids);
            assert!(store.release_lease(&lease.lease_id).unwrap());
        } else {
            deny(&mut store, &req, now());
        }
    }
}

#[test]
fn lab_pinned_and_floating_leases_coexist_with_other_resource_kinds() {
    let mut store = lab();
    let pinned = grant(&mut store, &pin("pinned", FABRIC, &["2", "0"]), now());
    let mut floating = request("floating");
    floating.count = 4;
    floating
        .label_selector
        .insert("model".into(), "A100".into());
    let packed = grant(&mut store, &floating, now());
    assert_eq!(pinned.resource_ids, ["2", "0"]);
    assert_eq!(packed.node, FABRIC);
    assert_eq!(packed.resource_ids, ["4", "5", "6", "7"]);
    floating.count = 2;
    assert_eq!(grant(&mut store, &floating, now()).resource_ids, ["1", "3"]);
    deny(&mut store, &floating, now());

    for kind in ["gpu", "cpu", "npu", "fpga"] {
        let mut req = pin(kind, WORKSTATION, &["0"]);
        req.kind = kind.into();
        assert_eq!(grant(&mut store, &req, now()).kind, kind);
        deny(&mut store, &req, now());
    }
    let overviews = store.build_node_overviews(None, now()).unwrap();
    let workstation = overviews
        .iter()
        .find(|node| node.node == WORKSTATION)
        .unwrap();
    assert_eq!(workstation.resources.len(), 4);
    for item in &workstation.resources {
        assert_eq!(item.availability, Busy);
        assert_eq!(item.held_by.as_deref(), Some(item.kind.as_str()));
    }
}

#[test]
fn preemption_cascade_audits_all_victims_then_spot_reacquires_after_release_or_tick() {
    for (priority, explicit_release) in [(Normal, false), (Normal, true)] {
        let mut store = LeaseStore::open_in_memory().unwrap();
        seed(&store, "node", &["switch0"; 4]);
        let mut victims = BTreeSet::new();
        let mut spot = pin("spot", "node", &["0"]);
        spot.priority = Spot;
        for id in ["0", "1", "2", "3"] {
            spot.resource_ids = Some(vec![id.into()]);
            victims.insert(grant(&mut store, &spot, now()).lease_id);
        }

        let preempt_at = now() + Duration::seconds(1);
        let mut compute = request("compute");
        compute.count = 4;
        compute.priority = priority;
        compute.duration_secs = 60;
        let result = store.request_lease(&compute, preempt_at).unwrap();
        assert_eq!(
            result
                .preempted_lease_ids
                .into_iter()
                .collect::<BTreeSet<_>>(),
            victims
        );
        let compute = result.lease.unwrap();
        let history = || {
            store
                .list_lease_history(Some("spot"), Some("node"), Some("gpu"), 20)
                .unwrap()
        };
        let preempted = history();
        assert_eq!(preempted.len(), 4);
        let drain_end = preempt_at + Duration::seconds(5);
        for lease in preempted {
            assert!(victims.contains(&lease.lease_id));
            assert_eq!(lease.status, Preempted);
            assert_eq!(lease.grace_ends_at, drain_end);
            assert!(store.renew_lease(&lease.lease_id, 60, preempt_at).is_err());
        }
        assert_eq!(
            store
                .tick(drain_end)
                .unwrap()
                .iter()
                .filter(|lease| lease.status == Released)
                .count(),
            4
        );
        assert!(history().iter().all(|lease| lease.status == Released));
        deny(&mut store, &spot, drain_end);

        let available_at = if explicit_release {
            assert!(store.release_lease(&compute.lease_id).unwrap());
            drain_end
        } else {
            store
                .record_node_heartbeat("node", compute.expires_at)
                .unwrap();
            assert_eq!(
                store.tick(compute.expires_at).unwrap()[0].status,
                GracePeriod
            );
            deny(&mut store, &spot, compute.expires_at);
            assert_eq!(
                store.tick(compute.grace_ends_at).unwrap()[0].status,
                Released
            );
            store
                .record_node_heartbeat("node", compute.grace_ends_at)
                .unwrap();
            compute.grace_ends_at
        };
        let reacquired = grant(&mut store, &spot, available_at);
        assert!(!victims.contains(&reacquired.lease_id));
        assert_eq!(reacquired.resource_ids, ["3"]);
        assert_eq!(store.list_active_leases().unwrap().len(), 1);
    }
}

#[test]
fn floating_preemption_prefers_one_victim_to_two() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    for node in ["alpha", "beta"] {
        seed(&store, node, &["switch0"; 2]);
    }
    for (node, ids) in [
        ("alpha", vec!["0"]),
        ("alpha", vec!["1"]),
        ("beta", vec!["0", "1"]),
    ] {
        let mut spot = pin("spot", node, &ids);
        spot.priority = Spot;
        grant(&mut store, &spot, now());
    }
    let mut req = request("compute");
    req.count = 2;
    let result = store.request_lease(&req, now()).unwrap();
    assert_eq!(result.preempted_lease_ids.len(), 1);
    assert_eq!(result.lease.unwrap().node, "beta");
}

#[test]
fn floating_allocation_prefers_cleaner_topology_across_nodes() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["switch0", "switch1"]);
    seed(&store, "beta", &["switch0", "switch0"]);
    for node in ["alpha", "beta"] {
        let mut spot = pin("spot", node, &["0", "1"]);
        spot.priority = Spot;
        grant(&mut store, &spot, now());
    }
    let mut req = request("compute");
    req.count = 2;
    assert_eq!(grant(&mut store, &req, now()).node, "beta");
}

#[test]
fn malformed_requests_leave_inventory_unchanged_and_empty_pins_float() {
    let mut store = lab();
    let mut req = request("matrix");
    req.count = 0;
    assert!(store.request_lease(&req, now()).is_err());
    req.count = usize::MAX;
    deny(&mut store, &req, now());
    req = pin("matrix", FABRIC, &["0", "0"]);
    assert!(store
        .request_lease(&req, now())
        .unwrap_err()
        .to_string()
        .contains("duplicate"));
    deny(&mut store, &pin("matrix", FABRIC, &[""]), now());
    req = pin("matrix", FABRIC, &["0"]);
    req.preferred_node = None;
    assert!(store
        .request_lease(&req, now())
        .unwrap_err()
        .to_string()
        .contains("preferred_node"));
    assert!(store.list_active_leases().unwrap().is_empty());

    req.preferred_node = Some(FABRIC.into());
    req.count = 4;
    req.resource_ids = Some(vec![]);
    assert_eq!(
        grant(&mut store, &req, now()).resource_ids,
        ["0", "1", "2", "3"]
    );
    req.resource_ids = None;
    assert_eq!(
        grant(&mut store, &req, now()).resource_ids,
        ["4", "5", "6", "7"]
    );
    deny(&mut store, &req, now());
}

#[test]
fn exact_pin_rejects_count_mismatch() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "node", &["switch0"; 2]);
    let mut req = pin("matrix", "node", &["0", "1"]);
    req.count = 1;
    let outcome = store.request_lease(&req, now());
    assert!(!outcome.is_ok_and(|result| result.granted));
    assert!(store.list_active_leases().unwrap().is_empty());
}

#[test]
fn duration_conversion_and_consecutive_active_renewals_preserve_grace() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "node", &["pcie0"]);
    for (hours, seconds) in [
        (-1.0, 60),
        (0.0, 60),
        (0.00001, 60),
        (0.5, 1800),
        (1e6, 3_600_000_000_i64),
    ] {
        let mut req = request("duration");
        req.duration_secs = (hours * 3600.0) as i64;
        let initial = grant(&mut store, &req, now());
        let grace = initial.grace_ends_at - initial.expires_at;
        let mut expiry = now() + Duration::seconds(seconds);
        assert_eq!(initial.expires_at, expiry);
        for extension in [-3600, 0, 1, 3600] {
            expiry += Duration::seconds(extension.max(60));
            let renewed = store
                .renew_lease(&initial.lease_id, extension, now())
                .unwrap();
            assert_eq!(renewed.status, Active);
            assert_eq!(renewed.expires_at, expiry);
            assert_eq!(renewed.grace_ends_at, expiry + grace);
        }
        assert!(store.release_lease(&initial.lease_id).unwrap());
        assert!(store.renew_lease(&initial.lease_id, 60, now()).is_err());
    }
}

#[test]
fn request_rejects_unrepresentable_duration_without_panicking() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "node", &["pcie0"]);
    let mut req = request("overflow");
    req.duration_secs = i64::MAX;
    assert!(store.request_lease(&req, now()).is_err());
    assert!(store.list_active_leases().unwrap().is_empty());
}

#[test]
fn renew_rejects_unrepresentable_duration_without_panicking() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "node", &["pcie0"]);
    let lease = grant(&mut store, &request("overflow"), now());
    assert!(store.renew_lease(&lease.lease_id, i64::MAX, now()).is_err());
    assert_eq!(
        store
            .get_lease(&lease.lease_id)
            .unwrap()
            .unwrap()
            .expires_at,
        lease.expires_at
    );
}

#[test]
fn renewals_with_zero_extension_reactivate_warning_and_grace_leases() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "node", &["pcie0"]);
    let initial = grant(&mut store, &request("renewal"), now());
    let warning = initial.expires_at - Duration::seconds(1);
    assert_eq!(store.tick(warning).unwrap()[0].status, ExpiringSoon);
    let renewed = store.renew_lease(&initial.lease_id, 0, warning).unwrap();
    assert_eq!(renewed.status, Active);
    assert_eq!(
        renewed.expires_at,
        initial.expires_at + Duration::seconds(60)
    );
    assert_eq!(
        store.tick(renewed.expires_at).unwrap()[0].status,
        GracePeriod
    );
    let in_grace = renewed.expires_at + Duration::seconds(1);
    let renewed = store.renew_lease(&initial.lease_id, 0, in_grace).unwrap();
    assert_eq!(renewed.status, Active);
    assert_eq!(renewed.expires_at, in_grace + Duration::seconds(60));
}

#[test]
fn history_limits_and_combined_filters_round_trip_unicode_and_punctuation() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    let (user, node, task) = (
        "研究员 🧪 ' OR 1=1 --",
        "机架-β; '1'",
        "训练\n\t🚀 \"run\" \\ %_",
    );
    for limit in [0, 1] {
        assert!(store
            .list_lease_history(Some(user), Some(node), Some("gpu"), limit)
            .unwrap()
            .is_empty());
    }
    seed(&store, node, &["pcie0"; 3]);
    seed(&store, "other", &["pcie0"]);
    store
        .upsert_resource(&resource(node, "cpu", "0", "numa0"))
        .unwrap();
    store.record_node_heartbeat(node, now()).unwrap();

    let mut req = pin(user, node, &["0"]);
    req.task_name = task.into();
    let earlier = grant(&mut store, &req, now());
    assert!(store.release_lease(&earlier.lease_id).unwrap());
    let latest = grant(&mut store, &req, now());
    req.kind = "cpu".into();
    grant(&mut store, &req, now());
    grant(&mut store, &pin(user, "other", &["0"]), now());
    grant(&mut store, &pin("another-user", node, &["1"]), now());

    for limit in [0, 1, 10] {
        let history = store
            .list_lease_history(Some(user), Some(node), Some("gpu"), limit)
            .unwrap();
        assert_eq!(history.len(), if limit == 10 { 2 } else { 1 });
        assert_eq!(history[0].lease_id, latest.lease_id);
        assert_eq!(history[0].task_name, task);
        assert_eq!(history[0].node, node);
        assert_eq!(history[0].platform_user, user);
        if limit == 10 {
            assert_eq!(history[1].lease_id, earlier.lease_id);
            assert_eq!(history[1].status, Released);
        }
    }
}

#[test]
fn history_caps_large_limits_and_keeps_newest_entries() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["switch0"]);
    let req = request("history");
    let mut lease_ids = Vec::new();
    for offset in 0..501 {
        let at = now() + Duration::milliseconds(offset + 1);
        let lease = grant(&mut store, &req, at);
        assert!(store.release_lease(&lease.lease_id).unwrap());
        lease_ids.push(lease.lease_id);
    }

    let history = store
        .list_lease_history(Some(" history "), Some(" "), Some("gpu"), usize::MAX)
        .unwrap();
    let actual: Vec<_> = history.iter().map(|lease| &lease.lease_id).collect();
    let expected: Vec<_> = lease_ids[1..].iter().rev().collect();
    assert_eq!(actual, expected);
}

#[test]
fn heartbeat_cutoff_and_topology_updates_preserve_active_lease() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["switch0", "switch0", "switch1"]);
    seed(&store, "beta", &["switch0"]);
    let holder = grant(&mut store, &pin("holder", "alpha", &["0"]), now());
    let cutoff = now() + Duration::seconds(30);
    let offline = now() + Duration::seconds(31);
    let free_pin = pin("probe", "alpha", &["1"]);

    let at_cutoff = store.build_node_overviews(Some("gpu"), cutoff).unwrap();
    assert!(at_cutoff[0].online);
    let probe = grant(&mut store, &free_pin, cutoff);
    assert!(store.release_lease(&probe.lease_id).unwrap());

    store.record_node_heartbeat("beta", offline).unwrap();
    let stale = store.build_node_overviews(Some("gpu"), offline).unwrap();
    assert!(!stale[0].online);
    assert_eq!(stale[0].last_seen_at, Some(now()));
    assert!(stale[0]
        .resources
        .iter()
        .all(|gpu| gpu.availability == Offline));
    assert_eq!(
        stale[0].resources[0].lease_id.as_deref(),
        Some(holder.lease_id.as_str())
    );
    deny(&mut store, &free_pin, offline);
    assert_eq!(
        grant(&mut store, &request("fallback"), offline).node,
        "beta"
    );

    report_gpu(&store, "alpha", 1, "Upgraded GPU", "80", "switch1");
    report_gpu(&store, "alpha", 2, "Upgraded GPU", "80", "switch1");
    let recovered_at = offline + Duration::seconds(1);
    store.record_node_heartbeat("alpha", recovered_at).unwrap();
    let recovered = store
        .build_node_overviews(Some("gpu"), recovered_at)
        .unwrap();
    assert!(recovered[0].online);
    assert_eq!(recovered[0].resources.len(), 3);
    assert_eq!(recovered[0].resources[0].availability, Busy);
    assert_eq!(recovered[0].resources[1].topo_group, "switch1");
    assert_eq!(recovered[0].resources[1].availability, Free);
    assert_eq!(
        store.get_lease(&holder.lease_id).unwrap().unwrap().status,
        Active
    );

    let mut req = request("upgrade");
    req.count = 2;
    req.label_selector
        .insert("model".into(), "Upgraded GPU".into());
    let lease = grant(&mut store, &req, recovered_at);
    assert_eq!(lease.node, "alpha");
    assert_eq!(lease.resource_ids, ["1", "2"]);
}

#[test]
fn separate_wal_connections_grant_only_one_contender_for_a_single_gpu() {
    const WORKERS: usize = 8;
    let dir = TestDir::new();
    let db_path = dir.join("lease.db");
    let store = LeaseStore::open(&db_path).unwrap();
    seed(&store, "alpha", &["switch0"]);
    let gate = Barrier::new(WORKERS);
    let outcomes = thread::scope(|scope| {
        let threads: Vec<_> = (0..WORKERS)
            .map(|worker| {
                let (path, gate) = (&db_path, &gate);
                scope.spawn(move || {
                    let store = LeaseStore::open(path);
                    gate.wait();
                    store
                        .unwrap()
                        .request_lease(&request(&format!("worker-{worker}")), now())
                        .unwrap()
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    let winners: Vec<_> = outcomes
        .iter()
        .filter_map(|outcome| outcome.lease.as_ref())
        .collect();
    assert_eq!(winners.len(), 1);
    assert_eq!(outcomes.iter().filter(|outcome| outcome.granted).count(), 1);
    assert!(outcomes
        .iter()
        .all(|outcome| outcome.preempted_lease_ids.is_empty()));
    assert_eq!(winners[0].resource_ids, ["0"]);
    assert_eq!(store.list_active_leases().unwrap().len(), 1);
    let history = store.list_lease_history(None, None, None, WORKERS).unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].lease_id, winners[0].lease_id);

    let db = Connection::open(&db_path).unwrap();
    let journal: String = db
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    let integrity: String = db
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(journal, "wal");
    assert_eq!(integrity, "ok");
}

#[test]
fn concurrent_mixed_wal_workload_preserves_inventory_and_lease_history() {
    const ROUNDS: usize = 8;
    let dir = TestDir::new();
    let db_path = dir.join("lease.db");
    let store = LeaseStore::open(&db_path).unwrap();
    let kinds = ["gpu", "cpu", "npu", "fpga"];
    for kind in kinds {
        store
            .upsert_resource(&resource("alpha", kind, "0", "group0"))
            .unwrap();
    }
    store.record_node_heartbeat("alpha", now()).unwrap();
    let gate = Barrier::new(kinds.len());
    let expected: BTreeMap<_, _> = thread::scope(|scope| {
        let workers: Vec<_> = kinds
            .into_iter()
            .map(|kind| {
                let (path, gate) = (&db_path, &gate);
                scope.spawn(move || {
                    let store = LeaseStore::open(path);
                    gate.wait();
                    let mut store = store.unwrap();
                    let mut req = pin(kind, "alpha", &["0"]);
                    req.kind = kind.into();
                    let mut ids = BTreeSet::new();
                    for _ in 0..ROUNDS {
                        store.record_node_heartbeat("alpha", now()).unwrap();
                        let lease = grant(&mut store, &req, now());
                        assert!(ids.insert(lease.lease_id.clone()));
                        let overview = store.build_node_overviews(Some(kind), now()).unwrap();
                        assert_eq!(
                            overview[0].resources[0].lease_id.as_deref(),
                            Some(lease.lease_id.as_str())
                        );
                        let renewed = store.renew_lease(&lease.lease_id, 60, now()).unwrap();
                        assert_eq!(renewed.expires_at, lease.expires_at + Duration::seconds(60));
                        assert!(store.release_lease(&lease.lease_id).unwrap());
                    }
                    (kind, ids)
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect()
    });
    assert!(store.list_active_leases().unwrap().is_empty());
    let history = store
        .list_lease_history(None, None, None, ROUNDS * kinds.len())
        .unwrap();
    assert_eq!(history.len(), ROUNDS * kinds.len());
    let mut actual = BTreeMap::<_, BTreeSet<_>>::new();
    for lease in &history {
        assert_eq!(lease.node, "alpha");
        assert_eq!(lease.resource_ids, ["0"]);
        assert_eq!(lease.status, Released);
        assert!(actual
            .entry(lease.kind.as_str())
            .or_default()
            .insert(lease.lease_id.clone()));
    }
    assert_eq!(actual, expected);
    assert!(store.build_node_overviews(None, now()).unwrap()[0]
        .resources
        .iter()
        .all(|item| item.availability == Free));
}

#[test]
fn history_orders_whole_and_fractional_timestamps_chronologically() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["switch0"; 2]);
    let older = grant(&mut store, &request("history"), now());
    let newer = grant(
        &mut store,
        &request("history"),
        now() + Duration::milliseconds(1),
    );

    let history = store
        .list_lease_history(Some("history"), None, None, 2)
        .unwrap();
    assert_eq!(history[0].lease_id, newer.lease_id);
    assert_eq!(history[1].lease_id, older.lease_id);
}

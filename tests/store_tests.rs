mod common;

use chrono::Duration;
use common::{now, pin, request, resource, seed, TestDir};
use gpu_lease::model::{LeaseStatus::*, Priority::*, ResourceAvailability::*};
use gpu_lease::store::{hash_token, LeaseStore, NODE_OFFLINE_SECS};

#[test]
fn token_hash_and_user_updates_are_stable_across_reopen() {
    assert_eq!(hash_token("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    let dir = TestDir::new();
    let path = dir.join("store.db");
    {
        let store = LeaseStore::open(&path).unwrap();
        assert!(store.upsert_user("empty", "", false, 4, None, now()).is_err());
        store.upsert_user("alice", "old", false, 4, None, now()).unwrap();
        assert!(!store.auth_by_token("old").unwrap().unwrap().is_admin);
        assert!(store.upsert_user("bob", "old", false, 4, None, now()).is_err());
        store.upsert_user("alice", "new", true, 7, Some("https://example.invalid/hook"), now() + Duration::seconds(1)).unwrap();
        store.bind_user_node("alice", "alpha", "first").unwrap();
        store.bind_user_node("alice", "alpha", "local-alice").unwrap();
    }
    let store = LeaseStore::open(&path).unwrap();
    for token in ["", "old", "wrong"] {
        assert!(store.auth_by_token(token).unwrap().is_none());
    }
    let user = store.auth_by_token("new").unwrap().unwrap();
    assert_eq!(user.platform_user, "alice");
    assert!(user.is_admin);
    assert_eq!(user.max_concurrent, 7);
    assert_eq!(user.created_at, now());
    assert_eq!(user.webhook_url.as_deref(), Some("https://example.invalid/hook"));
    assert_eq!(store.resolve_linux_user("alice", "alpha").unwrap(), "local-alice");
    assert_eq!(store.resolve_linux_user("alice", "beta").unwrap(), "alice");
    let db = rusqlite::Connection::open(path).unwrap();
    let mode: String = db.pragma_query_value(None, "journal_mode", |row| row.get(0)).unwrap();
    assert_eq!(mode, "wal");
    let persisted_hash: String = db.query_row("SELECT token_hash FROM users", [], |row| row.get(0)).unwrap();
    assert_eq!(persisted_hash, hash_token("new"));
}

#[test]
fn registered_user_quota_counts_leases_and_release_frees_a_slot() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["x", "x", "x", "x"]);
    store.upsert_user("alice", "token", false, 2, None, now()).unwrap();
    let mut first = pin("alice", "alpha", &["0", "1"]);
    first.idempotency_key = Some("first".into());
    let lease = store.request_lease(&first, now()).unwrap().lease.unwrap();
    let second_time = now() + Duration::seconds(1);
    assert!(store.request_lease(&pin("alice", "alpha", &["2"]), second_time).unwrap().granted);
    assert_eq!(store.request_lease(&first, second_time).unwrap().lease.unwrap().lease_id, lease.lease_id);
    let third = pin("alice", "alpha", &["3"]);
    let denied = store.request_lease(&third, second_time).unwrap();
    assert!(!denied.granted);
    assert!(denied.message.contains("quota"));
    assert!(store.release_lease(&lease.lease_id).unwrap());
    assert!(store.request_lease(&third, second_time + Duration::seconds(1)).unwrap().granted);
}

#[test]
fn heartbeat_boundary_inventory_states_and_recovery() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["x", "x", "x"]);
    store.record_node_heartbeat("empty", now()).unwrap();
    let mut spot = pin("alice", "alpha", &["0"]);
    spot.priority = Spot;
    store.request_lease(&spot, now()).unwrap().lease.unwrap();
    let held = store.request_lease(&pin("bob", "alpha", &["1"]), now() + Duration::seconds(1)).unwrap().lease.unwrap();
    let boundary = now() + Duration::seconds(NODE_OFFLINE_SECS);
    let nodes = store.build_node_overviews(Some("gpu"), boundary).unwrap();
    assert!(nodes[0].online && nodes[1].online);
    assert!(nodes[1].resources.is_empty());
    assert_eq!(nodes[0].resources.iter().map(|card| card.availability).collect::<Vec<_>>(), [PreemptibleSpot, Busy, Free]);
    assert_eq!(nodes[0].resources[1].lease_id.as_deref(), Some(held.lease_id.as_str()));
    assert_eq!(nodes[0].resources[1].held_by.as_deref(), Some("bob"));
    let stale = boundary + Duration::milliseconds(1);
    assert!(store.build_node_overviews(None, stale).unwrap()[0].resources.iter().all(|card| card.availability == Offline));
    assert!(!store.request_lease(&request("carol"), stale).unwrap().granted);
    let exact = pin("carol", "alpha", &["2"]);
    assert!(store.request_lease(&exact, stale).unwrap().message.contains("OFFLINE"));
    store.record_node_heartbeat("alpha", stale).unwrap();
    assert_eq!(store.list_node_heartbeats().unwrap()["alpha"], stale);
    assert!(store.request_lease(&exact, stale).unwrap().granted);
}

#[test]
fn exact_pin_rejects_partial_wrong_kind_busy_duplicate_and_missing_node() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["x", "x"]);
    seed(&store, "beta", &["x", "x", "x"]);
    store.upsert_resource(&resource("alpha", "npu", "2", "x")).unwrap();
    store.record_node_heartbeat("alpha", now()).unwrap();
    store.request_lease(&pin("alice", "alpha", &["0"]), now()).unwrap().lease.unwrap();
    let later = now() + Duration::seconds(1);
    for (node, ids, reason) in [
        ("alpha", vec!["1", "2"], "does not have"),
        ("alpha", vec!["1", "99"], "does not have"),
        ("missing", vec!["0"], "does not have"),
        ("alpha", vec!["1", "0"], "busy"),
    ] {
        let denied = store.request_lease(&pin("bob", node, &ids), later).unwrap();
        assert!(!denied.granted && denied.lease.is_none(), "{denied:?}");
        assert!(denied.message.contains(reason), "{denied:?}");
    }
    let duplicate = pin("bob", "alpha", &["1", "1"]);
    assert!(store.request_lease(&duplicate, later).unwrap_err().to_string().contains("duplicate"));
    let mut unscoped = pin("bob", "alpha", &["1"]);
    unscoped.preferred_node = None;
    assert!(store.request_lease(&unscoped, later).is_err());
    let granted = store.request_lease(&pin("bob", "beta", &["0"]), later).unwrap().lease.unwrap();
    assert_eq!((granted.node.as_str(), granted.resource_ids.as_slice()), ("beta", ["0".to_string()].as_slice()));
    assert_eq!(store.list_active_leases().unwrap().len(), 2);
}

#[test]
fn topology_packs_pairs_then_falls_back_across_groups() {
    for (count, expected) in [(1, vec!["0"]), (2, vec!["1", "2"]), (3, vec!["0", "1", "2"])] {
        let mut store = LeaseStore::open_in_memory().unwrap();
        seed(&store, "alpha", &["x", "y", "y"]);
        let mut req = request("alice");
        req.count = count;
        req.label_selector.insert("model".into(), "example gpu".into());
        assert_eq!(store.request_lease(&req, now()).unwrap().lease.unwrap().resource_ids, expected);
    }
}

#[test]
fn allocator_prefers_free_node_over_preemption_and_never_spans_nodes() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["x", "x"]);
    seed(&store, "beta", &["x", "x"]);
    let mut spot = pin("idle", "alpha", &["0", "1"]);
    spot.priority = Spot;
    let idle = store.request_lease(&spot, now()).unwrap().lease.unwrap();
    let mut normal = request("alice");
    normal.priority = Normal;
    normal.count = 2;
    let later = now() + Duration::seconds(1);
    let result = store.request_lease(&normal, later).unwrap();
    assert!(result.preempted_lease_ids.is_empty());
    assert_eq!(result.lease.unwrap().node, "beta");
    assert_eq!(store.get_lease(&idle.lease_id).unwrap().unwrap().status, Active);
    normal.count = 3;
    assert!(!store.request_lease(&normal, later).unwrap().granted);
    normal.count = 0;
    assert!(store.request_lease(&normal, later).is_err());
}

#[test]
fn spot_preemption_is_whole_lease_even_for_partial_overlap() {
    for (priority, ids) in [(Normal, vec!["0"]), (Normal, vec!["0", "1"])] {
        let mut store = LeaseStore::open_in_memory().unwrap();
        seed(&store, "alpha", &["x", "x"]);
        let mut spot = pin("idle", "alpha", &["0", "1"]);
        spot.priority = Spot;
        let victim = store.request_lease(&spot, now()).unwrap().lease.unwrap();
        let preempt_at = now() + Duration::seconds(1);
        assert!(!store.request_lease(&spot, preempt_at).unwrap().granted);
        let mut work = pin("alice", "alpha", &ids);
        work.priority = priority;
        let outcome = store.request_lease(&work, preempt_at).unwrap();
        assert_eq!(outcome.preempted_lease_ids, [victim.lease_id.clone()]);
        assert_eq!(outcome.lease.unwrap().resource_ids, ids);
        let updated = store.get_lease(&victim.lease_id).unwrap().unwrap();
        assert_eq!(updated.status, Preempted);
        assert_eq!(updated.grace_ends_at, preempt_at + Duration::seconds(5));
        assert!(store.renew_lease(&victim.lease_id, 3600, preempt_at).is_err());
        assert!(store.tick(updated.grace_ends_at - Duration::seconds(1)).unwrap().is_empty());
        assert_eq!(store.tick(updated.grace_ends_at).unwrap()[0].status, Released);
    }
}

#[test]
fn neither_normal_nor_high_can_displace_research_leases() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["x"]);
    let mut first = request("alice");
    first.priority = Normal;
    store.request_lease(&first, now()).unwrap().lease.unwrap();
    for priority in [Spot, Normal] {
        for mut contender in [request("bob"), pin("bob", "alpha", &["0"])] {
            contender.priority = priority;
            assert!(!store.request_lease(&contender, now() + Duration::seconds(1)).unwrap().granted);
        }
    }
}

#[test]
fn idempotent_replay_preserves_original_allocation_and_rejects_other_users() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["x", "x"]);
    let mut req = pin("alice", "alpha", &["0"]);
    req.idempotency_key = Some("retry".into());
    let original = store.request_lease(&req, now()).unwrap().lease.unwrap();
    let later = now() + Duration::seconds(1);
    req.resource_ids = Some(vec!["1".into()]);
    let replay = store.request_lease(&req, later).unwrap().lease.unwrap();
    assert_eq!(replay.lease_id, original.lease_id);
    assert_eq!(replay.resource_ids, ["0"]);
    assert_eq!(replay.expires_at, original.expires_at);
    req.platform_user = "bob".into();
    let bob_lease = store.request_lease(&req, later).unwrap().lease.unwrap();
    assert_ne!(bob_lease.lease_id, original.lease_id);
    assert_eq!(bob_lease.platform_user, "bob");
    assert_eq!(bob_lease.resource_ids, ["1"]);
    req.platform_user = "alice".into();
    store.release_lease(&original.lease_id).unwrap();
    let after_release = store.request_lease(&req, later).unwrap();
    assert!(!after_release.granted);
    assert_eq!(after_release.lease.unwrap().status, Released);
    assert_eq!(store.list_lease_history(None, None, None, 100).unwrap().len(), 2);
}

#[test]
fn tick_and_renew_obey_deadline_boundaries() {
    let mut store = LeaseStore::open_in_memory().unwrap();
    seed(&store, "alpha", &["x"]);
    let original = store.request_lease(&request("alice"), now()).unwrap().lease.unwrap();
    let id = &original.lease_id;
    let warn = original.expires_at - Duration::minutes(15);
    assert!(store.tick(warn - Duration::seconds(1)).unwrap().is_empty());
    assert_eq!(store.tick(warn).unwrap()[0].status, ExpiringSoon);
    assert!(store.tick(warn).unwrap().is_empty());
    let renewed = store.renew_lease(id, 3600, warn).unwrap();
    assert_eq!(renewed.status, Active);
    assert_eq!(renewed.expires_at, original.expires_at + Duration::hours(1));
    assert_eq!(store.tick(renewed.expires_at).unwrap()[0].status, GracePeriod);
    let in_grace = renewed.expires_at + Duration::seconds(5);
    let renewed = store.renew_lease(id, 1, in_grace).unwrap();
    assert_eq!(renewed.status, Active);
    assert_eq!(renewed.expires_at, in_grace + Duration::seconds(60));
    assert_eq!(store.tick(renewed.expires_at).unwrap()[0].status, GracePeriod);
    assert!(store.tick(renewed.grace_ends_at - Duration::seconds(1)).unwrap().is_empty());
    assert_eq!(store.tick(renewed.grace_ends_at).unwrap()[0].status, Released);
    assert!(store.list_active_leases().unwrap().is_empty());
    assert!(!store.release_lease(id).unwrap());
    assert!(!store.release_lease("missing").unwrap());
    assert!(store.renew_lease(id, 3600, renewed.grace_ends_at).is_err());
}

#[test]
fn history_filters_and_orders_persisted_active_and_released_leases() {
    let dir = TestDir::new();
    let path = dir.join("history.db");
    let mut store = LeaseStore::open(&path).unwrap();
    seed(&store, "alpha", &["x", "x"]);
    seed(&store, "beta", &["x"]);
    store.upsert_resource(&resource("alpha", "npu", "0", "x")).unwrap();
    store.record_node_heartbeat("alpha", now()).unwrap();
    let mut fixtures = [pin("alice", "alpha", &["0"]), pin("bob", "alpha", &["1"]), pin("alice", "beta", &["0"]), pin("alice", "alpha", &["0"])];
    fixtures[3].kind = "npu".into();
    let ids: Vec<_> = fixtures.iter().enumerate().map(|(i, req)|
        store.request_lease(req, now() + Duration::seconds(i as i64)).unwrap().lease.unwrap().lease_id
    ).collect();
    assert!(store.release_lease(&ids[0]).unwrap());
    assert!(!store.release_lease(&ids[0]).unwrap());
    drop(store);
    let store = LeaseStore::open(path).unwrap();
    let filtered = store.list_lease_history(Some(" alice "), Some("alpha"), Some("gpu"), 9).unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].lease_id, ids[0]);
    assert_eq!(filtered[0].status, Released);
    let recent = store.list_lease_history(None, None, None, 2).unwrap();
    assert_eq!([&recent[0].lease_id, &recent[1].lease_id], [&ids[3], &ids[2]]);
    assert_eq!(store.list_lease_history(None, None, None, 0).unwrap().len(), 1);
    assert_eq!(store.list_active_leases().unwrap().len(), 3);
}

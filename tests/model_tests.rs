mod common;

use chrono::Duration;
use gpu_lease::model::*;
use serde_json::{json, Value};

#[test]
fn priorities_have_stable_order_storage_and_wire_values() {
    use Priority::*;
    assert!(Spot < Normal && Normal < High);
    for (priority, number, word) in [(Spot, 0, "SPOT"), (Normal, 10, "NORMAL"), (High, 20, "HIGH")] {
        assert_eq!(priority.as_i64(), number);
        assert_eq!(Priority::from_i64(number), priority);
        assert_eq!(Priority::parse(&word.to_ascii_lowercase()), priority);
        assert_eq!(serde_json::to_value(priority).unwrap(), word);
        assert_eq!(serde_json::from_value::<Priority>(json!(word)).unwrap(), priority);
    }
    for (number, expected) in [(i64::MIN, Spot), (9, Spot), (19, Normal), (i64::MAX, High)] {
        assert_eq!(Priority::from_i64(number), expected);
    }
    assert_eq!(Priority::parse("unknown"), Normal);
    assert!(serde_json::from_value::<Priority>(json!("Spot")).is_err());
}

#[test]
fn lease_status_controls_device_open_and_watcher_attention() {
    use LeaseStatus::*;
    for (status, wire, opens, attention) in [
        (Active, "ACTIVE", true, false),
        (ExpiringSoon, "EXPIRING_SOON", true, true),
        (GracePeriod, "GRACE_PERIOD", false, true),
        (Preempted, "PREEMPTED", false, true),
        (Released, "RELEASED", false, true),
    ] {
        assert_eq!(status.as_str(), wire);
        assert_eq!(LeaseStatus::parse(wire), Some(status));
        assert_eq!(status.allows_new_open(), opens);
        assert_eq!(status.requires_agent_attention(), attention);
        assert_eq!(serde_json::to_value(status).unwrap(), wire);
        assert_eq!(serde_json::from_value::<LeaseStatus>(json!(wire)).unwrap(), status);
    }
    assert_eq!(LeaseStatus::parse("active"), None);
}

#[test]
fn request_optional_fields_default_and_explicit_pin_round_trips() {
    let mut wire = json!({
        "platform_user": "alice", "kind": "gpu", "count": 1,
        "duration_secs": 3600, "priority": "NORMAL", "task_name": "train"
    });
    let req: RequestParams = serde_json::from_value(wire.clone()).unwrap();
    assert!(req.label_selector.is_empty());
    assert!(req.resource_ids.is_none());
    assert!(req.preferred_node.is_none());
    assert!(req.idempotency_key.is_none());
    wire["preferred_node"] = json!("alpha");
    wire["resource_ids"] = json!(["3"]);
    wire["label_selector"] = json!({"model":"Example GPU"});
    wire["idempotency_key"] = json!("train-1");
    let pinned: RequestParams = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(pinned).unwrap(), wire);
}

#[test]
fn action_payload_has_clamped_deadlines_and_status_specific_instructions() {
    let mut lease = common::lease("alice", LeaseStatus::Active, &["0", "2"]);
    let now = common::now();
    let active = ActionPayload::from_lease(&lease, now, true);
    assert!(active.next_actions.is_empty());
    assert_eq!((active.remaining_seconds, active.grace_remaining_seconds), (15, 615));
    lease.status = LeaseStatus::ExpiringSoon;
    assert!(ActionPayload::from_lease(&lease, now, true).next_actions[0].contains("resource_renew"));
    assert!(ActionPayload::from_lease(&lease, now, false).next_actions[0].contains("Cannot renew"));
    for (status, action) in [
        (LeaseStatus::GracePeriod, "checkpoint"),
        (LeaseStatus::Preempted, "drain"),
        (LeaseStatus::Released, "no further action"),
    ] {
        lease.status = status;
        let payload = ActionPayload::from_lease(&lease, now + Duration::hours(1), false);
        assert_eq!((payload.remaining_seconds, payload.grace_remaining_seconds), (0, 0));
        assert!(payload.next_actions.iter().any(|item| item.contains(action)));
        let wire = serde_json::to_value(payload).unwrap();
        assert_eq!(wire["event"], status.as_str());
        assert_eq!(wire["resource_ids"], json!(["0", "2"]));
        let decoded: ActionPayload = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), wire);
    }
}

#[test]
fn free_overview_omits_unavailable_metadata_and_sync_round_trips() {
    let wire = json!({
        "node":"alpha","online":false,
        "resources":[{"kind":"gpu","resource_id":"0","labels":{},"topo_group":"sw0","availability":"OFFLINE"}]
    });
    let overview: NodeOverview = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(overview).unwrap(), wire);
    let sync = NodeSyncResponse {
        node: "alpha".into(),
        server_time: common::now(),
        active_leases: vec![common::lease("alice", LeaseStatus::Active, &["0"])],
        linux_user_map: [("alice".into(), "local-alice".into())].into(),
    };
    let encoded = serde_json::to_value(sync).unwrap();
    let decoded: NodeSyncResponse = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
    let request = NodeSyncRequest {
        node: "alpha".into(),
        resources: vec![common::resource("alpha", "gpu", "0", "sw0")],
        telemetry: Default::default(),
    };
    let encoded: Value = serde_json::to_value(request).unwrap();
    let decoded: NodeSyncRequest = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
}

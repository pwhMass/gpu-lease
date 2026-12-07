#![allow(dead_code)] // Each integration target uses a different subset of the fixtures.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::{DateTime, Utc};
use gpu_lease::model::{Lease, LeaseStatus, Priority, RequestParams, Resource, ShareMode};
use gpu_lease::store::LeaseStore;

pub fn now() -> DateTime<Utc> {
    DateTime::from_timestamp(1_750_000_000, 0).unwrap()
}

pub fn request(user: &str) -> RequestParams {
    RequestParams {
        platform_user: user.into(),
        kind: "gpu".into(),
        count: 1,
        duration_secs: 3600,
        priority: Priority::Normal,
        task_name: "training".into(),
        label_selector: Default::default(),
        preferred_node: None,
        resource_ids: None,
        share_mode: ShareMode::Exclusive,
        vram_gb: None,
        idempotency_key: None,
        wait_if_busy: false,
        queue_ttl_secs: None,
    }
}

pub fn pin(user: &str, node: &str, ids: &[&str]) -> RequestParams {
    RequestParams {
        preferred_node: Some(node.into()),
        count: ids.len(),
        resource_ids: Some(ids.iter().map(|id| (*id).into()).collect()),
        ..request(user)
    }
}

pub fn resource(node: &str, kind: &str, id: &str, group: &str) -> Resource {
    Resource {
        node: node.into(),
        kind: kind.into(),
        resource_id: id.into(),
        labels: [("model".into(), "Example GPU".into())].into(),
        topo_group: group.into(),
    }
}

pub fn seed(store: &LeaseStore, node: &str, groups: &[&str]) {
    for (id, group) in groups.iter().enumerate() {
        store.upsert_resource(&resource(node, "gpu", &id.to_string(), group)).unwrap();
    }
    store.record_node_heartbeat(node, now()).unwrap();
}

pub fn lease(user: &str, status: LeaseStatus, ids: &[&str]) -> Lease {
    Lease {
        lease_id: format!("lease-{user}"),
        platform_user: user.into(),
        node: "alpha".into(),
        kind: "gpu".into(),
        resource_ids: ids.iter().map(|id| (*id).into()).collect(),
        priority: Priority::Normal,
        share_mode: ShareMode::Exclusive,
        vram_gb: None,
        status,
        task_name: "training".into(),
        created_at: now(),
        expires_at: now() + chrono::Duration::seconds(15),
        grace_ends_at: now() + chrono::Duration::seconds(615),
    }
}

pub struct TestDir(PathBuf);

impl TestDir {
    pub fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&root).unwrap();
        loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = root.join(format!("test-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("create {}: {err}", path.display()),
            }
        }
    }

    pub fn join(&self, file: &str) -> PathBuf {
        self.0.join(file)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tracing::{info, warn};

use crate::nvidia::read_passwd_uid_map;
use crate::reconcile::ReconcileMode;

/// 门禁自动写入容器的不可伪造归属标签（由内核 SO_PEERCRED UID 解析而来）
pub const OWNER_LABEL: &str = "gpu-lease.owner";
/// 管理员可显式标记的豁免标签；非 root 用户经门禁创建的容器会强制覆写为 `"false"` 以覆盖镜像自带标签
pub const EXEMPT_LABEL: &str = "gpu-lease.exempt";

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_CREATE_BODY_BYTES: usize = 4 * 1024 * 1024;

/// 门禁实时持有的本机租约快照（由 `gpu-lease-agent` 每次同步刷新）
#[derive(Debug, Default, Clone)]
pub struct GuardLeaseSnapshot {
    /// 当前节点名（用于门禁拒绝报错里明确指出拦截节点）
    pub node_name: String,
    /// `linux_uid -> (gpu_id -> expires_at)`：按内核 UID 索引并带截止时间，控制面断连后过期租约自动停止签发新容器
    pub allowed_gpus_by_uid: BTreeMap<u32, BTreeMap<String, DateTime<Utc>>>,
    /// `linux_uid -> linux_username`（来自 agent 调谐，兼容 NSS/LDAP）
    pub uid_usernames: BTreeMap<u32, String>,
    /// 豁免门禁拦截的 Linux UID（如 `0` / root）
    pub exempt_uids: BTreeSet<u32>,
}

impl GuardLeaseSnapshot {
    /// 返回该 UID 在 `now` 时刻仍有效的 GPU ID 集合
    pub fn active_gpus_for_uid(&self, uid: u32, now: DateTime<Utc>) -> BTreeSet<String> {
        self.allowed_gpus_by_uid
            .get(&uid)
            .map(|m| {
                m.iter()
                    .filter(|(_, exp)| **exp > now)
                    .map(|(gid, _)| gid.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

pub type SharedGuardState = Arc<RwLock<GuardLeaseSnapshot>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardDecision {
    /// 非 GPU 容器、豁免用户或 audit 模式：原样透传
    PassThrough,
    /// 合法 GPU 容器：已改写 DeviceRequests / 注入 owner label 后转发
    Rewrite(Vec<u8>),
    /// 拒绝创建（返回 HTTP 4xx JSON 给 Docker CLI）
    Deny { status_code: u16, message: String },
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn percent_decode_path(raw: &str) -> Result<String, String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("truncated percent-escape in request target".into());
            }
            let Some(hi) = hex_val(bytes[i + 1]) else {
                return Err("invalid hex digit in percent-escape".into());
            };
            let Some(lo) = hex_val(bytes[i + 2]) else {
                return Err("invalid hex digit in percent-escape".into());
            };
            let decoded = (hi << 4) | lo;
            if decoded == 0 {
                return Err("NUL byte in request target".into());
            }
            out.push(decoded);
            i += 3;
        } else {
            if bytes[i] == 0 {
                return Err("NUL byte in request target".into());
            }
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "non-UTF-8 byte sequence in request target".into())
}

/// 规范化 Docker API 路径：剥离 absolute-form scheme+authority、去掉查询串/片段、
/// 解码 `%XX`、消解 `.` / `..` 与多余斜杠，并剥离可选的 `vX.Y` API 版本前缀
fn normalize_docker_api_path(target: &str) -> Result<Vec<String>, String> {
    if target.is_empty() {
        return Err("empty request target".into());
    }
    let without_query = target
        .split(['?', '#'])
        .next()
        .unwrap_or("");
    let raw_path = if without_query == "*" {
        return Ok(Vec::new());
    } else if without_query.starts_with('/') {
        without_query
    } else if let Some(scheme_pos) = without_query.find("://") {
        let scheme = &without_query[..scheme_pos];
        if scheme.is_empty() || scheme.contains('/') {
            return Err("invalid scheme in request target".into());
        }
        let after_scheme = &without_query[scheme_pos + 3..];
        match after_scheme.find('/') {
            Some(slash) => &after_scheme[slash..],
            None => "/",
        }
    } else {
        return Err("request target must be origin-form or absolute-form".into());
    };

    let decoded = percent_decode_path(raw_path)?;
    let norm = normalize_unix_path(&decoded);
    let segs: Vec<String> = norm
        .split('/')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    match segs.as_slice() {
        [ver, rest @ ..]
            if ver.starts_with('v')
                && ver.len() > 1
                && ver[1..].chars().all(|c| c.is_ascii_digit() || c == '.') =>
        {
            Ok(rest.to_vec())
        }
        _ => Ok(segs),
    }
}

fn split_docker_api_path(target: &str) -> Vec<String> {
    normalize_docker_api_path(target).unwrap_or_default()
}

/// 规范化请求路径后判断是否为 Docker Engine 创建容器接口：`POST /(vX.Y/)?containers/create(?...)`
pub fn is_container_create_request(method: &str, target: &str) -> bool {
    if !method.eq_ignore_ascii_case("POST") {
        return false;
    }
    let segs = split_docker_api_path(target);
    matches!(
        segs.iter().map(String::as_str).collect::<Vec<_>>().as_slice(),
        ["containers", "create"]
    )
}

/// 判断是否为 Docker Engine 容器 exec 创建接口：`POST /(vX.Y/)?containers/{id}/exec(?...)`
pub fn is_container_exec_create_request(method: &str, target: &str) -> bool {
    if !method.eq_ignore_ascii_case("POST") {
        return false;
    }
    let segs = split_docker_api_path(target);
    matches!(
        segs.iter().map(String::as_str).collect::<Vec<_>>().as_slice(),
        ["containers", id, "exec"] if !id.is_empty()
    )
}

/// 判断是否为允许 HTTP `Upgrade` / hijack 双向透传的 Docker 交互端点：
/// - `POST /(vX.Y/)?containers/{id}/attach`
/// - `GET  /(vX.Y/)?containers/{id}/attach/ws`
/// - `POST /(vX.Y/)?exec/{id}/start`
pub fn is_docker_hijack_request(method: &str, target: &str) -> bool {
    let segs = split_docker_api_path(target);
    let refs: Vec<&str> = segs.iter().map(String::as_str).collect();
    if method.eq_ignore_ascii_case("POST") {
        matches!(
            refs.as_slice(),
            ["containers", id, "attach"] | ["exec", id, "start"] if !id.is_empty()
        )
    } else if method.eq_ignore_ascii_case("GET") {
        matches!(
            refs.as_slice(),
            ["containers", id, "attach", "ws"] if !id.is_empty()
        )
    } else {
        false
    }
}

/// 大小写不敏感查找 JSON 对象键（对齐 Go `encoding/json` 结构体解码语义），若存在大小写冲突的重复键返回 `Err`
fn find_key_ci<'a>(obj: &'a Map<String, Value>, target: &str) -> Result<Option<&'a str>, String> {
    let mut found: Option<&'a str> = None;
    for k in obj.keys() {
        if k.eq_ignore_ascii_case(target) {
            if let Some(prev) = found {
                return Err(format!(
                    "conflicting JSON keys '{prev}' and '{k}' for field '{target}'"
                ));
            }
            found = Some(k.as_str());
        }
    }
    Ok(found)
}

fn get_ci<'a>(obj: &'a Map<String, Value>, target: &str) -> Result<Option<&'a Value>, String> {
    Ok(find_key_ci(obj, target)?.and_then(|k| obj.get(k)))
}

fn remove_all_ci(obj: &mut Map<String, Value>, target: &str) {
    let keys: Vec<String> = obj
        .keys()
        .filter(|k| k.eq_ignore_ascii_case(target))
        .cloned()
        .collect();
    for k in keys {
        obj.remove(&k);
    }
}

fn is_gpu_device_request(req: &Map<String, Value>) -> Result<bool, String> {
    if let Some(driver) = get_ci(req, "Driver")?.and_then(Value::as_str) {
        if driver.eq_ignore_ascii_case("nvidia") || driver.eq_ignore_ascii_case("cdi") {
            return Ok(true);
        }
    }
    if let Some(caps) = get_ci(req, "Capabilities")?.and_then(Value::as_array) {
        for group in caps {
            if let Some(items) = group.as_array() {
                for item in items {
                    if let Some(s) = item.as_str() {
                        let lower = s.to_ascii_lowercase();
                        if matches!(
                            lower.as_str(),
                            "gpu"
                                | "nvidia"
                                | "compute"
                                | "utility"
                                | "graphics"
                                | "video"
                                | "display"
                                | "compat32"
                                | "all"
                        ) {
                            return Ok(true);
                        }
                    }
                }
            }
        }
    }
    Ok(false)
}

/// 词法规范化 POSIX 路径：折叠重复 `/` 并消解 `.` / `..`，防止 `/dev//nvidia0`、`/dev/./nvidia0`、`/var/run/../run/docker.sock` 等绕过
fn normalize_unix_path(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    let is_abs = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for seg in path.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if let Some(&last) = parts.last() {
                    if last != ".." {
                        parts.pop();
                        continue;
                    }
                }
                if !is_abs {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    if is_abs {
        format!("/{}", parts.join("/"))
    } else if parts.is_empty() {
        ".".to_string()
    } else {
        parts.join("/")
    }
}

fn is_nvidia_or_gpu_device_path(path: &str) -> bool {
    let norm = normalize_unix_path(path);
    norm.starts_with("/dev/nvidia") || norm == "/dev/dri" || norm.starts_with("/dev/dri/")
}

fn is_dangerous_device_host_path(norm: &str) -> bool {
    matches!(norm, "/" | "/dev")
}

fn push_unique_path(paths: &mut Vec<String>, candidate: String) {
    if !candidate.is_empty() && !paths.contains(&candidate) {
        paths.push(candidate);
    }
}

/// 将 `HostConfig.Devices[].PathOnHost` 解析为词法规范化路径及宿主机真实/符号链接目标路径集合。
fn resolve_host_device_paths(path: &str) -> Vec<String> {
    let norm = normalize_unix_path(path);
    let mut paths = vec![norm.clone()];

    if let Ok(canon) = std::fs::canonicalize(&norm) {
        push_unique_path(&mut paths, normalize_unix_path(&canon.to_string_lossy()));
        return paths;
    }

    let mut current = PathBuf::from(&norm);
    for _ in 0..16 {
        if let Ok(target) = std::fs::read_link(&current) {
            let next = if target.is_absolute() {
                target
            } else {
                let base = current
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()));
                match base {
                    Some(parent) => parent.join(target),
                    None => target,
                }
            };
            let next_norm = normalize_unix_path(&next.to_string_lossy());
            let already_seen = paths.contains(&next_norm);
            push_unique_path(&mut paths, next_norm.clone());
            if let Ok(canon) = std::fs::canonicalize(&next_norm) {
                push_unique_path(&mut paths, normalize_unix_path(&canon.to_string_lossy()));
                break;
            }
            if already_seen {
                break;
            }
            current = PathBuf::from(next_norm);
        } else {
            let mut suffix_parts = Vec::new();
            let mut probe = current.as_path();
            while let Some(name) = probe.file_name() {
                suffix_parts.push(name.to_os_string());
                let Some(parent) = probe.parent().filter(|p| !p.as_os_str().is_empty()) else {
                    break;
                };
                if let Ok(canon_parent) = std::fs::canonicalize(parent) {
                    let mut combined = canon_parent;
                    for part in suffix_parts.iter().rev() {
                        combined.push(part);
                    }
                    push_unique_path(&mut paths, normalize_unix_path(&combined.to_string_lossy()));
                    break;
                }
                probe = parent;
            }
            break;
        }
    }

    paths
}

fn parse_nvidia_gpu_index_from_path(path: &str) -> Option<String> {
    let norm = normalize_unix_path(path);
    let suffix = norm.strip_prefix("/dev/nvidia")?;
    if !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit()) {
        Some(suffix.to_string())
    } else {
        None
    }
}

fn path_exposes_socket(norm_bind: &str, socket_path: &Path) -> bool {
    let check_target = |target_norm: &str| {
        if target_norm.is_empty() {
            return false;
        }
        norm_bind == "/"
            || norm_bind == target_norm
            || target_norm
                .strip_prefix(norm_bind)
                .is_some_and(|rest| rest.starts_with('/'))
    };
    let raw_norm = normalize_unix_path(&socket_path.to_string_lossy());
    if check_target(&raw_norm) {
        return true;
    }
    if let Ok(canon) = std::fs::canonicalize(socket_path) {
        let canon_norm = normalize_unix_path(&canon.to_string_lossy());
        if check_target(&canon_norm) {
            return true;
        }
    }
    false
}

fn is_dangerous_normalized_bind(norm: &str, upstream_socket: Option<&Path>) -> bool {
    matches!(norm, "/" | "/var" | "/var/run" | "/run" | "/dev")
        || norm.ends_with("docker.sock")
        || is_nvidia_or_gpu_device_path(norm)
        || upstream_socket.is_some_and(|sock| path_exposes_socket(norm, sock))
}

fn is_dangerous_bind_source(src: &str, upstream_socket: Option<&Path>) -> bool {
    let norm = normalize_unix_path(src);
    if is_dangerous_normalized_bind(&norm, upstream_socket) {
        return true;
    }
    if let Ok(canon) = std::fs::canonicalize(&norm) {
        let canon_norm = normalize_unix_path(&canon.to_string_lossy());
        if is_dangerous_normalized_bind(&canon_norm, upstream_socket) {
            return true;
        }
    }
    false
}

fn is_nvidia_cgroup_rule(rule: &str) -> bool {
    let mut parts = rule.split_whitespace();
    let Some(kind) = parts.next() else {
        return false;
    };
    let Some(major_minor) = parts.next() else {
        return kind.eq_ignore_ascii_case("a");
    };
    if !(kind.eq_ignore_ascii_case("c") || kind.eq_ignore_ascii_case("a")) {
        return false;
    }
    let major = major_minor.split(':').next().unwrap_or("");
    major == "*"
        || major
            .parse::<u32>()
            .is_ok_and(|m| matches!(m, 195 | 226 | 235 | 510))
}

fn binds_docker_socket(
    host_cfg: &Map<String, Value>,
    upstream_socket: Option<&Path>,
) -> Result<bool, String> {
    if let Some(binds) = get_ci(host_cfg, "Binds")?.and_then(Value::as_array) {
        for b in binds.iter().filter_map(Value::as_str) {
            let src = b.split(':').next().unwrap_or("");
            if is_dangerous_bind_source(src, upstream_socket) {
                return Ok(true);
            }
        }
    }
    if let Some(mounts) = get_ci(host_cfg, "Mounts")?.and_then(Value::as_array) {
        for m in mounts.iter().filter_map(Value::as_object) {
            if let Some(src) = get_ci(m, "Source")?.and_then(Value::as_str) {
                if is_dangerous_bind_source(src, upstream_socket) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn has_legacy_nvidia_runtime_gpu_env(
    root: &Map<String, Value>,
    host_cfg: &Map<String, Value>,
) -> Result<bool, String> {
    let runtime_is_nvidia = get_ci(host_cfg, "Runtime")?
        .and_then(Value::as_str)
        .is_some_and(|r| r.eq_ignore_ascii_case("nvidia"));
    if !runtime_is_nvidia {
        return Ok(false);
    }
    let mut env_val: Option<&str> = None;
    if let Some(envs) = get_ci(root, "Env")?.and_then(Value::as_array) {
        for entry in envs {
            if let Some(s) = entry.as_str() {
                if let Some(v) = s.strip_prefix("NVIDIA_VISIBLE_DEVICES=") {
                    env_val = Some(v.trim());
                }
            }
        }
    }
    Ok(!matches!(env_val, Some("" | "none" | "void")))
}

/// 核心门禁决策（纯函数，可直接单元测试）：
/// - 豁免 UID（如 `root`）→ `PassThrough`
/// - 非 GPU 且非 `--privileged` 且未挂载 `docker.sock` / `/dev` 的普通容器 → `PassThrough`（不影响 OAI 5G、MySQL 等）
/// - `audit` 模式 → 仅记录审计日志并 `PassThrough`
/// - `enforce` 模式：
///   - 畸形 JSON 或大小写重复键 → 400 Fail-Closed（防止与 Moby Go JSON 解码差异绕过）
///   - GPU / `--privileged` / 挂载 `docker.sock` 容器 → 校验租约，强制改写 `DeviceRequests`、注入不可伪造 `gpu-lease.owner` 并显式覆写 `gpu-lease.exempt="false"`（覆盖镜像自带标签）
pub fn inspect_create_container_request(
    body: &[u8],
    caller_user: &str,
    caller_uid: u32,
    allowed_gpus: Option<&BTreeSet<String>>,
    exempt_uids: &BTreeSet<u32>,
    mode: ReconcileMode,
) -> GuardDecision {
    inspect_create_container_request_with_upstream(
        body,
        caller_user,
        caller_uid,
        allowed_gpus,
        exempt_uids,
        mode,
        None,
    )
}

pub fn inspect_create_container_request_with_upstream(
    body: &[u8],
    caller_user: &str,
    caller_uid: u32,
    allowed_gpus: Option<&BTreeSet<String>>,
    exempt_uids: &BTreeSet<u32>,
    mode: ReconcileMode,
    upstream_socket: Option<&Path>,
) -> GuardDecision {
    if caller_uid == 0 || exempt_uids.contains(&caller_uid) {
        return GuardDecision::PassThrough;
    }

    let mut root_val = match serde_json::from_slice::<Value>(body) {
        Ok(v) => v,
        Err(e) => {
            if mode == ReconcileMode::Enforce {
                return GuardDecision::Deny {
                    status_code: 400,
                    message: format!("gpu-lease: invalid container create JSON: {e}"),
                };
            }
            return GuardDecision::PassThrough;
        }
    };
    let Some(root) = root_val.as_object_mut() else {
        if mode == ReconcileMode::Enforce {
            return GuardDecision::Deny {
                status_code: 400,
                message: "gpu-lease: container create payload must be a JSON object".into(),
            };
        }
        return GuardDecision::PassThrough;
    };

    let host_cfg_key = match find_key_ci(root, "HostConfig") {
        Ok(Some(k)) => k.to_string(),
        Ok(None) => return GuardDecision::PassThrough,
        Err(msg) => {
            return if mode == ReconcileMode::Enforce {
                GuardDecision::Deny {
                    status_code: 400,
                    message: format!("gpu-lease: {msg}"),
                }
            } else {
                GuardDecision::PassThrough
            };
        }
    };

    if root.get(&host_cfg_key).is_some_and(Value::is_null) {
        return GuardDecision::PassThrough;
    }

    let inspect_result = (|| -> Result<(bool, bool, bool, bool, bool, bool), String> {
        let Some(host_cfg) = root.get(&host_cfg_key).and_then(Value::as_object) else {
            return Err("HostConfig must be a JSON object".into());
        };
        let is_privileged = get_ci(host_cfg, "Privileged")?
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mut has_dangerous_bind = binds_docker_socket(host_cfg, upstream_socket)?;
        let mut has_gpu_req = false;
        if let Some(arr) = get_ci(host_cfg, "DeviceRequests")?.and_then(Value::as_array) {
            for item in arr.iter().filter_map(Value::as_object) {
                if is_gpu_device_request(item)? {
                    has_gpu_req = true;
                }
            }
        }
        let mut has_nvidia_dev = false;
        if let Some(arr) = get_ci(host_cfg, "Devices")?.and_then(Value::as_array) {
            for d in arr.iter().filter_map(Value::as_object) {
                if let Some(host_path) = get_ci(d, "PathOnHost")?.and_then(Value::as_str) {
                    for resolved in resolve_host_device_paths(host_path) {
                        if is_dangerous_device_host_path(&resolved) {
                            has_dangerous_bind = true;
                        }
                        if is_nvidia_or_gpu_device_path(&resolved) {
                            has_nvidia_dev = true;
                        }
                    }
                }
                if get_ci(d, "PathInContainer")?
                    .and_then(Value::as_str)
                    .is_some_and(is_nvidia_or_gpu_device_path)
                {
                    has_nvidia_dev = true;
                }
            }
        }
        let has_nvidia_rule = get_ci(host_cfg, "DeviceCgroupRules")?
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .any(is_nvidia_cgroup_rule)
            });
        let has_legacy_nvidia = has_legacy_nvidia_runtime_gpu_env(root, host_cfg)?;
        Ok((
            is_privileged,
            has_dangerous_bind,
            has_gpu_req,
            has_nvidia_dev,
            has_nvidia_rule,
            has_legacy_nvidia,
        ))
    })();

    let (
        is_privileged,
        has_dangerous_bind,
        has_gpu_req,
        has_nvidia_dev,
        has_nvidia_rule,
        has_legacy_nvidia,
    ) = match inspect_result {
        Ok(tuple) => tuple,
        Err(msg) => {
            return if mode == ReconcileMode::Enforce {
                GuardDecision::Deny {
                    status_code: 400,
                    message: format!("gpu-lease: {msg}"),
                }
            } else {
                GuardDecision::PassThrough
            };
        }
    };

    if !is_privileged
        && !has_dangerous_bind
        && !has_gpu_req
        && !has_nvidia_dev
        && !has_nvidia_rule
        && !has_legacy_nvidia
    {
        return GuardDecision::PassThrough;
    }

    if mode == ReconcileMode::Audit {
        info!(
            user = %caller_user,
            uid = caller_uid,
            privileged = is_privileged,
            dangerous_bind = has_dangerous_bind,
            has_gpu_req,
            has_nvidia_dev,
            allowed = ?allowed_gpus,
            "docker-guard [audit]: observed GPU/privileged container create (pass-through)"
        );
        return GuardDecision::PassThrough;
    }

    if is_privileged {
        return GuardDecision::Deny {
            status_code: 403,
            message: format!(
                "gpu-lease: denied for linux user '{caller_user}' (uid={caller_uid}): --privileged exposes all host /dev/nvidia* devices and bypasses GPU isolation. For non-GPU networking containers (e.g. 5G core), use --cap-add=NET_ADMIN --device=/dev/net/tun instead"
            ),
        };
    }

    if has_dangerous_bind {
        return GuardDecision::Deny {
            status_code: 403,
            message: format!(
                "gpu-lease: denied for linux user '{caller_user}' (uid={caller_uid}): mounting docker.sock, /dev, /run, /var, or / is not allowed on a GPU-guarded node; mount only specific non-GPU devices (e.g. --device=/dev/net/tun) or data directories"
            ),
        };
    }

    if has_nvidia_rule {
        return GuardDecision::Deny {
            status_code: 403,
            message: format!(
                "gpu-lease: denied for linux user '{caller_user}' (uid={caller_uid}): custom NVIDIA DeviceCgroupRules are not allowed; use --gpus with an active lease"
            ),
        };
    }

    let allowed_vec: Vec<String> = allowed_gpus
        .map(|s| s.iter().cloned().collect())
        .unwrap_or_default();
    if allowed_vec.is_empty() {
        return GuardDecision::Deny {
            status_code: 403,
            message: format!(
                "gpu-lease: denied for linux user '{caller_user}' (uid={caller_uid}): no active GPU lease matched on this node. Request a lease first, or check your Linux account binding on the web panel if your platform username differs from '{caller_user}'"
            ),
        };
    }
    let allowed_set: BTreeSet<&str> = allowed_vec.iter().map(String::as_str).collect();
    let mut effective_gpus: Vec<String> = allowed_vec.clone();

    if let Some(host_cfg) = root.get_mut(&host_cfg_key).and_then(Value::as_object_mut) {
        // 1. 校验并规范化 HostConfig.DeviceRequests（大小写无关）
        if let Ok(Some(dr_key)) = find_key_ci(host_cfg, "DeviceRequests").map(|o| o.map(str::to_string)) {
            if let Some(reqs) = host_cfg.get_mut(&dr_key).and_then(Value::as_array_mut) {
                let mut union_gpus: Vec<String> = Vec::new();
                let mut saw_gpu_device_request = false;
                for req_val in reqs.iter_mut() {
                    let Some(req) = req_val.as_object_mut() else {
                        continue;
                    };
                    if !is_gpu_device_request(req).unwrap_or(false) {
                        continue;
                    }
                    saw_gpu_device_request = true;
                    let requested_ids: Vec<String> = get_ci(req, "DeviceIDs")
                        .ok()
                        .flatten()
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(ToString::to_string)
                                .collect()
                        })
                        .unwrap_or_default();

                    let count_opt = get_ci(req, "Count").ok().flatten().and_then(Value::as_i64);

                    let selected: Vec<String> = if !requested_ids.is_empty() {
                        if requested_ids.iter().any(|id| id.eq_ignore_ascii_case("all")) {
                            allowed_vec.clone()
                        } else {
                            let unauthorized: Vec<&str> = requested_ids
                                .iter()
                                .map(String::as_str)
                                .filter(|id| !allowed_set.contains(id))
                                .collect();
                            if !unauthorized.is_empty() {
                                return GuardDecision::Deny {
                                    status_code: 403,
                                    message: format!(
                                        "gpu-lease: user '{caller_user}' requested GPU(s) {:?}, but active lease only allows {:?}",
                                        unauthorized, allowed_vec
                                    ),
                                };
                            }
                            requested_ids
                        }
                    } else {
                        match count_opt {
                            Some(0) => {
                                // Moby 语义：Count=0 且无 DeviceIDs 表示 void（不挂卡），保持 0 不扩大权限
                                Vec::new()
                            }
                            Some(count) if count > 0 => {
                                if (count as usize) > allowed_vec.len() {
                                    return GuardDecision::Deny {
                                        status_code: 403,
                                        message: format!(
                                            "gpu-lease: user '{caller_user}' requested {count} GPU(s), but active lease only allows {} ({:?})",
                                            allowed_vec.len(),
                                            allowed_vec
                                        ),
                                    };
                                }
                                allowed_vec.iter().take(count as usize).cloned().collect()
                            }
                            _ => {
                                // --gpus all (Count == -1 或缺省) 自动收紧为当前已租到的卡
                                allowed_vec.clone()
                            }
                        }
                    };

                    for gid in &selected {
                        if !union_gpus.contains(gid) {
                            union_gpus.push(gid.clone());
                        }
                    }
                    remove_all_ci(req, "Count");
                    remove_all_ci(req, "DeviceIDs");
                    req.insert("Count".into(), Value::from(0));
                    req.insert(
                        "DeviceIDs".into(),
                        Value::Array(selected.into_iter().map(Value::String).collect()),
                    );
                }
                if saw_gpu_device_request {
                    effective_gpus = union_gpus;
                }
            }
        }

        // 2. 校验 HostConfig.Devices 中的 /dev/nvidia* 与 /dev/dri（含 PathOnHost 宿主机符号链接目标）
        if let Ok(Some(devs_key)) = find_key_ci(host_cfg, "Devices").map(|o| o.map(str::to_string)) {
            if let Some(devs) = host_cfg.get(&devs_key).and_then(Value::as_array) {
                for dev in devs.iter().filter_map(Value::as_object) {
                    for key in ["PathOnHost", "PathInContainer"] {
                        if let Ok(Some(Value::String(p))) = get_ci(dev, key) {
                            let candidates = if key == "PathOnHost" {
                                resolve_host_device_paths(p)
                            } else {
                                vec![normalize_unix_path(p)]
                            };
                            for norm in candidates {
                                if let Some(gpu_idx) = parse_nvidia_gpu_index_from_path(&norm) {
                                    if !allowed_set.contains(gpu_idx.as_str()) {
                                        return GuardDecision::Deny {
                                            status_code: 403,
                                            message: format!(
                                                "gpu-lease: device '{p}' is not in user '{caller_user}' active lease ({:?})",
                                                allowed_vec
                                            ),
                                        };
                                    }
                                } else if norm.starts_with("/dev/nvidia-caps")
                                    || norm == "/dev/dri"
                                    || norm.starts_with("/dev/dri/")
                                {
                                    return GuardDecision::Deny {
                                        status_code: 403,
                                        message: format!(
                                            "gpu-lease: direct mapping of '{p}' is not allowed for user '{caller_user}'; use --gpus with an active lease"
                                        ),
                                    };
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // 3. 若使用 legacy nvidia runtime / NVIDIA_VISIBLE_DEVICES，强制同步为获批卡列表
    if has_legacy_nvidia {
        let env_key = find_key_ci(root, "Env")
            .ok()
            .flatten()
            .unwrap_or("Env")
            .to_string();
        let env_arr = root
            .entry(env_key)
            .or_insert_with(|| Value::Array(Vec::new()));
        if !env_arr.is_array() {
            *env_arr = Value::Array(Vec::new());
        }
        if let Some(arr) = env_arr.as_array_mut() {
            arr.retain(|v| {
                !v.as_str()
                    .is_some_and(|s| s.starts_with("NVIDIA_VISIBLE_DEVICES="))
            });
            arr.push(Value::String(format!(
                "NVIDIA_VISIBLE_DEVICES={}",
                effective_gpus.join(",")
            )));
        }
    }

    // 4. 注入不可伪造的 gpu-lease.owner，并显式覆写 gpu-lease.exempt="false"（防止镜像自带 exempt=true 合并生效）
    let labels_key = match find_key_ci(root, "Labels") {
        Ok(opt) => opt.unwrap_or("Labels").to_string(),
        Err(msg) => {
            return GuardDecision::Deny {
                status_code: 400,
                message: format!("gpu-lease: {msg}"),
            };
        }
    };
    let labels_val = root
        .entry(labels_key)
        .or_insert_with(|| Value::Object(Map::new()));
    if !labels_val.is_object() {
        *labels_val = Value::Object(Map::new());
    }
    if let Some(labels) = labels_val.as_object_mut() {
        remove_all_ci(labels, EXEMPT_LABEL);
        remove_all_ci(labels, OWNER_LABEL);
        labels.insert(EXEMPT_LABEL.into(), Value::String("false".into()));
        labels.insert(OWNER_LABEL.into(), Value::String(caller_user.to_string()));
    }

    match serde_json::to_vec(&root_val) {
        Ok(bytes) => GuardDecision::Rewrite(bytes),
        Err(e) => GuardDecision::Deny {
            status_code: 500,
            message: format!("gpu-lease: failed to serialize rewritten container config: {e}"),
        },
    }
}

/// 校验 `POST /containers/{id}/exec` 请求体：在 `Enforce` 模式下禁止非豁免用户以 `Privileged: true` 逃逸。
pub fn inspect_exec_create_request(
    body: &[u8],
    caller_user: &str,
    caller_uid: u32,
    exempt_uids: &BTreeSet<u32>,
    mode: ReconcileMode,
) -> GuardDecision {
    if caller_uid == 0 || exempt_uids.contains(&caller_uid) {
        return GuardDecision::PassThrough;
    }

    let root_val = match serde_json::from_slice::<Value>(body) {
        Ok(v) => v,
        Err(e) => {
            return if mode == ReconcileMode::Enforce {
                GuardDecision::Deny {
                    status_code: 400,
                    message: format!("gpu-lease: invalid exec create JSON: {e}"),
                }
            } else {
                GuardDecision::PassThrough
            };
        }
    };
    let Some(root) = root_val.as_object() else {
        return if mode == ReconcileMode::Enforce {
            GuardDecision::Deny {
                status_code: 400,
                message: "gpu-lease: exec create payload must be a JSON object".into(),
            }
        } else {
            GuardDecision::PassThrough
        };
    };

    let is_privileged = match get_ci(root, "Privileged") {
        Ok(val) => val.and_then(Value::as_bool).unwrap_or(false),
        Err(msg) => {
            return if mode == ReconcileMode::Enforce {
                GuardDecision::Deny {
                    status_code: 400,
                    message: format!("gpu-lease: {msg}"),
                }
            } else {
                GuardDecision::PassThrough
            };
        }
    };

    if !is_privileged {
        return GuardDecision::PassThrough;
    }

    if mode == ReconcileMode::Audit {
        info!(
            user = %caller_user,
            uid = caller_uid,
            "docker-guard [audit]: observed privileged container exec create (pass-through)"
        );
        return GuardDecision::PassThrough;
    }

    GuardDecision::Deny {
        status_code: 403,
        message: format!(
            "gpu-lease: denied for linux user '{caller_user}' (uid={caller_uid}): --privileged exec is not allowed on a GPU-guarded node because it can bypass GPU device isolation"
        ),
    }
}

/// 从 Linux `/proc/<pid>/cgroup` 内容提取 Docker 容器 64 位十六进制 ID（兼容 cgroup v1 与 v2）
pub fn parse_docker_container_id_from_cgroup(cgroup_content: &str) -> Option<String> {
    for line in cgroup_content.lines() {
        let path = line.rsplit(':').next().unwrap_or(line).trim();
        for seg in path.split('/') {
            // cgroup v2 / systemd driver: docker-<64hex>.scope
            if let Some(rest) = seg.strip_prefix("docker-") {
                let id = rest.strip_suffix(".scope").unwrap_or(rest);
                if is_docker_container_id(id) {
                    return Some(id.to_string());
                }
            }
            // cgroup v1 cgroupfs driver: .../docker/<64hex>
            if is_docker_container_id(seg) && path.contains("/docker/") {
                return Some(seg.to_string());
            }
        }
    }
    None
}

fn is_docker_container_id(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// 读取宿主机 PID 对应的 Docker 容器 ID（非容器进程返回 `None`）
pub fn read_pid_docker_container_id(pid: u32) -> Option<String> {
    let raw = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    parse_docker_container_id_from_cgroup(&raw)
}

/// Docker 容器基础元数据（用于归属穿透与展示）
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DockerContainerMeta {
    pub name: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub mount_sources: Vec<String>,
}

/// 从路径中提取 `/home/<user>` 里的用户名（支持 `/home/alice` 或 `/home/alice/...`）
pub fn extract_home_username_from_path(path: &str) -> Option<String> {
    let norm = normalize_unix_path(path);
    let rest = norm.strip_prefix("/home/")?;
    let user = rest.split('/').next()?.trim();
    if user.is_empty()
        || user == "."
        || user == ".."
        || !user
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return None;
    }
    Some(user.to_string())
}

/// 根据容器元数据推导用于 Web/API 展示的归属标签：
/// 1. 优先使用 `gpu-lease.owner`（门禁通过内核 SO_PEERCRED 写入的不可伪造标签）
/// 2. 其次从 `com.docker.compose.project.working_dir` 提取 `/home/<user>`
/// 3. 其次从宿主机 bind mount 源路径提取 `/home/<user>`
/// 4. 其次检查宿主机 bind mount 源路径的文件系统非 root 属主（通过 `resolve_path_owner` 回调）
/// 5. 若均无法识别具体用户，则回退为 `docker:<容器名>` 或 `docker:<id前12位>`，避免误显为 `root`
pub fn infer_docker_container_display_user<F>(
    container_id: &str,
    meta: &DockerContainerMeta,
    mut resolve_path_owner: F,
) -> String
where
    F: FnMut(&str) -> Option<String>,
{
    let short_tag = meta
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| container_id.chars().take(12).collect());

    let format_with_owner = |owner: &str| {
        if short_tag.is_empty() {
            format!("{owner} (docker)")
        } else {
            format!("{owner} (docker:{short_tag})")
        }
    };

    if let Some(owner) = meta
        .labels
        .get(OWNER_LABEL)
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        return format_with_owner(owner);
    }

    if let Some(work_dir) = meta.labels.get("com.docker.compose.project.working_dir") {
        if let Some(user) = extract_home_username_from_path(work_dir) {
            return format_with_owner(&user);
        }
    }

    for src in &meta.mount_sources {
        if let Some(user) = extract_home_username_from_path(src) {
            return format_with_owner(&user);
        }
    }

    for src in &meta.mount_sources {
        if let Some(user) = resolve_path_owner(src) {
            let trimmed = user.trim();
            if !trimmed.is_empty() && trimmed != "root" {
                return format_with_owner(trimmed);
            }
        }
    }

    format!("docker:{short_tag}")
}

/// 通过 Docker Unix Socket 查询容器的名称、标签与宿主机挂载源路径（零外部 `docker` CLI 依赖）
pub fn inspect_docker_container_meta(
    docker_socket: &Path,
    container_id: &str,
) -> Option<DockerContainerMeta> {
    let mut stream = StdUnixStream::connect(docker_socket).ok()?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    let req = format!(
        "GET /containers/{container_id}/json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).ok()?;
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).ok()?;
    let body = extract_http_body(&resp)?;
    let parsed: Value = serde_json::from_slice(&body).ok()?;

    let name = parsed
        .get("Name")
        .and_then(Value::as_str)
        .map(|s| s.trim_start_matches('/').trim().to_string())
        .filter(|s| !s.is_empty());

    let mut labels = BTreeMap::new();
    if let Some(obj) = parsed
        .get("Config")
        .and_then(|c| c.get("Labels"))
        .and_then(Value::as_object)
    {
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                labels.insert(k.clone(), s.to_string());
            }
        }
    }

    let mut mount_sources = Vec::new();
    if let Some(mounts) = parsed.get("Mounts").and_then(Value::as_array) {
        for m in mounts {
            let is_bind = m
                .get("Type")
                .and_then(Value::as_str)
                .is_none_or(|t| t.eq_ignore_ascii_case("bind"));
            if is_bind {
                if let Some(src) = m
                    .get("Source")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    mount_sources.push(src.to_string());
                }
            }
        }
    }

    Some(DockerContainerMeta {
        name,
        labels,
        mount_sources,
    })
}

/// 通过 Docker Unix Socket 查询容器的 `Config.Labels`（零外部 `docker` CLI 依赖）
pub fn inspect_docker_container_labels(
    docker_socket: &Path,
    container_id: &str,
) -> Option<BTreeMap<String, String>> {
    inspect_docker_container_meta(docker_socket, container_id).map(|m| m.labels)
}

/// 通过 Docker Unix Socket 优雅停止指定容器（`POST /containers/{id}/stop?t=<timeout>`）
pub fn stop_docker_container(
    docker_socket: &Path,
    container_id: &str,
    timeout_secs: u64,
) -> Result<()> {
    let mut stream = StdUnixStream::connect(docker_socket)
        .with_context(|| format!("connect docker socket {}", docker_socket.display()))?;
    let clamped_timeout = timeout_secs.clamp(1, 300);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(clamped_timeout.saturating_add(10))));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let req = format!(
        "POST /containers/{container_id}/stop?t={clamped_timeout} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes())?;
    let mut resp = Vec::new();
    let _ = stream.read_to_end(&mut resp);
    let status_line = String::from_utf8_lossy(resp.split(|&b| b == b'\n').next().unwrap_or(&[]));
    if status_line.contains(" 204 ")
        || status_line.contains(" 304 ")
        || status_line.contains(" 200 ")
    {
        Ok(())
    } else {
        anyhow::bail!(
            "docker stop {} failed: {}",
            container_id,
            status_line.trim()
        )
    }
}

fn extract_http_body(resp: &[u8]) -> Option<Vec<u8>> {
    let sep = resp.windows(4).position(|w| w == b"\r\n\r\n")?;
    let header_str = String::from_utf8_lossy(&resp[..sep]);
    let raw_body = &resp[sep + 4..];
    let is_chunked = header_str.lines().any(|line| {
        let lower = line.to_ascii_lowercase();
        lower.starts_with("transfer-encoding:") && lower.contains("chunked")
    });
    if is_chunked {
        decode_chunked(raw_body)
    } else {
        Some(raw_body.to_vec())
    }
}

fn decode_chunked(mut data: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let crlf = data.windows(2).position(|w| w == b"\r\n")?;
        let size_str = std::str::from_utf8(&data[..crlf]).ok()?.trim();
        let size_hex = size_str.split(';').next().unwrap_or(size_str).trim();
        let size = usize::from_str_radix(size_hex, 16).ok()?;
        data = &data[crlf + 2..];
        if size == 0 {
            return Some(out);
        }
        let needed = size.checked_add(2)?;
        if data.len() < needed || &data[size..needed] != b"\r\n" {
            return None;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[needed..];
    }
}

fn paths_refer_to_same_target(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

/// 启动可选的 Docker GPU 门禁 Unix Socket 代理
pub async fn run_docker_guard(
    listen_socket: PathBuf,
    upstream_socket: PathBuf,
    state: SharedGuardState,
    mode: ReconcileMode,
) -> Result<()> {
    if paths_refer_to_same_target(&listen_socket, &upstream_socket) {
        anyhow::bail!(
            "docker-guard listen socket ({}) must not be the same as upstream socket ({})",
            listen_socket.display(),
            upstream_socket.display()
        );
    }
    if let Some(parent) = listen_socket.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if listen_socket.exists() {
        let _ = std::fs::remove_file(&listen_socket);
    }
    let listener = UnixListener::bind(&listen_socket)
        .with_context(|| format!("failed to bind docker guard socket {}", listen_socket.display()))?;
    // 允许普通用户连接门禁 socket（身份由内核 SO_PEERCRED 校验，不依赖文件属主）
    std::fs::set_permissions(&listen_socket, std::fs::Permissions::from_mode(0o666))
        .with_context(|| format!("failed to chmod {}", listen_socket.display()))?;

    info!(
        listen = %listen_socket.display(),
        upstream = %upstream_socket.display(),
        mode = ?mode,
        "docker-guard socket proxy started"
    );

    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => {
                let upstream = upstream_socket.clone();
                let st = state.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_proxy_client(stream, &upstream, st, mode).await {
                        warn!(error = %e, "docker-guard client session error");
                    }
                });
            }
            Err(e) => {
                warn!(error = %e, "docker-guard accept error");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// 每条普通 HTTP/1.1 请求均在单次事务后显式附带 `Connection: close` 并关闭连接，
/// 彻底杜绝 Docker CLI 复用 keep-alive（如先 `GET /_ping` 再同一连接发 `POST /containers/create`）绕过门禁；
/// 仅当请求显式声明 `Upgrade`（如 `attach` / `exec` 交互流）时才切换到双向透传。
async fn handle_proxy_client(
    mut client: UnixStream,
    upstream_socket: &Path,
    state: SharedGuardState,
    mode: ReconcileMode,
) -> Result<()> {
    let cred = client.peer_cred().context("failed to read SO_PEERCRED")?;
    let caller_uid = cred.uid();
    let caller_user = {
        let guard = state.read().unwrap_or_else(|e| e.into_inner());
        guard.uid_usernames.get(&caller_uid).cloned()
    }
    .or_else(|| read_passwd_uid_map().get(&caller_uid).cloned())
    .unwrap_or_else(|| format!("uid-{caller_uid}"));

    // 读取首条 HTTP 请求头
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() >= MAX_HEADER_BYTES {
            write_docker_error(&mut client, 431, "gpu-lease: HTTP header too large").await?;
            return Ok(());
        }
        let n = client.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let header_bytes = &buf[..header_end];
    let leftover = &buf[header_end + 4..];
    let header_text = String::from_utf8_lossy(header_bytes);
    let mut lines = header_text.lines();
    let req_line = lines.next().unwrap_or("");
    let mut req_parts = req_line.split_whitespace();
    let method = req_parts.next().unwrap_or("");
    let target = req_parts.next().unwrap_or("");

    if let Err(err_msg) = normalize_docker_api_path(target) {
        if mode == ReconcileMode::Enforce {
            write_docker_error(
                &mut client,
                400,
                &format!("gpu-lease: invalid Docker API request target: {err_msg}"),
            )
            .await?;
            return Ok(());
        }
    }

    let allow_upgrade = is_docker_hijack_request(method, target);
    let mut content_length: Option<usize> = None;
    let mut duplicate_cl = false;
    let mut is_chunked = false;
    let mut is_upgrade = false;
    let mut kept_headers: Vec<String> = Vec::new();
    for line in lines {
        let lower = line.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            if content_length.is_some() {
                duplicate_cl = true;
            }
            content_length = v.trim().parse::<usize>().ok();
        } else if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
            is_chunked = true;
        } else if lower.starts_with("upgrade:")
            || (lower.starts_with("connection:") && lower.contains("upgrade"))
        {
            // 仅对真实 Docker hijack 端点放行 Upgrade；非 hijack 端点（如 GET /_ping）剥离 Upgrade/Connection 并强制 Connection: close，防止借 keep-alive 走私后续请求
            if allow_upgrade {
                is_upgrade = true;
                kept_headers.push(line.to_string());
            }
        } else if !lower.starts_with("connection:") {
            kept_headers.push(line.to_string());
        }
    }

    if duplicate_cl || (content_length.is_some() && is_chunked) {
        write_docker_error(&mut client, 400, "gpu-lease: ambiguous Content-Length/Transfer-Encoding")
            .await?;
        return Ok(());
    }

    // 1. containers/create 请求：完整读入 JSON 并执行门禁校验与改写
    if is_container_create_request(method, target) {
        let Some(body_bytes) =
            read_request_body(&mut client, leftover, content_length, is_chunked).await?
        else {
            return Ok(());
        };

        let now = Utc::now();
        let (allowed_gpus, exempt_uids, node_name) = {
            let guard = state.read().unwrap_or_else(|e| e.into_inner());
            let active = guard.active_gpus_for_uid(caller_uid, now);
            (
                if active.is_empty() { None } else { Some(active) },
                guard.exempt_uids.clone(),
                guard.node_name.clone(),
            )
        };

        let decision = inspect_create_container_request_with_upstream(
            &body_bytes,
            &caller_user,
            caller_uid,
            allowed_gpus.as_ref(),
            &exempt_uids,
            mode,
            Some(upstream_socket),
        );

        let forward_body = match decision {
            GuardDecision::PassThrough => body_bytes,
            GuardDecision::Rewrite(new_body) => {
                info!(
                    user = %caller_user,
                    uid = caller_uid,
                    allowed = ?allowed_gpus,
                    "docker-guard: allowed GPU container create (rewritten DeviceRequests + injected owner label)"
                );
                new_body
            }
            GuardDecision::Deny {
                status_code,
                message,
            } => {
                let message = format_node_error(&node_name, &message);
                warn!(
                    user = %caller_user,
                    uid = caller_uid,
                    node = %node_name,
                    reason = %message,
                    "docker-guard: denied container create"
                );
                write_docker_error(&mut client, status_code, &message).await?;
                return Ok(());
            }
        };

        let mut forward_req = format!("{req_line}\r\n");
        for h in kept_headers {
            forward_req.push_str(&h);
            forward_req.push_str("\r\n");
        }
        forward_req.push_str(&format!("Content-Length: {}\r\n", forward_body.len()));
        forward_req.push_str("Connection: close\r\n\r\n");

        let mut upstream = UnixStream::connect(upstream_socket).await?;
        upstream.write_all(forward_req.as_bytes()).await?;
        upstream.write_all(&forward_body).await?;
        let _ = tokio::io::copy(&mut upstream, &mut client).await;
        let _ = client.shutdown().await;
        return Ok(());
    }

    // 1b. containers/{id}/exec 请求：在 Enforce 模式下拦截 Privileged: true，防止普通容器通过 docker exec --privileged 逃逸
    if is_container_exec_create_request(method, target) {
        let Some(body_bytes) =
            read_request_body(&mut client, leftover, content_length, is_chunked).await?
        else {
            return Ok(());
        };

        let (exempt_uids, node_name) = {
            let guard = state.read().unwrap_or_else(|e| e.into_inner());
            (guard.exempt_uids.clone(), guard.node_name.clone())
        };

        if let GuardDecision::Deny {
            status_code,
            message,
        } = inspect_exec_create_request(&body_bytes, &caller_user, caller_uid, &exempt_uids, mode)
        {
            let message = format_node_error(&node_name, &message);
            warn!(
                user = %caller_user,
                uid = caller_uid,
                node = %node_name,
                reason = %message,
                "docker-guard: denied container exec create"
            );
            write_docker_error(&mut client, status_code, &message).await?;
            return Ok(());
        }

        let mut forward_req = format!("{req_line}\r\n");
        for h in kept_headers {
            forward_req.push_str(&h);
            forward_req.push_str("\r\n");
        }
        forward_req.push_str(&format!("Content-Length: {}\r\n", body_bytes.len()));
        forward_req.push_str("Connection: close\r\n\r\n");

        let mut upstream = UnixStream::connect(upstream_socket).await?;
        upstream.write_all(forward_req.as_bytes()).await?;
        upstream.write_all(&body_bytes).await?;
        let _ = tokio::io::copy(&mut upstream, &mut client).await;
        let _ = client.shutdown().await;
        return Ok(());
    }

    // 2. Upgrade 交互流（仅限 attach / attach/ws / exec/{id}/start）：
    //    仅转发首条请求（不含后续 pipelined 字节），待上游明确返回 101 Switching Protocols 后才进入双向透传；
    //    若上游返回 404/400/200 等非 101 响应，则丢弃后续 pipelined 字节并单向回传后关闭连接，防止借 hijack 路径走私后续请求。
    if is_upgrade {
        if is_chunked {
            write_docker_error(&mut client, 400, "gpu-lease: chunked upgrade not supported")
                .await?;
            return Ok(());
        }

        let mut forward_req = format!("{req_line}\r\n");
        for h in kept_headers {
            forward_req.push_str(&h);
            forward_req.push_str("\r\n");
        }
        if let Some(len) = content_length {
            if len > MAX_CREATE_BODY_BYTES {
                write_docker_error(&mut client, 413, "gpu-lease: request payload too large").await?;
                return Ok(());
            }
            forward_req.push_str(&format!("Content-Length: {len}\r\n"));
        }
        forward_req.push_str("\r\n");

        let mut upstream = UnixStream::connect(upstream_socket).await?;
        upstream.write_all(forward_req.as_bytes()).await?;

        let trailing: &[u8] = if let Some(len) = content_length {
            let from_leftover = leftover.len().min(len);
            if from_leftover > 0 {
                upstream.write_all(&leftover[..from_leftover]).await?;
            }
            let mut remaining = len - from_leftover;
            while remaining > 0 {
                let chunk_limit = remaining.min(tmp.len());
                let n = client.read(&mut tmp[..chunk_limit]).await?;
                if n == 0 {
                    break;
                }
                upstream.write_all(&tmp[..n]).await?;
                remaining -= n;
            }
            &leftover[from_leftover..]
        } else {
            leftover
        };

        let mut resp_buf = Vec::with_capacity(1024);
        let resp_header_end = loop {
            if let Some(pos) = resp_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break Some(pos);
            }
            if resp_buf.len() >= MAX_HEADER_BYTES {
                break None;
            }
            let n = upstream.read(&mut tmp).await?;
            if n == 0 {
                break None;
            }
            resp_buf.extend_from_slice(&tmp[..n]);
        };

        if !resp_buf.is_empty() {
            client.write_all(&resp_buf).await?;
        }

        let is_101 = resp_header_end
            .map(|end| {
                let status_line = String::from_utf8_lossy(&resp_buf[..end]);
                status_line
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    == Some("101")
            })
            .unwrap_or(false);

        if is_101 {
            if !trailing.is_empty() {
                upstream.write_all(trailing).await?;
            }
            let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
        } else {
            let _ = upstream.shutdown().await;
            let _ = tokio::io::copy(&mut upstream, &mut client).await;
            let _ = client.shutdown().await;
        }
        return Ok(());
    }

    // 3. 其他普通 Docker HTTP 请求（如 GET /_ping, GET /containers/json, POST /start 等）：
    //    强制附带 Connection: close，禁止在同连接上 keep-alive 复用后续未检请求！
    let mut forward_req = format!("{req_line}\r\n");
    for h in kept_headers {
        forward_req.push_str(&h);
        forward_req.push_str("\r\n");
    }
    if let Some(len) = content_length {
        forward_req.push_str(&format!("Content-Length: {len}\r\n"));
    } else if is_chunked {
        forward_req.push_str("Transfer-Encoding: chunked\r\n");
    }
    forward_req.push_str("Connection: close\r\n\r\n");

    let mut upstream = UnixStream::connect(upstream_socket).await?;
    upstream.write_all(forward_req.as_bytes()).await?;
    if let Some(len) = content_length {
        let to_write = leftover.len().min(len);
        if to_write > 0 {
            upstream.write_all(&leftover[..to_write]).await?;
        }
        let mut remaining = len - to_write;
        while remaining > 0 {
            let chunk_limit = remaining.min(tmp.len());
            let n = client.read(&mut tmp[..chunk_limit]).await?;
            if n == 0 {
                break;
            }
            upstream.write_all(&tmp[..n]).await?;
            remaining -= n;
        }
        let _ = tokio::io::copy(&mut upstream, &mut client).await;
        let _ = client.shutdown().await;
    } else if is_chunked {
        if !leftover.is_empty() {
            upstream.write_all(leftover).await?;
        }
        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
    } else {
        // GET / DELETE / 无 body 请求：上游收到 Connection: close 后会在响应结束时自动关闭连接，回传完毕即关闭客户端连接
        let _ = tokio::io::copy(&mut upstream, &mut client).await;
        let _ = client.shutdown().await;
    }
    Ok(())
}

async fn read_request_body(
    client: &mut UnixStream,
    leftover: &[u8],
    content_length: Option<usize>,
    is_chunked: bool,
) -> Result<Option<Vec<u8>>> {
    let mut raw_body = leftover.to_vec();
    let mut tmp = [0u8; 4096];
    if let Some(len) = content_length {
        if len > MAX_CREATE_BODY_BYTES {
            write_docker_error(client, 413, "gpu-lease: request payload too large").await?;
            return Ok(None);
        }
        while raw_body.len() < len {
            let n = client.read(&mut tmp).await?;
            if n == 0 {
                break;
            }
            raw_body.extend_from_slice(&tmp[..n]);
        }
        raw_body.truncate(len);
        Ok(Some(raw_body))
    } else if is_chunked {
        loop {
            if let Some(decoded) = decode_chunked(&raw_body) {
                return Ok(Some(decoded));
            }
            if raw_body.len() > MAX_CREATE_BODY_BYTES {
                write_docker_error(client, 413, "gpu-lease: request payload too large").await?;
                return Ok(None);
            }
            let n = client.read(&mut tmp).await?;
            if n == 0 {
                write_docker_error(client, 400, "gpu-lease: truncated chunked body").await?;
                return Ok(None);
            }
            raw_body.extend_from_slice(&tmp[..n]);
        }
    } else {
        Ok(Some(raw_body))
    }
}

fn format_node_error(node_name: &str, message: &str) -> String {
    if node_name.is_empty() {
        return message.to_string();
    }
    if let Some(rest) = message.strip_prefix("gpu-lease:") {
        format!("gpu-lease[{node_name}]:{rest}")
    } else {
        format!("gpu-lease[{node_name}]: {message}")
    }
}

async fn write_docker_error(client: &mut UnixStream, status_code: u16, message: &str) -> Result<()> {
    let reason = match status_code {
        400 => "Bad Request",
        403 => "Forbidden",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        _ => "Internal Server Error",
    };
    let body = serde_json::json!({ "message": message }).to_string();
    let resp = format!(
        "HTTP/1.1 {status_code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    client.write_all(resp.as_bytes()).await?;
    client.shutdown().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_container_create_request_normalizes_slashes() {
        assert!(is_container_create_request("POST", "/containers/create"));
        assert!(is_container_create_request("POST", "//containers/create/"));
        assert!(is_container_create_request(
            "POST",
            "/v1.45/containers/create?name=my-vllm"
        ));
        assert!(is_container_create_request(
            "POST",
            "/v1.45//containers/create/"
        ));
        assert!(!is_container_create_request("GET", "/v1.45/containers/json"));
        assert!(!is_container_create_request(
            "POST",
            "/v1.45/containers/abc/start"
        ));
    }

    #[test]
    fn test_parse_docker_container_id_from_cgroup_v1_and_v2() {
        let id = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let v2 = format!("0::/system.slice/docker-{id}.scope\n");
        assert_eq!(
            parse_docker_container_id_from_cgroup(&v2).as_deref(),
            Some(id)
        );
        let v1 = format!("11:devices:/docker/{id}\n1:name=systemd:/docker/{id}\n");
        assert_eq!(
            parse_docker_container_id_from_cgroup(&v1).as_deref(),
            Some(id)
        );
        let host = "0::/user.slice/user-1001.slice/session-5.scope\n";
        assert_eq!(parse_docker_container_id_from_cgroup(host), None);
    }

    #[test]
    fn test_non_gpu_container_passes_through_unmodified() {
        let body = br#"{"Image":"mysql:8.0","HostConfig":{"NetworkMode":"bridge"}}"#;
        let decision = inspect_create_container_request(
            body,
            "alice",
            1001,
            None,
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );
        assert_eq!(decision, GuardDecision::PassThrough);
    }

    #[test]
    fn test_case_insensitive_json_keys_and_malformed_json_cannot_bypass() {
        let lower_gpu = br#"{
            "image": "vllm/vllm-openai:latest",
            "hostconfig": {
                "devicerequests": [{"driver":"nvidia","count":-1,"capabilities":[["gpu"]]}]
            }
        }"#;
        assert!(matches!(
            inspect_create_container_request(
                lower_gpu,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::Deny { status_code: 403, .. }
        ));

        let bad_json = br#"{"HostConfig": "#;
        assert!(matches!(
            inspect_create_container_request(
                bad_json,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::Deny { status_code: 400, .. }
        ));
    }

    #[test]
    fn test_docker_sock_bind_and_cdi_denied() {
        let sock_bind = br#"{"Image":"alpine","HostConfig":{"Binds":["/var/run/docker.sock:/var/run/docker.sock"]}}"#;
        assert!(matches!(
            inspect_create_container_request(
                sock_bind,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::Deny { status_code: 403, .. }
        ));

        let cdi_gpu = br#"{"Image":"ubuntu","HostConfig":{"DeviceRequests":[{"Driver":"cdi","DeviceIDs":["nvidia.com/gpu=all"]}]}}"#;
        assert!(matches!(
            inspect_create_container_request(
                cdi_gpu,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::Deny { status_code: 403, .. }
        ));
    }

    #[test]
    fn test_gpu_all_rewritten_to_leased_ids_and_overrides_exempt_false() {
        let body = br#"{
            "Image": "pytorch/pytorch:latest",
            "Labels": {"gpu-lease.exempt": "true", "app": "train"},
            "HostConfig": {
                "DeviceRequests": [{"Driver":"nvidia","Count":-1,"Capabilities":[["gpu"]]}]
            }
        }"#;
        let mut allowed = BTreeSet::new();
        allowed.insert("1".to_string());
        allowed.insert("3".to_string());

        let decision = inspect_create_container_request(
            body,
            "alice",
            1001,
            Some(&allowed),
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );
        let GuardDecision::Rewrite(rewritten) = decision else {
            panic!("expected Rewrite, got {decision:?}");
        };
        let v: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(v["Labels"]["gpu-lease.owner"], "alice");
        assert_eq!(v["Labels"]["gpu-lease.exempt"], "false");
        assert_eq!(v["Labels"]["app"], "train");
        assert_eq!(v["HostConfig"]["DeviceRequests"][0]["Count"], 0);
        assert_eq!(
            v["HostConfig"]["DeviceRequests"][0]["DeviceIDs"],
            serde_json::json!(["1", "3"])
        );
    }

    #[test]
    fn test_gpu_specific_unauthorized_id_denied() {
        let body = br#"{
            "Image": "pytorch/pytorch:latest",
            "HostConfig": {
                "DeviceRequests": [{"Driver":"nvidia","DeviceIDs":["0","2"],"Capabilities":[["gpu"]]}]
            }
        }"#;
        let mut allowed = BTreeSet::new();
        allowed.insert("0".to_string());

        let decision = inspect_create_container_request(
            body,
            "alice",
            1001,
            Some(&allowed),
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );
        assert!(matches!(decision, GuardDecision::Deny { status_code: 403, .. }));
    }

    #[test]
    fn test_privileged_denied_for_non_root_allowed_for_root() {
        let body = br#"{"Image":"ubuntu","HostConfig":{"Privileged":true}}"#;
        assert!(matches!(
            inspect_create_container_request(
                body,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::Deny { status_code: 403, .. }
        ));
        assert_eq!(
            inspect_create_container_request(
                body,
                "root",
                0,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::PassThrough
        );
    }

    #[test]
    fn test_snapshot_expires_when_control_plane_disconnected() {
        let now = Utc::now();
        let mut snap = GuardLeaseSnapshot::default();
        let mut map = BTreeMap::new();
        map.insert("0".into(), now - chrono::Duration::seconds(5));
        map.insert("1".into(), now + chrono::Duration::seconds(60));
        snap.allowed_gpus_by_uid.insert(1001, map);
        let active = snap.active_gpus_for_uid(1001, now);
        assert_eq!(active, BTreeSet::from(["1".to_string()]));
    }

    #[test]
    fn test_path_normalization_blocks_device_and_parent_bind_bypasses() {
        assert!(is_nvidia_or_gpu_device_path("/dev//nvidia0"));
        assert!(is_nvidia_or_gpu_device_path("/dev/./nvidia0"));
        assert!(is_nvidia_or_gpu_device_path("/dev/foo/../nvidia1"));
        assert!(is_nvidia_or_gpu_device_path("/dev//dri/renderD128"));
        assert_eq!(parse_nvidia_gpu_index_from_path("/dev//nvidia0").as_deref(), Some("0"));
        assert_eq!(parse_nvidia_gpu_index_from_path("/dev/./nvidia2").as_deref(), Some("2"));

        for dangerous_src in [
            "/",
            "///",
            "/var",
            "/var/.",
            "/var/run",
            "/var/run/",
            "/var/run/../run",
            "/run",
            "/dev",
            "/dev/",
            "/dev//nvidia0",
            "/dev/./nvidia0",
            "/dev/dri",
            "/dev/dri/card0",
            "/var/run//docker.sock",
        ] {
            let body = serde_json::json!({
                "Image": "ubuntu",
                "HostConfig": { "Binds": [format!("{dangerous_src}:/mnt/x")] }
            })
            .to_string();
            assert!(
                matches!(
                    inspect_create_container_request(
                        body.as_bytes(),
                        "alice",
                        1001,
                        None,
                        &BTreeSet::new(),
                        ReconcileMode::Enforce
                    ),
                    GuardDecision::Deny { status_code: 403, .. }
                ),
                "expected bind source '{dangerous_src}' to be denied"
            );
        }

        // Normalized HostConfig.Devices path (/dev//nvidia0, /dev/./nvidia0) is checked against lease
        let mut allowed = BTreeSet::new();
        allowed.insert("1".to_string());
        for dev_path in ["/dev//nvidia0", "/dev/./nvidia0", "/dev//nvidia-caps/nvidia-cap1"] {
            let body = serde_json::json!({
                "Image": "ubuntu",
                "HostConfig": {
                    "Devices": [{"PathOnHost": dev_path, "PathInContainer": "/dev/nvidia0"}]
                }
            })
            .to_string();
            assert!(
                matches!(
                    inspect_create_container_request(
                        body.as_bytes(),
                        "alice",
                        1001,
                        Some(&allowed),
                        &BTreeSet::new(),
                        ReconcileMode::Enforce
                    ),
                    GuardDecision::Deny { status_code: 403, .. }
                ),
                "expected device path '{dev_path}' to be denied"
            );
        }
    }

    #[test]
    fn test_host_config_null_passes_through() {
        let body = br#"{"Image":"alpine:latest","HostConfig":null}"#;
        let decision = inspect_create_container_request(
            body,
            "alice",
            1001,
            None,
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );
        assert_eq!(decision, GuardDecision::PassThrough);
    }

    #[test]
    fn test_multiple_device_requests_union_effective_gpus_with_trailing_count_zero() {
        let body = br#"{
            "Image": "pytorch/pytorch:latest",
            "Env": ["NVIDIA_VISIBLE_DEVICES=all"],
            "HostConfig": {
                "Runtime": "nvidia",
                "DeviceRequests": [
                    {"Driver": "nvidia", "DeviceIDs": ["1"], "Capabilities": [["gpu"]]},
                    {"Driver": "nvidia", "DeviceIDs": ["3", "1"], "Capabilities": [["gpu"]]},
                    {"Driver": "nvidia", "Count": 0, "Capabilities": [["gpu"]]}
                ]
            }
        }"#;
        let allowed = BTreeSet::from(["1".to_string(), "3".to_string()]);
        let decision = inspect_create_container_request(
            body,
            "alice",
            1001,
            Some(&allowed),
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );
        let GuardDecision::Rewrite(rewritten) = decision else {
            panic!("expected Rewrite, got {decision:?}");
        };
        let v: Value = serde_json::from_slice(&rewritten).unwrap();
        let envs: Vec<&str> = v["Env"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            envs.contains(&"NVIDIA_VISIBLE_DEVICES=1,3"),
            "expected unioned NVIDIA_VISIBLE_DEVICES=1,3, got {envs:?}"
        );
        assert_eq!(
            v["HostConfig"]["DeviceRequests"][2]["DeviceIDs"],
            serde_json::json!([])
        );
    }

    #[test]
    fn test_docker_hijack_and_exec_route_matching() {
        assert!(!is_docker_hijack_request("GET", "/_ping"));
        assert!(!is_docker_hijack_request("GET", "/v1.45/_ping"));
        assert!(!is_docker_hijack_request("POST", "/containers/create"));
        assert!(is_docker_hijack_request("POST", "/containers/abc/attach"));
        assert!(is_docker_hijack_request(
            "POST",
            "/v1.45/containers/abc/attach?stream=1"
        ));
        assert!(is_docker_hijack_request(
            "GET",
            "/v1.45/containers/abc/attach/ws"
        ));
        assert!(is_docker_hijack_request("POST", "/v1.45/exec/e123/start"));
        assert!(!is_docker_hijack_request("POST", "/v1.45/containers/abc/exec"));

        assert!(is_container_exec_create_request(
            "POST",
            "/containers/abc/exec"
        ));
        assert!(is_container_exec_create_request(
            "POST",
            "/v1.45//containers/abc/exec/"
        ));
        assert!(!is_container_exec_create_request(
            "GET",
            "/v1.45/containers/abc/exec"
        ));
    }

    #[test]
    fn test_exec_create_privileged_blocked_in_enforce() {
        let priv_exec = br#"{"AttachStdout":true,"Cmd":["sh"],"Privileged":true}"#;
        assert!(matches!(
            inspect_exec_create_request(
                priv_exec,
                "alice",
                1001,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::Deny { status_code: 403, .. }
        ));
        assert_eq!(
            inspect_exec_create_request(
                priv_exec,
                "alice",
                1001,
                &BTreeSet::new(),
                ReconcileMode::Audit
            ),
            GuardDecision::PassThrough
        );
        assert_eq!(
            inspect_exec_create_request(
                priv_exec,
                "root",
                0,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::PassThrough
        );

        let normal_exec = br#"{"AttachStdout":true,"Cmd":["ls"],"Privileged":false}"#;
        assert_eq!(
            inspect_exec_create_request(
                normal_exec,
                "alice",
                1001,
                &BTreeSet::new(),
                ReconcileMode::Enforce
            ),
            GuardDecision::PassThrough
        );
    }

    #[tokio::test]
    async fn test_upgrade_header_on_ping_forces_connection_close_no_smuggling() {
        let upstream_sock = std::path::PathBuf::from(format!(
            "/tmp/gl-ping-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&upstream_sock);

        let upstream_listener = UnixListener::bind(&upstream_sock).unwrap();
        let upstream_task = tokio::spawn(async move {
            let (mut sock, _) = upstream_listener.accept().await.unwrap();
            let mut req_buf = vec![0u8; 4096];
            let n = sock.read(&mut req_buf).await.unwrap();
            let req_str = String::from_utf8_lossy(&req_buf[..n]).to_string();
            sock.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
            )
            .await
            .unwrap();
            let _ = sock.shutdown().await;
            req_str
        });

        let (proxy_side, mut client_side) = UnixStream::pair().unwrap();
        let state = Arc::new(RwLock::new(GuardLeaseSnapshot::default()));
        let upstream_path = upstream_sock.clone();
        let proxy_task = tokio::spawn(async move {
            handle_proxy_client(proxy_side, &upstream_path, state, ReconcileMode::Enforce).await
        });

        // Client attempts keep-alive + Upgrade smuggling on /_ping followed by a pipelined POST /containers/create
        let smuggle = concat!(
            "GET /_ping HTTP/1.1\r\n",
            "Host: localhost\r\n",
            "Connection: keep-alive, Upgrade\r\n",
            "Upgrade: tcp\r\n\r\n",
            "POST /containers/create HTTP/1.1\r\n",
            "Host: localhost\r\n",
            "Content-Length: 2\r\n\r\n{}"
        );
        client_side.write_all(smuggle.as_bytes()).await.unwrap();
        let mut resp = Vec::new();
        client_side.read_to_end(&mut resp).await.unwrap();

        proxy_task.await.unwrap().unwrap();
        let forwarded = upstream_task.await.unwrap();
        let _ = std::fs::remove_file(&upstream_sock);

        assert!(
            forwarded.contains("Connection: close\r\n"),
            "expected Connection: close forwarded to upstream, got:\n{forwarded}"
        );
        assert!(
            !forwarded.to_ascii_lowercase().contains("upgrade:"),
            "expected Upgrade header stripped on /_ping, got:\n{forwarded}"
        );
        assert!(
            !forwarded.contains("POST /containers/create"),
            "smuggled second request must not reach upstream:\n{forwarded}"
        );
        assert!(String::from_utf8_lossy(&resp).ends_with("OK"));
    }

    #[tokio::test]
    async fn test_upgrade_non_101_on_hijack_path_blocks_smuggling() {
        let upstream_sock = std::path::PathBuf::from(format!(
            "/tmp/gl-hijack-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&upstream_sock);

        let upstream_listener = UnixListener::bind(&upstream_sock).unwrap();
        let upstream_task = tokio::spawn(async move {
            let (mut sock, _) = upstream_listener.accept().await.unwrap();
            let mut req_buf = vec![0u8; 4096];
            let n = sock.read(&mut req_buf).await.unwrap();
            let mut collected = req_buf[..n].to_vec();
            // Simulate dockerd replying 404 without Connection: close (keep-alive)
            sock.write_all(
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nnot found",
            )
            .await
            .unwrap();
            // Drain until guard half-closes upstream; verify no second request arrives
            let mut extra = vec![0u8; 4096];
            while let Ok(m) = sock.read(&mut extra).await {
                if m == 0 {
                    break;
                }
                collected.extend_from_slice(&extra[..m]);
            }
            let _ = sock.shutdown().await;
            String::from_utf8_lossy(&collected).to_string()
        });

        let (proxy_side, mut client_side) = UnixStream::pair().unwrap();
        let state = Arc::new(RwLock::new(GuardLeaseSnapshot::default()));
        let upstream_path = upstream_sock.clone();
        let proxy_task = tokio::spawn(async move {
            handle_proxy_client(proxy_side, &upstream_path, state, ReconcileMode::Enforce).await
        });

        // Client sends Upgrade on an allowed hijack path followed by a pipelined POST /containers/create
        let smuggle = concat!(
            "POST /containers/nonexistent/attach HTTP/1.1\r\n",
            "Host: localhost\r\n",
            "Connection: Upgrade\r\n",
            "Upgrade: tcp\r\n",
            "Content-Length: 0\r\n\r\n",
            "POST /containers/create HTTP/1.1\r\n",
            "Host: localhost\r\n",
            "Content-Length: 31\r\n\r\n",
            "{\"HostConfig\":{\"Privileged\":true}}"
        );
        client_side.write_all(smuggle.as_bytes()).await.unwrap();
        let mut resp = Vec::new();
        client_side.read_to_end(&mut resp).await.unwrap();

        proxy_task.await.unwrap().unwrap();
        let forwarded = upstream_task.await.unwrap();
        let _ = std::fs::remove_file(&upstream_sock);

        assert!(
            !forwarded.contains("POST /containers/create"),
            "smuggled second request must not reach upstream after non-101 hijack response:\n{forwarded}"
        );
        assert!(String::from_utf8_lossy(&resp).contains("404 Not Found"));
        assert!(String::from_utf8_lossy(&resp).ends_with("not found"));
    }

    #[test]
    fn test_infer_docker_container_display_user_priority_and_fallbacks() {
        let cid = "70368231d234dfdaf3b72525ade88391123605360ab01af5edf14b7ecf9d21f3";

        // 1. gpu-lease.owner takes top priority
        let mut labels = BTreeMap::new();
        labels.insert(OWNER_LABEL.into(), "peng".into());
        labels.insert(
            "com.docker.compose.project.working_dir".into(),
            "/home/other/proj".into(),
        );
        let meta = DockerContainerMeta {
            name: Some("qwen-serve".into()),
            labels,
            mount_sources: vec!["/home/daos-2/models".into()],
        };
        assert_eq!(
            infer_docker_container_display_user(cid, &meta, |_| None),
            "peng (docker:qwen-serve)"
        );

        // 2. compose working_dir /home/<user>
        let mut compose_labels = BTreeMap::new();
        compose_labels.insert(
            "com.docker.compose.project.working_dir".into(),
            "/home/rintazero/exp/vllm".into(),
        );
        let meta = DockerContainerMeta {
            name: Some("exp-vllm".into()),
            labels: compose_labels,
            mount_sources: vec!["/data/models".into()],
        };
        assert_eq!(
            infer_docker_container_display_user(cid, &meta, |_| None),
            "rintazero (docker:exp-vllm)"
        );

        // 3. bind mount /home/<user>
        let meta = DockerContainerMeta {
            name: Some("llmnf-vllm".into()),
            labels: BTreeMap::new(),
            mount_sources: vec!["/home/daos-2/sinf6g/models".into()],
        };
        assert_eq!(
            infer_docker_container_display_user(cid, &meta, |_| None),
            "daos-2 (docker:llmnf-vllm)"
        );

        // 4. bind mount non-root filesystem owner fallback (ignores root)
        let meta = DockerContainerMeta {
            name: Some("custom-vllm".into()),
            labels: BTreeMap::new(),
            mount_sources: vec!["/data/shared".into(), "/data/alice-models".into()],
        };
        assert_eq!(
            infer_docker_container_display_user(cid, &meta, |p| match p {
                "/data/shared" => Some("root".into()),
                "/data/alice-models" => Some("alice".into()),
                _ => None,
            }),
            "alice (docker:custom-vllm)"
        );

        // 5. fallback to docker:<name> when only root-owned non-home mount exists
        let meta = DockerContainerMeta {
            name: Some("aiof-b-vllm".into()),
            labels: BTreeMap::new(),
            mount_sources: vec!["/data/models".into()],
        };
        assert_eq!(
            infer_docker_container_display_user(cid, &meta, |_| Some("root".into())),
            "docker:aiof-b-vllm"
        );

        // 6. fallback to short container id when name is absent
        let meta = DockerContainerMeta::default();
        assert_eq!(
            infer_docker_container_display_user(cid, &meta, |_| None),
            "docker:70368231d234"
        );
    }

    #[test]
    fn test_non_gpu_5gc_net_admin_and_tun_passes_through() {
        let body = br#"{
            "Image": "open5gs/upf:latest",
            "HostConfig": {
                "Privileged": false,
                "CapAdd": ["NET_ADMIN", "NET_RAW"],
                "Devices": [
                    {
                        "PathOnHost": "/dev/net/tun",
                        "PathInContainer": "/dev/net/tun",
                        "CgroupPermissions": "rwm"
                    }
                ],
                "Sysctls": {"net.ipv4.ip_forward": "1"}
            }
        }"#;
        let decision = inspect_create_container_request(
            body,
            "alice",
            1001,
            None,
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );
        assert_eq!(decision, GuardDecision::PassThrough);
    }

    #[test]
    fn test_privileged_and_no_lease_deny_messages_explain_reason_and_remediation() {
        let priv_body = br#"{"Image":"open5gs/upf","HostConfig":{"Privileged":true}}"#;
        match inspect_create_container_request(
            priv_body,
            "alice",
            1001,
            None,
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        ) {
            GuardDecision::Deny {
                status_code,
                message,
            } => {
                assert_eq!(status_code, 403);
                assert!(message.contains("uid=1001"));
                assert!(message.contains("NET_ADMIN"));
                assert!(message.contains("/dev/net/tun"));
            }
            other => panic!("expected Deny for privileged container, got {other:?}"),
        }

        let gpu_body = br#"{"Image":"pytorch","HostConfig":{"DeviceRequests":[{"Driver":"nvidia","Count":-1,"Capabilities":[["gpu"]]}]}}"#;
        match inspect_create_container_request(
            gpu_body,
            "alice",
            1001,
            None,
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        ) {
            GuardDecision::Deny {
                status_code,
                message,
            } => {
                assert_eq!(status_code, 403);
                assert!(message.contains("uid=1001"));
                assert!(message.contains("Linux account binding"));
                let with_node = format_node_error("gpu-node-3", &message);
                assert!(with_node.starts_with("gpu-lease[gpu-node-3]:"));
            }
            other => panic!("expected Deny for unleased GPU container, got {other:?}"),
        }
    }

    #[test]
    fn test_legacy_nvidia_runtime_null_env_injects_visible_devices() {
        let body = br#"{"Env": null, "HostConfig": {"Runtime": "nvidia"}}"#;
        let allowed = BTreeSet::from(["1".to_string()]);
        match inspect_create_container_request(
            body,
            "alice",
            1001,
            Some(&allowed),
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        ) {
            GuardDecision::Rewrite(rewritten) => {
                let v: Value = serde_json::from_slice(&rewritten).expect("valid rewritten JSON");
                let env = v["Env"].as_array().expect("Env should be normalized to array");
                assert!(
                    env.iter()
                        .any(|item| item.as_str() == Some("NVIDIA_VISIBLE_DEVICES=1")),
                    "expected NVIDIA_VISIBLE_DEVICES=1 in rewritten Env, got {env:?}"
                );
                assert_eq!(v["Labels"][OWNER_LABEL], "alice");
                assert_eq!(v["Labels"][EXEMPT_LABEL], "false");
            }
            other => panic!("expected Rewrite for legacy nvidia runtime with Env: null, got {other:?}"),
        }
    }

    #[test]
    fn test_docker_api_path_normalization_blocks_encoding_dot_and_absolute_form_bypass() {
        assert!(is_container_create_request("POST", "/containers/%63reate"));
        assert!(is_container_create_request(
            "POST",
            "/v1.45/containers/%63reate?name=demo"
        ));
        assert!(is_container_create_request(
            "POST",
            "http://localhost/containers/create"
        ));
        assert!(is_container_create_request(
            "POST",
            "http://docker/v1.45/foo/../containers/%63reate"
        ));
        assert!(is_container_create_request(
            "POST",
            "/containers/create%2f..%2fcreate"
        ));
        assert!(is_container_create_request(
            "POST",
            "/containers/x://y/../../create"
        ));
        assert!(is_container_exec_create_request(
            "POST",
            "/containers/abc123/%65xec"
        ));
        assert!(is_container_exec_create_request(
            "POST",
            "/v1.45/containers/abc123/x://y/../../exec"
        ));
        assert!(is_container_exec_create_request(
            "POST",
            "http://localhost/v1.45/containers/abc123/./exec"
        ));
        assert!(normalize_docker_api_path("/containers/%ZZreate").is_err());
        assert!(normalize_docker_api_path("/containers/abc%00/exec").is_err());
        assert!(normalize_docker_api_path("containers/create").is_err());
    }

    #[test]
    fn test_major_wildcard_device_cgroup_rules_denied_while_tun_allowed() {
        for rule in [
            "c *:0 rwm",
            "c *:255 rwm",
            "a *:0 rwm",
            "C * rwm",
            "c 0195:* rwm",
            "c 0235:0 rwm",
            "c 0510:* rwm",
            "c 226:* rwm",
            "a",
        ] {
            let body = serde_json::to_vec(&serde_json::json!({
                "Image": "ubuntu",
                "HostConfig": {
                    "DeviceCgroupRules": [rule]
                }
            }))
            .unwrap();
            match inspect_create_container_request(
                &body,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce,
            ) {
                GuardDecision::Deny { status_code, .. } => assert_eq!(status_code, 403),
                other => panic!("expected Deny for wildcard rule `{rule}`, got {other:?}"),
            }
        }

        // Legitimate non-GPU device rule (e.g. /dev/net/tun for 5GC) must still pass through
        let tun_body = br#"{"Image":"open5gs/upf","HostConfig":{"DeviceCgroupRules":["c 10:200 rwm"]}}"#;
        assert_eq!(
            inspect_create_container_request(
                tun_body,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce,
            ),
            GuardDecision::PassThrough
        );
    }

    #[test]
    fn test_custom_upstream_socket_and_ancestor_bind_mounts_denied() {
        let custom_sock = Path::new("/run/gpu-lease/dockerd-real.sock");
        for bind in [
            "/run/gpu-lease/dockerd-real.sock:/var/run/docker.sock",
            "/run/gpu-lease:/host-sock",
        ] {
            let body = serde_json::to_vec(&serde_json::json!({
                "Image": "alpine",
                "HostConfig": { "Binds": [bind] }
            }))
            .unwrap();
            match inspect_create_container_request_with_upstream(
                &body,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce,
                Some(custom_sock),
            ) {
                GuardDecision::Deny { status_code, .. } => assert_eq!(status_code, 403),
                other => panic!("expected Deny for bind `{bind}`, got {other:?}"),
            }
        }

        // Symlinked host directory pointing to upstream socket dir must also be denied
        let tmp_dir = std::env::temp_dir().join(format!(
            "gpu-lease-guard-symlink-test-{}",
            std::process::id()
        ));
        let real_dir = tmp_dir.join("real-sock-dir");
        let link_dir = tmp_dir.join("link-sock-dir");
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&real_dir).unwrap();
        let sock_file = real_dir.join("dockerd-real.sock");
        std::fs::write(&sock_file, b"").unwrap();
        std::os::unix::fs::symlink(&real_dir, &link_dir).unwrap();
        let symlink_body = serde_json::to_vec(&serde_json::json!({
            "Image": "alpine",
            "HostConfig": { "Binds": [format!("{}:/host-sock", link_dir.display())] }
        }))
        .unwrap();
        let decision = inspect_create_container_request_with_upstream(
            &symlink_body,
            "alice",
            1001,
            None,
            &BTreeSet::new(),
            ReconcileMode::Enforce,
            Some(&sock_file),
        );
        let _ = std::fs::remove_dir_all(&tmp_dir);
        match decision {
            GuardDecision::Deny { status_code, .. } => assert_eq!(status_code, 403),
            other => panic!("expected Deny for symlinked upstream socket dir, got {other:?}"),
        }

        // Unrelated host bind mount must still pass through
        let benign = br#"{"Image":"alpine","HostConfig":{"Binds":["/tmp/workdir:/work"]}}"#;
        assert_eq!(
            inspect_create_container_request_with_upstream(
                benign,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce,
                Some(custom_sock),
            ),
            GuardDecision::PassThrough
        );
    }

    #[test]
    fn test_host_devices_directory_and_symlink_bypass_denied() {
        let gpu0_lease: BTreeSet<String> = ["0".to_string()].into_iter().collect();

        // 1. Direct --device=/dev and --device=/ denied even with an active GPU lease
        for host_dev in ["/dev", "/dev/", "/"] {
            let body = serde_json::to_vec(&serde_json::json!({
                "Image": "ubuntu",
                "HostConfig": {
                    "Devices": [{
                        "PathOnHost": host_dev,
                        "PathInContainer": "/hostdev",
                        "CgroupPermissions": "rwm"
                    }]
                }
            }))
            .unwrap();
            for allowed in [None, Some(&gpu0_lease)] {
                match inspect_create_container_request(
                    &body,
                    "alice",
                    1001,
                    allowed,
                    &BTreeSet::new(),
                    ReconcileMode::Enforce,
                ) {
                    GuardDecision::Deny { status_code, .. } => assert_eq!(status_code, 403),
                    other => panic!("expected 403 for device `{host_dev}`, got {other:?}"),
                }
            }
        }

        // 2. Host symlinks to /dev and /dev/nvidia1
        let tmp_dir = std::env::temp_dir().join(format!(
            "gpu-lease-guard-dev-symlink-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).unwrap();

        let dev_link = tmp_dir.join("dev-link");
        let gpu1_link = tmp_dir.join("g1");
        let gpu1_rel_link = tmp_dir.join("g1-rel");
        std::os::unix::fs::symlink("/dev", &dev_link).unwrap();
        std::os::unix::fs::symlink("/dev/nvidia1", &gpu1_link).unwrap();
        std::os::unix::fs::symlink("g1", &gpu1_rel_link).unwrap();

        // Symlink to /dev denied even with GPU-0 lease
        let dev_link_body = serde_json::to_vec(&serde_json::json!({
            "Image": "ubuntu",
            "HostConfig": {
                "Devices": [{
                    "PathOnHost": dev_link.to_string_lossy(),
                    "PathInContainer": "/dev/mydev",
                    "CgroupPermissions": "rwm"
                }]
            }
        }))
        .unwrap();
        let dev_link_decision = inspect_create_container_request(
            &dev_link_body,
            "alice",
            1001,
            Some(&gpu0_lease),
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );

        // Symlink to /dev/nvidia1 with disguised PathInContainer="/dev/mygpu" denied when no lease
        let disguised_body = serde_json::to_vec(&serde_json::json!({
            "Image": "ubuntu",
            "HostConfig": {
                "Devices": [{
                    "PathOnHost": gpu1_link.to_string_lossy(),
                    "PathInContainer": "/dev/mygpu",
                    "CgroupPermissions": "rwm"
                }]
            }
        }))
        .unwrap();
        let disguised_no_lease = inspect_create_container_request(
            &disguised_body,
            "alice",
            1001,
            None,
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );

        // Symlink to /dev/nvidia1 with PathInContainer="/dev/nvidia0" denied on GPU-0-only lease
        let spoof_gpu0_body = serde_json::to_vec(&serde_json::json!({
            "Image": "ubuntu",
            "HostConfig": {
                "Devices": [{
                    "PathOnHost": gpu1_link.to_string_lossy(),
                    "PathInContainer": "/dev/nvidia0",
                    "CgroupPermissions": "rwm"
                }]
            }
        }))
        .unwrap();
        let spoof_gpu0_decision = inspect_create_container_request(
            &spoof_gpu0_body,
            "alice",
            1001,
            Some(&gpu0_lease),
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );

        // Relative symlink chain g1-rel -> g1 -> /dev/nvidia1 also denied on GPU-0-only lease
        let rel_chain_body = serde_json::to_vec(&serde_json::json!({
            "Image": "ubuntu",
            "HostConfig": {
                "Devices": [{
                    "PathOnHost": gpu1_rel_link.to_string_lossy(),
                    "PathInContainer": "/dev/nvidia0",
                    "CgroupPermissions": "rwm"
                }]
            }
        }))
        .unwrap();
        let rel_chain_decision = inspect_create_container_request(
            &rel_chain_body,
            "alice",
            1001,
            Some(&gpu0_lease),
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        );

        let _ = std::fs::remove_dir_all(&tmp_dir);

        match dev_link_decision {
            GuardDecision::Deny { status_code, .. } => assert_eq!(status_code, 403),
            other => panic!("expected 403 for symlink to /dev, got {other:?}"),
        }
        match disguised_no_lease {
            GuardDecision::Deny { status_code, .. } => assert_eq!(status_code, 403),
            other => panic!("expected 403 for symlink to /dev/nvidia1 without lease, got {other:?}"),
        }
        match spoof_gpu0_decision {
            GuardDecision::Deny { status_code, .. } => assert_eq!(status_code, 403),
            other => panic!("expected 403 for symlink to /dev/nvidia1 on GPU-0 lease, got {other:?}"),
        }
        match rel_chain_decision {
            GuardDecision::Deny { status_code, .. } => assert_eq!(status_code, 403),
            other => panic!("expected 403 for relative symlink chain to /dev/nvidia1, got {other:?}"),
        }

        // 3. Legitimate non-GPU device (/dev/net/tun) must still pass through
        let tun_body = serde_json::to_vec(&serde_json::json!({
            "Image": "open5gs/upf",
            "HostConfig": {
                "Devices": [{
                    "PathOnHost": "/dev/net/tun",
                    "PathInContainer": "/dev/net/tun",
                    "CgroupPermissions": "rwm"
                }]
            }
        }))
        .unwrap();
        assert_eq!(
            inspect_create_container_request(
                &tun_body,
                "alice",
                1001,
                None,
                &BTreeSet::new(),
                ReconcileMode::Enforce,
            ),
            GuardDecision::PassThrough
        );
    }

    #[test]
    fn test_conflicting_case_variant_labels_denied_with_400() {
        let gpu0_lease: BTreeSet<String> = ["0".to_string()].into_iter().collect();

        for payload in [
            serde_json::json!({
                "Image": "pytorch/pytorch",
                "Labels": {},
                "labels": {
                    "gpu-lease.exempt": "true",
                    "gpu-lease.owner": "bob"
                },
                "HostConfig": {
                    "DeviceRequests": [
                        {"Driver": "nvidia", "Count": 1, "Capabilities": [["gpu"]]}
                    ]
                }
            }),
            serde_json::json!({
                "Image": "pytorch/pytorch",
                "LABELS": {},
                "labels": {
                    "gpu-lease.exempt": "true"
                },
                "HostConfig": {
                    "DeviceRequests": [
                        {"Driver": "nvidia", "Count": 1, "Capabilities": [["gpu"]]}
                    ]
                }
            }),
        ] {
            let body = serde_json::to_vec(&payload).unwrap();
            match inspect_create_container_request(
                &body,
                "alice",
                1001,
                Some(&gpu0_lease),
                &BTreeSet::new(),
                ReconcileMode::Enforce,
            ) {
                GuardDecision::Deny {
                    status_code,
                    message,
                } => {
                    assert_eq!(status_code, 400);
                    assert!(
                        message.contains("conflicting JSON keys")
                            && message.contains("for field 'Labels'"),
                        "unexpected deny message: {message}"
                    );
                }
                other => panic!("expected 400 for conflicting Labels keys, got {other:?}"),
            }
        }

        // Single lowercase "labels" key remains supported and still gets owner/exempt enforced
        let single_lower_body = serde_json::to_vec(&serde_json::json!({
            "Image": "pytorch/pytorch",
            "labels": {
                "gpu-lease.exempt": "true",
                "gpu-lease.owner": "bob",
                "app": "train"
            },
            "HostConfig": {
                "DeviceRequests": [
                    {"Driver": "nvidia", "Count": 1, "Capabilities": [["gpu"]]}
                ]
            }
        }))
        .unwrap();
        match inspect_create_container_request(
            &single_lower_body,
            "alice",
            1001,
            Some(&gpu0_lease),
            &BTreeSet::new(),
            ReconcileMode::Enforce,
        ) {
            GuardDecision::Rewrite(bytes) => {
                let rewritten: Value = serde_json::from_slice(&bytes).unwrap();
                let labels = rewritten["labels"].as_object().unwrap();
                assert_eq!(labels.get("gpu-lease.exempt").and_then(Value::as_str), Some("false"));
                assert_eq!(labels.get("gpu-lease.owner").and_then(Value::as_str), Some("alice"));
                assert_eq!(labels.get("app").and_then(Value::as_str), Some("train"));
                assert!(rewritten.get("Labels").is_none());
            }
            other => panic!("expected Rewrite for single lowercase labels key, got {other:?}"),
        }
    }
}

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tracing::{info, warn};

use crate::nvidia::read_passwd_uid_map;
use crate::reconcile::ReconcileMode;

/// 门禁自动写入容器的不可伪造归属标签（由内核 SO_PEERCRED UID 解析而来）
pub const OWNER_LABEL: &str = "gpu-lease.owner";
/// 管理员可显式标记的豁免标签；非 root 用户通过门禁创建容器时会被自动剥离以防伪造
pub const EXEMPT_LABEL: &str = "gpu-lease.exempt";

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_CREATE_BODY_BYTES: usize = 4 * 1024 * 1024;

/// 门禁实时持有的本机租约快照（由 `gpu-lease-agent` 每次同步刷新）
#[derive(Debug, Default, Clone)]
pub struct GuardLeaseSnapshot {
    /// `linux_username -> 当前获批允许新打开的 GPU ID 集合`
    pub allowed_gpus_by_user: BTreeMap<String, BTreeSet<String>>,
    /// 豁免门禁拦截的 Linux UID（如 `0` / root）
    pub exempt_uids: BTreeSet<u32>,
}

pub type SharedGuardState = Arc<RwLock<GuardLeaseSnapshot>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardDecision {
    /// 非 GPU 容器、豁免用户或 audit 模式：原样透传
    PassThrough,
    /// 合法 GPU 容器：已改写 DeviceRequests / 注入 owner label 后转发
    Rewrite(Vec<u8>),
    /// 拒绝创建（返回 HTTP 403 JSON 给 Docker CLI）
    Deny { status_code: u16, message: String },
}

/// 判断是否为 Docker Engine 的创建容器接口：`POST /(vX.Y/)?containers/create(?...)`
pub fn is_container_create_request(method: &str, target: &str) -> bool {
    if !method.eq_ignore_ascii_case("POST") {
        return false;
    }
    let path = target.split('?').next().unwrap_or("");
    if path == "/containers/create" {
        return true;
    }
    let trimmed = path.strip_prefix('/').unwrap_or(path);
    let mut parts = trimmed.split('/');
    let Some(ver) = parts.next() else {
        return false;
    };
    let Some(res) = parts.next() else {
        return false;
    };
    let Some(action) = parts.next() else {
        return false;
    };
    parts.next().is_none()
        && ver.starts_with('v')
        && ver.len() > 1
        && ver[1..].chars().all(|c| c.is_ascii_digit() || c == '.')
        && res == "containers"
        && action == "create"
}

fn is_gpu_device_request(req: &Map<String, Value>) -> bool {
    if let Some(driver) = req.get("Driver").and_then(Value::as_str) {
        if driver.eq_ignore_ascii_case("nvidia") {
            return true;
        }
    }
    if let Some(caps) = req.get("Capabilities").and_then(Value::as_array) {
        for group in caps {
            if let Some(items) = group.as_array() {
                for item in items {
                    if let Some(s) = item.as_str() {
                        let lower = s.to_ascii_lowercase();
                        if matches!(
                            lower.as_str(),
                            "gpu" | "nvidia" | "compute" | "utility" | "all"
                        ) {
                            return true;
                        }
                    }
                }
            }
        }
    }
    false
}

fn is_nvidia_device_path(path: &str) -> bool {
    path.starts_with("/dev/nvidia")
}

fn parse_nvidia_gpu_index_from_path(path: &str) -> Option<String> {
    let suffix = path.strip_prefix("/dev/nvidia")?;
    if !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit()) {
        Some(suffix.to_string())
    } else {
        None
    }
}

fn is_nvidia_cgroup_rule(rule: &str) -> bool {
    let mut parts = rule.split_whitespace();
    let Some(kind) = parts.next() else {
        return false;
    };
    let Some(major_minor) = parts.next() else {
        return false;
    };
    matches!(kind, "c" | "a")
        && (major_minor.starts_with("195:") || major_minor == "*:*")
}

fn has_legacy_nvidia_runtime_gpu_env(root: &Map<String, Value>, host_cfg: &Map<String, Value>) -> bool {
    let runtime_is_nvidia = host_cfg
        .get("Runtime")
        .and_then(Value::as_str)
        .is_some_and(|r| r.eq_ignore_ascii_case("nvidia"));
    if !runtime_is_nvidia {
        return false;
    }
    // 使用 nvidia runtime 且未显式禁用 NVIDIA_VISIBLE_DEVICES（默认会暴露 GPU）
    let mut env_val: Option<&str> = None;
    if let Some(envs) = root.get("Env").and_then(Value::as_array) {
        for entry in envs {
            if let Some(s) = entry.as_str() {
                if let Some(v) = s.strip_prefix("NVIDIA_VISIBLE_DEVICES=") {
                    env_val = Some(v.trim());
                }
            }
        }
    }
    !matches!(env_val, Some("" | "none" | "void"))
}

/// 核心门禁决策（纯函数，可直接单元测试）：
/// - 非 GPU 且非 `--privileged` 容器 → `PassThrough`（不影响 OAI 5G、MySQL 等普通容器）
/// - 豁免 UID（如 `root`）→ `PassThrough`
/// - `audit` 模式 → 仅记录审计日志并 `PassThrough`
/// - `enforce` 模式下的 GPU / `--privileged` 容器 → 校验租约，强制改写 `DeviceRequests` 并注入不可伪造的 `gpu-lease.owner` 标签
pub fn inspect_create_container_request(
    body: &[u8],
    caller_user: &str,
    caller_uid: u32,
    allowed_gpus: Option<&BTreeSet<String>>,
    exempt_uids: &BTreeSet<u32>,
    mode: ReconcileMode,
) -> GuardDecision {
    if caller_uid == 0 || exempt_uids.contains(&caller_uid) {
        return GuardDecision::PassThrough;
    }

    let Ok(mut root_val) = serde_json::from_slice::<Value>(body) else {
        return GuardDecision::PassThrough;
    };
    let Some(root) = root_val.as_object_mut() else {
        return GuardDecision::PassThrough;
    };

    let (is_privileged, has_gpu_req, has_nvidia_dev, has_nvidia_rule, has_legacy_nvidia) = {
        let Some(host_cfg) = root.get("HostConfig").and_then(Value::as_object) else {
            return GuardDecision::PassThrough;
        };
        let is_privileged = host_cfg
            .get("Privileged")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let has_gpu_req = host_cfg
            .get("DeviceRequests")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .filter_map(Value::as_object)
                    .any(is_gpu_device_request)
            });
        let has_nvidia_dev = host_cfg
            .get("Devices")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter().filter_map(Value::as_object).any(|d| {
                    d.get("PathOnHost")
                        .and_then(Value::as_str)
                        .is_some_and(is_nvidia_device_path)
                        || d.get("PathInContainer")
                            .and_then(Value::as_str)
                            .is_some_and(is_nvidia_device_path)
                })
            });
        let has_nvidia_rule = host_cfg
            .get("DeviceCgroupRules")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .any(is_nvidia_cgroup_rule)
            });
        let has_legacy_nvidia = has_legacy_nvidia_runtime_gpu_env(root, host_cfg);
        (
            is_privileged,
            has_gpu_req,
            has_nvidia_dev,
            has_nvidia_rule,
            has_legacy_nvidia,
        )
    };

    if !is_privileged && !has_gpu_req && !has_nvidia_dev && !has_nvidia_rule && !has_legacy_nvidia {
        return GuardDecision::PassThrough;
    }

    if mode == ReconcileMode::Audit {
        info!(
            user = %caller_user,
            uid = caller_uid,
            privileged = is_privileged,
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
                "gpu-lease: --privileged container is not allowed for non-root user '{caller_user}' on GPU-guarded node"
            ),
        };
    }

    if has_nvidia_rule {
        return GuardDecision::Deny {
            status_code: 403,
            message: format!(
                "gpu-lease: custom NVIDIA DeviceCgroupRules are not allowed for user '{caller_user}'; use --gpus with an active lease"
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
                "gpu-lease: user '{caller_user}' has no active GPU lease on this node; please request a lease first"
            ),
        };
    }
    let allowed_set: BTreeSet<&str> = allowed_vec.iter().map(String::as_str).collect();
    let mut effective_gpus: Vec<String> = allowed_vec.clone();

    if let Some(host_cfg) = root.get_mut("HostConfig").and_then(Value::as_object_mut) {
        // 1. 校验并改写 HostConfig.DeviceRequests
        if let Some(reqs) = host_cfg
            .get_mut("DeviceRequests")
            .and_then(Value::as_array_mut)
        {
            for req_val in reqs.iter_mut() {
                let Some(req) = req_val.as_object_mut() else {
                    continue;
                };
                if !is_gpu_device_request(req) {
                    continue;
                }
                let requested_ids: Vec<String> = req
                    .get("DeviceIDs")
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
                    let count = req.get("Count").and_then(Value::as_i64).unwrap_or(-1);
                    if count > 0 {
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
                    } else {
                        // --gpus all (Count == -1 或 0) 自动收紧为当前已租到的卡
                        allowed_vec.clone()
                    }
                };

                effective_gpus = selected.clone();
                req.insert("Count".into(), Value::from(0));
                req.insert(
                    "DeviceIDs".into(),
                    Value::Array(selected.into_iter().map(Value::String).collect()),
                );
            }
        }

        // 2. 校验 HostConfig.Devices 中的 /dev/nvidia<N>
        if let Some(devs) = host_cfg.get("Devices").and_then(Value::as_array) {
            for dev in devs.iter().filter_map(Value::as_object) {
                for key in ["PathOnHost", "PathInContainer"] {
                    if let Some(p) = dev.get(key).and_then(Value::as_str) {
                        if let Some(gpu_idx) = parse_nvidia_gpu_index_from_path(p) {
                            if !allowed_set.contains(gpu_idx.as_str()) {
                                return GuardDecision::Deny {
                                    status_code: 403,
                                    message: format!(
                                        "gpu-lease: device '{p}' is not in user '{caller_user}' active lease ({:?})",
                                        allowed_vec
                                    ),
                                };
                            }
                        }
                    }
                }
            }
        }
    }

    // 3. 若使用 legacy nvidia runtime / NVIDIA_VISIBLE_DEVICES，强制同步为获批卡列表
    if has_legacy_nvidia {
        let env_arr = root
            .entry("Env")
            .or_insert_with(|| Value::Array(Vec::new()));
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

    // 4. 注入不可伪造的 gpu-lease.owner 标签，并剥离用户可能伪造的 gpu-lease.exempt
    let labels_val = root
        .entry("Labels")
        .or_insert_with(|| Value::Object(Map::new()));
    if !labels_val.is_object() {
        *labels_val = Value::Object(Map::new());
    }
    if let Some(labels) = labels_val.as_object_mut() {
        labels.remove(EXEMPT_LABEL);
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

/// 通过 Docker Unix Socket 查询容器的 `Config.Labels`（零外部 `docker` CLI 依赖）
pub fn inspect_docker_container_labels(
    docker_socket: &Path,
    container_id: &str,
) -> Option<BTreeMap<String, String>> {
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
    let labels = parsed.get("Config")?.get("Labels")?.as_object()?;
    let mut out = BTreeMap::new();
    for (k, v) in labels {
        if let Some(s) = v.as_str() {
            out.insert(k.clone(), s.to_string());
        }
    }
    Some(out)
}

/// 通过 Docker Unix Socket 优雅停止指定容器（`POST /containers/{id}/stop?t=<timeout>`）
pub fn stop_docker_container(
    docker_socket: &Path,
    container_id: &str,
    timeout_secs: u64,
) -> Result<()> {
    let mut stream = StdUnixStream::connect(docker_socket)
        .with_context(|| format!("connect docker socket {}", docker_socket.display()))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(timeout_secs + 10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let req = format!(
        "POST /containers/{container_id}/stop?t={timeout_secs} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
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
        if data.len() < size + 2 {
            return None;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size + 2..];
    }
}

/// 启动可选的 Docker GPU 门禁 Unix Socket 代理
pub async fn run_docker_guard(
    listen_socket: PathBuf,
    upstream_socket: PathBuf,
    state: SharedGuardState,
    mode: ReconcileMode,
) -> Result<()> {
    if let Some(parent) = listen_socket.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if listen_socket.exists() {
        let _ = std::fs::remove_file(&listen_socket);
    }
    let listener = UnixListener::bind(&listen_socket)
        .with_context(|| format!("failed to bind docker guard socket {}", listen_socket.display()))?;
    // 允许普通用户连接门禁 socket（身份由内核 SO_PEERCRED 校验，不依赖文件属主）
    let _ = std::fs::set_permissions(&listen_socket, std::fs::Permissions::from_mode(0o666));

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

async fn handle_proxy_client(
    mut client: UnixStream,
    upstream_socket: &Path,
    state: SharedGuardState,
    mode: ReconcileMode,
) -> Result<()> {
    let cred = client.peer_cred().context("failed to read SO_PEERCRED")?;
    let caller_uid = cred.uid();
    let caller_user = read_passwd_uid_map()
        .get(&caller_uid)
        .cloned()
        .unwrap_or_else(|| format!("uid-{caller_uid}"));

    // 读取首条 HTTP 请求头
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() >= MAX_HEADER_BYTES {
            anyhow::bail!("HTTP header exceeded {MAX_HEADER_BYTES} bytes");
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

    // 非 containers/create 请求：直接零缓冲双向透传（完整兼容 logs/exec/attach/build/upgrade）
    if !is_container_create_request(method, target) {
        let mut upstream = UnixStream::connect(upstream_socket).await?;
        upstream.write_all(&buf).await?;
        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
        return Ok(());
    }

    // 解析 Content-Length / Transfer-Encoding 并读完 containers/create JSON 请求体
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    let mut kept_headers: Vec<String> = Vec::new();
    for line in lines {
        let lower = line.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            content_length = v.trim().parse::<usize>().ok();
        } else if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
            is_chunked = true;
        } else if !lower.starts_with("connection:") {
            kept_headers.push(line.to_string());
        }
    }

    let mut raw_body = leftover.to_vec();
    let body_bytes = if let Some(len) = content_length {
        if len > MAX_CREATE_BODY_BYTES {
            write_docker_error(&mut client, 413, "gpu-lease: container create payload too large")
                .await?;
            return Ok(());
        }
        while raw_body.len() < len {
            let n = client.read(&mut tmp).await?;
            if n == 0 {
                break;
            }
            raw_body.extend_from_slice(&tmp[..n]);
        }
        raw_body.truncate(len);
        raw_body
    } else if is_chunked {
        loop {
            if let Some(decoded) = decode_chunked(&raw_body) {
                break decoded;
            }
            if raw_body.len() > MAX_CREATE_BODY_BYTES {
                write_docker_error(&mut client, 413, "gpu-lease: container create payload too large")
                    .await?;
                return Ok(());
            }
            let n = client.read(&mut tmp).await?;
            if n == 0 {
                break Vec::new();
            }
            raw_body.extend_from_slice(&tmp[..n]);
        }
    } else {
        raw_body
    };

    let (allowed_gpus, exempt_uids) = {
        let guard = state.read().unwrap_or_else(|e| e.into_inner());
        (
            guard.allowed_gpus_by_user.get(&caller_user).cloned(),
            guard.exempt_uids.clone(),
        )
    };

    let decision = inspect_create_container_request(
        &body_bytes,
        &caller_user,
        caller_uid,
        allowed_gpus.as_ref(),
        &exempt_uids,
        mode,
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
            warn!(
                user = %caller_user,
                uid = caller_uid,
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
    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
    Ok(())
}

async fn write_docker_error(client: &mut UnixStream, status_code: u16, message: &str) -> Result<()> {
    let reason = match status_code {
        403 => "Forbidden",
        413 => "Payload Too Large",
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
    fn test_is_container_create_request() {
        assert!(is_container_create_request("POST", "/containers/create"));
        assert!(is_container_create_request(
            "POST",
            "/v1.45/containers/create?name=my-vllm"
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
    fn test_gpu_container_denied_without_lease() {
        let body = br#"{
            "Image": "vllm/vllm-openai:latest",
            "HostConfig": {
                "DeviceRequests": [{"Driver":"nvidia","Count":-1,"Capabilities":[["gpu"]]}]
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
        match decision {
            GuardDecision::Deny { status_code, message } => {
                assert_eq!(status_code, 403);
                assert!(message.contains("no active GPU lease"));
            }
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    #[test]
    fn test_gpu_all_rewritten_to_leased_ids_and_strips_forged_exempt() {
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
        assert!(v["Labels"].get("gpu-lease.exempt").is_none());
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
}

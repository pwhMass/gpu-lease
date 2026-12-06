#!/usr/bin/python3
"""Lab GPU-node LLM quick start/stop controller integrated with gpu-lease & external gateway hooks.

Runs directly on a lab GPU node (e.g. `gpu-workstation-1`), coordinating:
  1. `gpu-lease-server` (acquire Spot/Normal lease before starting, UNREGISTERED_BUSY protection, clean release)
  2. Local Docker inference container (e.g. SGLang serving)
  3. External lab LLM gateway hooks (`GATEWAY_ON_UP_CMD` / `GATEWAY_ON_DOWN_CMD`, same contract as `idle-llm-runner`)

Strictly lab-side and decoupled from any personal client tools. Zero credentials in code.
"""
from __future__ import annotations

import argparse
import json
import os
import shlex
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_ENV_FILE = Path(os.environ.get("LAB_LLM_ENV_FILE", "/etc/gpu-lease/lab-llm.env"))
NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def load_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
            v = v[1:-1]
        if k:
            values[k] = v
    return values


class Config:
    def __init__(self, env_file: Path):
        file_vals = load_env_file(env_file)

        def get(key: str, default: str = "") -> str:
            val = os.environ.get(key)
            if val is not None and val != "":
                return val
            return file_vals.get(key, default)

        self.env_file = env_file
        self.lease_server = get("GPU_LEASE_SERVER", "http://127.0.0.1:8787").rstrip("/")
        self.spot_token = get("IDLE_LLM_TOKEN") or get("GPU_LEASE_SPOT_TOKEN")
        self.normal_token = get("GPU_LEASE_NORMAL_TOKEN") or get("GPU_LEASE_TOKEN")
        self.node_name = get("GPU_LEASE_NODE_NAME", socket.gethostname().lower())
        raw_gpu_ids = get("LAB_LLM_GPU_IDS", "0")
        self.gpu_ids = [x.strip() for x in raw_gpu_ids.split(",") if x.strip()]
        self.task_name = get("LAB_LLM_TASK_NAME", "idle-llm-serving")

        self.container = get("LAB_LLM_CONTAINER", "sglang-idle-llm")
        self.image = get("LAB_LLM_IMAGE", "lmsysorg/sglang:latest")
        self.models_dir = get("LAB_LLM_MODELS_DIR", "/srv/llm-models")
        self.cache_dir = get("LAB_LLM_CACHE_DIR", "/var/cache/sglang")
        self.model_path = get("LAB_LLM_MODEL_PATH", "/models/example-model")
        self.draft_path = get("LAB_LLM_DRAFT_PATH", "/models/example-draft")
        self.mem_fraction = get("LAB_LLM_MEM_FRACTION", "0.85")
        self.context_length = int(get("LAB_LLM_CONTEXT_LENGTH", "1048576"))
        self.max_running_requests = int(get("LAB_LLM_MAX_REQS", "8"))
        self.dflash_block_size = int(get("LAB_LLM_DFLASH_BLOCK_SIZE", "8"))
        self.bind_host = get("LAB_LLM_BIND_HOST", "127.0.0.1")
        self.port = int(get("LAB_LLM_PORT", "30000"))
        self.engine_url = get("SGLANG_ENGINE_URL", f"http://127.0.0.1:{self.port}").rstrip("/")

        self.gateway_on_up_cmd = get("GATEWAY_ON_UP_CMD") or None
        self.gateway_on_down_cmd = get("GATEWAY_ON_DOWN_CMD") or None

        default_state = (
            "/run/gpu-leases/lab-llm-state.json"
            if os.geteuid() == 0
            else str(Path.home() / ".cache" / "lab-llm-ctl" / "state.json")
        )
        self.state_path = Path(get("LAB_LLM_STATE_FILE", default_state))

    def token_for(self, priority: str) -> str:
        tok = self.spot_token if priority == "spot" else (self.normal_token or self.spot_token)
        if not tok:
            raise SystemExit(
                f"ERROR: missing token for priority={priority!r}. "
                f"Set IDLE_LLM_TOKEN / GPU_LEASE_NORMAL_TOKEN in {self.env_file}."
            )
        return tok


def load_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def clear_state(path: Path) -> None:
    try:
        path.unlink()
    except OSError:
        pass


def lease_api(
    server: str,
    token: str,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 15.0,
) -> tuple[int, dict[str, Any]]:
    url = f"{server.rstrip('/')}{path}"
    headers = {"Authorization": f"Bearer {token}"}
    body: bytes | None = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with NO_PROXY_OPENER.open(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8").strip()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace").strip()
        try:
            data = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            data = {"raw": raw}
        return e.code, data


def probe_engine_models(engine_url: str, timeout: float = 3.0) -> tuple[bool, list[str]]:
    url = f"{engine_url.rstrip('/')}/v1/models"
    try:
        req = urllib.request.Request(url, method="GET")
        with NO_PROXY_OPENER.open(req, timeout=timeout) as resp:
            if resp.status != 200:
                return False, []
            data = json.loads(resp.read().decode("utf-8"))
            return True, [m.get("id", "") for m in data.get("data", []) if isinstance(m, dict)]
    except Exception:
        return False, []


def run_gateway_hook(cmd: str | None, label: str, cfg: Config, lease_id: str | None = None) -> bool:
    if not cmd:
        return True
    env = os.environ.copy()
    env["GPU_LEASE_NODE"] = cfg.node_name
    env["GPU_LEASE_IDS"] = ",".join(cfg.gpu_ids)
    env["GPU_LEASE_ID"] = lease_id or ""
    env["SGLANG_ENGINE_URL"] = cfg.engine_url
    res = subprocess.run(["sh", "-c", cmd], env=env, capture_output=True, text=True, timeout=30)
    out = (res.stdout + res.stderr).strip()
    if res.returncode == 0:
        print(f"[gateway:{label}] ok" + (f" ({out})" if out else ""))
        return True
    print(f"[gateway:{label}] WARN rc={res.returncode}: {out}", file=sys.stderr)
    return False


def docker_container_status(name: str) -> str:
    res = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Status}}", name],
        capture_output=True,
        text=True,
        timeout=10,
    )
    if res.returncode != 0:
        return "missing"
    return res.stdout.strip() or "unknown"


def nvidia_smi_summary() -> str:
    res = subprocess.run(
        [
            "nvidia-smi",
            "--query-gpu=memory.used,memory.total,utilization.gpu,temperature.gpu,power.draw",
            "--format=csv,noheader",
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    if res.returncode != 0:
        return "unavailable"
    return res.stdout.strip().splitlines()[0] if res.stdout.strip() else "unavailable"


def build_docker_run_args(cfg: Config) -> list[str]:
    gpu_spec = f"device={','.join(cfg.gpu_ids)}" if cfg.gpu_ids else "all"
    tp_size = str(max(1, len(cfg.gpu_ids)))
    return [
        "docker",
        "run",
        "-d",
        "--name",
        cfg.container,
        "--gpus",
        gpu_spec,
        "--ipc=host",
        "--shm-size=32g",
        "-p",
        f"{cfg.bind_host}:{cfg.port}:{cfg.port}",
        "-v",
        f"{cfg.models_dir}:/models:ro",
        "-v",
        f"{cfg.cache_dir}:/root/.cache",
        "-e",
        "FLASHINFER_WORKSPACE_BASE=/root/.cache/flashinfer",
        "-e",
        "TRITON_CACHE_DIR=/root/.cache/triton",
        "-e",
        "TORCH_EXTENSIONS_DIR=/root/.cache/torch",
        cfg.image,
        "python3",
        "-m",
        "sglang.launch_server",
        "--model-path",
        cfg.model_path,
        "--trust-remote-code",
        "--tp-size",
        tp_size,
        "--mem-fraction-static",
        cfg.mem_fraction,
        "--disable-radix-cache",
        "--context-length",
        str(cfg.context_length),
        "--max-running-requests",
        str(cfg.max_running_requests),
        "--random-seed",
        "42",
        "--speculative-algorithm",
        "DFLASH",
        "--speculative-draft-model-path",
        cfg.draft_path,
        "--speculative-dflash-block-size",
        str(cfg.dflash_block_size),
        "--speculative-draft-kv-cache-dtype",
        "bf16",
        "--speculative-use-block-verification",
        "--reasoning-parser",
        "qwen4",
        "--tool-call-parser",
        "qwen4",
        "--host",
        "0.0.0.0",
        "--port",
        str(cfg.port),
    ]


def find_matching_leases(overview: dict[str, Any], cfg: Config, saved_lease_id: str | None = None) -> list[dict[str, Any]]:
    return [
        l
        for l in overview.get("active_leases", [])
        if l.get("node") == cfg.node_name
        and (l.get("task_name") == cfg.task_name or (saved_lease_id and l.get("lease_id") == saved_lease_id))
    ]


def find_other_node_leases(overview: dict[str, Any], cfg: Config, saved_lease_id: str | None = None) -> list[dict[str, Any]]:
    return [
        l
        for l in overview.get("active_leases", [])
        if l.get("node") == cfg.node_name
        and not (l.get("task_name") == cfg.task_name or (saved_lease_id and l.get("lease_id") == saved_lease_id))
    ]


def find_node_overview(overview: dict[str, Any], node_name: str) -> dict[str, Any]:
    for n in overview.get("nodes", []):
        if n.get("node") == node_name:
            return n
    return {}


def parse_iso_utc(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def fmt_remaining(expires_at: str | None) -> str:
    dt = parse_iso_utc(expires_at)
    if not dt:
        return "unknown"
    secs = int((dt - datetime.now(timezone.utc)).total_seconds())
    if secs <= 0:
        return "expired"
    h, rem = divmod(secs, 3600)
    m = rem // 60
    return f"{h}h{m:02d}m" if h else f"{m}m"


def wait_engine_ready(cfg: Config, timeout_secs: int) -> bool:
    deadline = time.time() + timeout_secs
    poll = 0
    while time.time() < deadline:
        poll += 1
        st = docker_container_status(cfg.container)
        if st != "running":
            logs = subprocess.run(
                ["docker", "logs", "--tail", "30", cfg.container],
                capture_output=True,
                text=True,
                timeout=10,
            )
            print(f"[start] container {cfg.container} exited (state={st}):\n{logs.stdout}{logs.stderr}", file=sys.stderr)
            return False
        ok, _ = probe_engine_models(cfg.engine_url, timeout=3.0)
        if ok:
            return True
        if poll == 1 or poll % 4 == 0:
            logs = subprocess.run(
                ["docker", "logs", "--tail", "1", cfg.container],
                capture_output=True,
                text=True,
                timeout=10,
            )
            tail = (logs.stdout + logs.stderr).strip().splitlines()
            print(f"[start] waiting for SGLang readiness (poll {poll})... {tail[-1][:120] if tail else ''}", flush=True)
        time.sleep(5)
    return False


def release_lease(cfg: Config, token: str, lease_id: str) -> tuple[bool, str]:
    try:
        code, data = lease_api(cfg.lease_server, token, "POST", f"/api/leases/{lease_id}/release")
        if 200 <= code < 300:
            return True, str(data.get("status", "RELEASED"))
        return False, f"HTTP {code}: {data}"
    except Exception as e:
        return False, str(e)


# --- Commands ---

def cmd_start(args: argparse.Namespace, cfg: Config) -> None:
    t0 = time.monotonic()
    priority = args.priority
    token = cfg.token_for(priority)
    state = load_state(cfg.state_path)

    code, overview = lease_api(cfg.lease_server, token, "GET", "/api/overview?kind=gpu")
    if code != 200:
        raise SystemExit(f"ERROR: gpu-lease overview failed (HTTP {code}): {overview}")

    other_leases = find_other_node_leases(overview, cfg, state.get("lease_id"))
    if other_leases:
        desc = ", ".join(
            f"{l.get('lease_id')} user={l.get('platform_user')} prio={l.get('priority')} task={l.get('task_name')}"
            for l in other_leases
        )
        raise SystemExit(f"ABORT: {cfg.node_name} has active lease(s): {desc}")

    my_leases = find_matching_leases(overview, cfg, state.get("lease_id"))
    active_lease = next((l for l in my_leases if l.get("status") in ("ACTIVE", "EXPIRING_SOON")), None)
    container_state = docker_container_status(cfg.container)

    acquired_new_lease = False
    if active_lease:
        lease_id = active_lease["lease_id"]
        print(f"[lease] reusing {lease_id} (priority={active_lease.get('priority')}, left={fmt_remaining(active_lease.get('expires_at'))})")
    else:
        if container_state == "running" and not args.recreate:
            raise SystemExit(
                f"ABORT: container {cfg.container} is already running without an active gpu-lease.\n"
                f"Run `lab-llm-ctl stop` first, then `lab-llm-ctl start` so it acquires a clean lease."
            )
        req_body = {
            "kind": "gpu",
            "count": len(cfg.gpu_ids),
            "hours": args.hours,
            "priority": priority,
            "task_name": cfg.task_name,
            "preferred_node": cfg.node_name,
            "resource_ids": cfg.gpu_ids,
            "share_mode": "exclusive",
        }
        code, outcome = lease_api(cfg.lease_server, token, "POST", "/api/leases/request", payload=req_body)
        if code != 200 or not outcome.get("granted"):
            msg = outcome.get("message") or outcome.get("error") or str(outcome)
            raise SystemExit(f"REFUSED by gpu-lease ({cfg.node_name}): {msg}")
        active_lease = outcome["lease"]
        lease_id = active_lease["lease_id"]
        acquired_new_lease = True
        print(f"[lease] acquired {lease_id} (user={active_lease.get('platform_user')}, priority={priority}, hours={args.hours})")

    save_state(
        cfg.state_path,
        {
            "lease_id": lease_id,
            "priority": priority,
            "node": cfg.node_name,
            "container": cfg.container,
            "engine_url": cfg.engine_url,
            "started_at": int(time.time()),
        },
    )

    try:
        if container_state == "running" and not args.recreate:
            print(f"[docker] {cfg.container} already running")
        elif container_state != "missing" and not args.recreate:
            print(f"[docker] starting existing container {cfg.container}...")
            subprocess.run(["docker", "start", cfg.container], check=True, timeout=30)
        else:
            print(f"[docker] creating container {cfg.container} ({cfg.model_path} + DFlash2)...")
            for sub in ("flashinfer", "triton", "torch"):
                (Path(cfg.cache_dir) / sub).mkdir(parents=True, exist_ok=True)
            subprocess.run(["docker", "rm", "-f", cfg.container], capture_output=True, timeout=20)
            subprocess.run(build_docker_run_args(cfg), check=True, timeout=45)

        if not args.no_wait:
            if not wait_engine_ready(cfg, args.wait_timeout):
                raise RuntimeError(f"{cfg.container} did not become ready within {args.wait_timeout}s")
            print(f"[docker] SGLang ready at {cfg.engine_url} ({time.monotonic() - t0:.1f}s)")
            run_gateway_hook(cfg.gateway_on_up_cmd, "on_up", cfg, lease_id=lease_id)
    except Exception:
        if acquired_new_lease:
            print(f"[rollback] stopping container and releasing lease {lease_id}...", file=sys.stderr)
            run_gateway_hook(cfg.gateway_on_down_cmd, "on_down", cfg, lease_id=lease_id)
            subprocess.run(["docker", "stop", "-t", "5", cfg.container], capture_output=True, timeout=20)
            release_lease(cfg, token, lease_id)
            clear_state(cfg.state_path)
        raise

    print(f"UP: {cfg.container} on {cfg.node_name} (lease={lease_id}, url={cfg.engine_url}, total={time.monotonic() - t0:.1f}s)")


def cmd_stop(args: argparse.Namespace, cfg: Config) -> None:
    t0 = time.monotonic()
    state = load_state(cfg.state_path)
    saved_lease_id = state.get("lease_id")

    # 1. Notify external lab gateway to drain traffic first
    run_gateway_hook(cfg.gateway_on_down_cmd, "on_down", cfg, lease_id=saved_lease_id)

    # 2. Stop inference container quickly and verify GPU memory freed
    subprocess.run(["docker", "stop", "-t", "5", cfg.container], capture_output=True, timeout=25)
    if args.rm_container:
        subprocess.run(["docker", "rm", "-f", cfg.container], capture_output=True, timeout=15)
    print(f"[docker] stopped {cfg.container}; GPU now: {nvidia_smi_summary()}")

    # 3. Release any matching active lease(s)
    released: list[str] = []
    tokens = [t for t in (cfg.spot_token, cfg.normal_token) if t]
    seen_tokens: list[str] = []
    for t in tokens:
        if t not in seen_tokens:
            seen_tokens.append(t)

    for tok in seen_tokens:
        try:
            code, overview = lease_api(cfg.lease_server, tok, "GET", "/api/overview?kind=gpu")
            if code != 200:
                continue
            for l in find_matching_leases(overview, cfg, saved_lease_id):
                lid = l["lease_id"]
                if lid in released:
                    continue
                ok, info = release_lease(cfg, tok, lid)
                if ok:
                    released.append(lid)
                    print(f"[lease] released {lid} ({info})")
        except Exception as e:
            print(f"[lease] WARN: {e}", file=sys.stderr)

    if not released:
        print("[lease] no active matching lease to release")

    clear_state(cfg.state_path)
    print(f"DOWN: {cfg.node_name} GPU freed in {time.monotonic() - t0:.1f}s")


def cmd_status(_args: argparse.Namespace, cfg: Config) -> None:
    state = load_state(cfg.state_path)
    tok = cfg.spot_token or cfg.normal_token

    print("=== 1. gpu-lease ===")
    if not tok:
        print(f"token unavailable in {cfg.env_file}")
    else:
        try:
            code, overview = lease_api(cfg.lease_server, tok, "GET", "/api/overview?kind=gpu")
            if code == 200:
                node_info = find_node_overview(overview, cfg.node_name)
                node_res = node_info.get("resources") or []
                avails = [f"gpu#{r.get('resource_id')}={r.get('availability')}" for r in node_res]
                print(f"node={cfg.node_name} online={node_info.get('online')} {', '.join(avails)}")
                node_leases = [l for l in overview.get("active_leases", []) if l.get("node") == cfg.node_name]
                if not node_leases:
                    print("active_leases: none (FREE)")
                else:
                    for l in node_leases:
                        mine = " [THIS SERVICE]" if l.get("task_name") == cfg.task_name else ""
                        print(
                            f"  - {l.get('lease_id')} user={l.get('platform_user')} prio={l.get('priority')} "
                            f"status={l.get('status')} task={l.get('task_name')} left={fmt_remaining(l.get('expires_at'))}{mine}"
                        )
                for r in node_res:
                    tel = r.get("telemetry") or {}
                    procs = tel.get("processes") or []
                    print(
                        f"telemetry gpu#{r.get('resource_id')}: "
                        f"{tel.get('mem_used_mib', '?')}/{tel.get('mem_total_mib', '?')} MiB, "
                        f"util={tel.get('gpu_util_pct', '?')}%, procs={len(procs)}"
                    )
            else:
                print(f"gpu-lease HTTP {code}: {overview}")
        except Exception as e:
            print(f"gpu-lease error: {e}")

    print("\n=== 2. Local Engine ===")
    st = docker_container_status(cfg.container)
    ok, models = probe_engine_models(cfg.engine_url)
    print(f"container={cfg.container} status={st} engine={cfg.engine_url} ready={ok} models={models}")
    print(f"nvidia-smi: {nvidia_smi_summary()}")
    if state.get("lease_id"):
        print(f"state_file={cfg.state_path} recorded_lease={state.get('lease_id')}")


def cmd_renew(args: argparse.Namespace, cfg: Config) -> None:
    state = load_state(cfg.state_path)
    token = cfg.token_for(state.get("priority", "spot"))
    code, overview = lease_api(cfg.lease_server, token, "GET", "/api/overview?kind=gpu")
    if code != 200:
        raise SystemExit(f"ERROR: gpu-lease overview HTTP {code}")
    matches = find_matching_leases(overview, cfg, state.get("lease_id"))
    if not matches:
        raise SystemExit(f"ERROR: no active {cfg.task_name} lease found on {cfg.node_name}")
    lid = matches[0]["lease_id"]
    code, data = lease_api(cfg.lease_server, token, "POST", f"/api/leases/{lid}/renew", payload={"add_hours": args.hours})
    if code != 200:
        raise SystemExit(f"ERROR: renew {lid} failed (HTTP {code}): {data}")
    print(f"RENEWED {lid} (+{args.hours}h -> expires_at={data.get('expires_at')}, left={fmt_remaining(data.get('expires_at'))})")


def cmd_yield_check(args: argparse.Namespace, cfg: Config) -> None:
    state = load_state(cfg.state_path)
    token = cfg.token_for(state.get("priority", "spot"))
    code, overview = lease_api(cfg.lease_server, token, "GET", "/api/overview?kind=gpu")
    if code != 200:
        raise SystemExit(f"ERROR: gpu-lease overview HTTP {code}")

    running = docker_container_status(cfg.container) == "running"
    if not running:
        print("OK: container is not running")
        return

    matches = find_matching_leases(overview, cfg, state.get("lease_id"))
    if not matches:
        print("YIELD: container running without active lease; stopping to free GPU...")
        cmd_stop(argparse.Namespace(rm_container=False), cfg)
        return

    lease = matches[0]
    status = lease.get("status", "")
    if status in ("PREEMPTED", "GRACE_PERIOD", "RELEASED"):
        print(f"YIELD: lease {lease['lease_id']} status={status}; stopping to free GPU...")
        cmd_stop(argparse.Namespace(rm_container=False), cfg)
        return

    if args.auto_renew_under_mins > 0 and status in ("ACTIVE", "EXPIRING_SOON"):
        dt = parse_iso_utc(lease.get("expires_at"))
        if dt and (dt - datetime.now(timezone.utc)).total_seconds() < args.auto_renew_under_mins * 60:
            code, data = lease_api(
                cfg.lease_server,
                token,
                "POST",
                f"/api/leases/{lease['lease_id']}/renew",
                payload={"add_hours": args.renew_hours},
            )
            if code == 200:
                print(f"RENEWED {lease['lease_id']} (+{args.renew_hours}h -> {data.get('expires_at')})")
                return

    print(f"OK: lease {lease['lease_id']} status={status} left={fmt_remaining(lease.get('expires_at'))}")


def cmd_logs(args: argparse.Namespace, cfg: Config) -> None:
    if args.metrics:
        cmd = (
            f"docker logs {shlex.quote(cfg.container)} 2>&1 "
            f"| grep -E 'Decode batch|Prefill batch|accept len|gen throughput' | tail -n {int(args.lines)}"
        )
        res = subprocess.run(["sh", "-c", cmd], capture_output=True, text=True, timeout=15)
    else:
        res = subprocess.run(
            ["docker", "logs", "--tail", str(int(args.lines)), cfg.container],
            capture_output=True,
            text=True,
            timeout=15,
        )
    print(res.stdout, end="")
    if res.stderr:
        print(res.stderr, end="", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="lab-llm-ctl",
        description="Lab GPU-node LLM quick start/stop controller integrated with gpu-lease & gateway hooks.",
    )
    p.add_argument(
        "--env-file",
        default=str(DEFAULT_ENV_FILE),
        help="Path to node config env file (default: /etc/gpu-lease/lab-llm.env)",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    p_start = sub.add_parser("start", aliases=["up"], help="Acquire gpu-lease, start SGLang container, run gateway on-up hook")
    p_start.add_argument("--hours", type=float, default=8.0, help="Lease duration in hours (default: 8.0)")
    p_start.add_argument("--priority", choices=["spot", "normal"], default="spot", help="Lease priority (default: spot)")
    p_start.add_argument("--recreate", action="store_true", help="Recreate container instead of docker start")
    p_start.add_argument("--no-wait", action="store_true", help="Return immediately after starting container")
    p_start.add_argument("--wait-timeout", type=int, default=360, help="Seconds to wait for SGLang readiness (default: 360)")
    p_start.set_defaults(func=cmd_start)

    p_stop = sub.add_parser("stop", aliases=["down"], help="Run gateway on-down hook, stop container, release gpu-lease")
    p_stop.add_argument("--rm-container", action="store_true", help="Also remove stopped container")
    p_stop.set_defaults(func=cmd_stop)

    p_status = sub.add_parser("status", help="Show gpu-lease, container, GPU telemetry, and engine readiness")
    p_status.set_defaults(func=cmd_status)

    p_renew = sub.add_parser("renew", help="Extend active gpu-lease duration")
    p_renew.add_argument("--hours", type=float, default=4.0, help="Hours to add (default: 4.0)")
    p_renew.set_defaults(func=cmd_renew)

    p_yield = sub.add_parser("yield-check", help="Stop and yield GPU if Spot lease was preempted; optionally auto-renew")
    p_yield.add_argument("--auto-renew-under-mins", type=int, default=0, help="Renew when remaining mins below threshold")
    p_yield.add_argument("--renew-hours", type=float, default=2.0, help="Hours to add when auto-renewing")
    p_yield.set_defaults(func=cmd_yield_check)

    p_logs = sub.add_parser("logs", help="Show container logs or DFlash throughput metrics")
    p_logs.add_argument("-n", "--lines", type=int, default=40, help="Number of lines (default: 40)")
    p_logs.add_argument("--metrics", action="store_true", help="Show only Prefill/Decode throughput and accept length")
    p_logs.set_defaults(func=cmd_logs)

    return p


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    cfg = Config(Path(args.env_file))
    args.func(args, cfg)


if __name__ == "__main__":
    main()

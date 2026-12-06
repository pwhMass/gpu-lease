import argparse
import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPT_PATH = Path(__file__).resolve().parent / "lab-llm-ctl.py"
SPEC = importlib.util.spec_from_file_location("lab_llm_ctl", SCRIPT_PATH)
assert SPEC and SPEC.loader
ctl = importlib.util.module_from_spec(SPEC)
sys.modules["lab_llm_ctl"] = ctl
SPEC.loader.exec_module(ctl)


class LabLlmCtlTests(unittest.TestCase):
    def _make_cfg(self, td: str) -> ctl.Config:
        env_path = Path(td) / "lab-llm.env"
        env_path.write_text(
            "GPU_LEASE_SERVER=http://127.0.0.1:8787\n"
            "IDLE_LLM_TOKEN=tok-spot-test\n"
            "GPU_LEASE_NODE_NAME=gpu-workstation-1\n"
            "LAB_LLM_GPU_IDS=0\n"
            "LAB_LLM_TASK_NAME=idle-llm-serving\n"
            f"LAB_LLM_STATE_FILE={td}/state.json\n"
            'GATEWAY_ON_UP_CMD="echo up"\n'
            'GATEWAY_ON_DOWN_CMD="echo down"\n',
            encoding="utf-8",
        )
        return ctl.Config(env_path)

    def test_docker_run_args_include_dflash_and_gpu_device(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td)
            args = ctl.build_docker_run_args(cfg)
            joined = " ".join(args)
            self.assertIn("--gpus device=0", joined)
            self.assertIn("--speculative-algorithm DFLASH", joined)
            self.assertIn("--speculative-draft-kv-cache-dtype bf16", joined)
            self.assertIn("--speculative-use-block-verification", joined)
            self.assertIn("--disable-radix-cache", joined)
            self.assertIn("--reasoning-parser qwen4", joined)
            self.assertIn("--tool-call-parser qwen4", joined)

    def test_start_refuses_when_other_lease_active(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td)
            args = argparse.Namespace(hours=8.0, priority="spot", recreate=False, no_wait=True, wait_timeout=10)
            overview = {
                "active_leases": [
                    {
                        "lease_id": "ls_other",
                        "node": "gpu-workstation-1",
                        "platform_user": "alice",
                        "priority": "NORMAL",
                        "task_name": "train",
                        "status": "ACTIVE",
                    }
                ]
            }
            with mock.patch.object(ctl, "lease_api", return_value=(200, overview)):
                with self.assertRaises(SystemExit) as cm:
                    ctl.cmd_start(args, cfg)
                self.assertIn("has active lease", str(cm.exception))

    def test_start_rolls_back_lease_when_container_fails(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td)
            args = argparse.Namespace(hours=8.0, priority="spot", recreate=False, no_wait=False, wait_timeout=5)
            calls = []

            def fake_lease_api(server, token, method, path, payload=None, timeout=15.0):
                calls.append((method, path))
                if method == "GET":
                    return 200, {"active_leases": []}
                if path == "/api/leases/request":
                    return 200, {"granted": True, "lease": {"lease_id": "ls_new", "platform_user": "idle-llm"}}
                if path == "/api/leases/ls_new/release":
                    return 200, {"status": "RELEASED"}
                raise AssertionError(f"unexpected {method} {path}")

            with (
                mock.patch.object(ctl, "lease_api", side_effect=fake_lease_api),
                mock.patch.object(ctl, "docker_container_status", return_value="exited"),
                mock.patch.object(ctl, "wait_engine_ready", return_value=False),
                mock.patch.object(ctl, "run_gateway_hook", return_value=True) as mock_hook,
                mock.patch.object(ctl.subprocess, "run") as mock_run,
            ):
                with self.assertRaises(RuntimeError):
                    ctl.cmd_start(args, cfg)
                self.assertIn(("POST", "/api/leases/ls_new/release"), calls)
                mock_hook.assert_called_with("echo down", "on_down", cfg, lease_id="ls_new")
                self.assertTrue(mock_run.called)

    def test_stop_runs_gateway_down_before_docker_stop_and_release(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td)
            order = []

            def fake_hook(cmd, label, _cfg, lease_id=None):
                order.append(f"hook:{label}")
                return True

            def fake_run(cmd, **kwargs):
                if cmd[:2] == ["docker", "stop"]:
                    order.append("docker:stop")
                return mock.Mock(returncode=0, stdout="47 MiB, 97887 MiB, 0 %, 27, 12 W\n", stderr="")

            def fake_lease_api(server, token, method, path, payload=None, timeout=15.0):
                if method == "GET":
                    return 200, {
                        "active_leases": [
                            {"lease_id": "ls_1", "node": "gpu-workstation-1", "task_name": "idle-llm-serving"}
                        ]
                    }
                if path == "/api/leases/ls_1/release":
                    order.append("lease:release")
                    return 200, {"status": "RELEASED"}
                return 200, {}

            with (
                mock.patch.object(ctl, "run_gateway_hook", side_effect=fake_hook),
                mock.patch.object(ctl.subprocess, "run", side_effect=fake_run),
                mock.patch.object(ctl, "lease_api", side_effect=fake_lease_api),
            ):
                ctl.cmd_stop(argparse.Namespace(rm_container=False), cfg)

            self.assertEqual(order, ["hook:on_down", "docker:stop", "lease:release"])

    def test_yield_check_stops_when_preempted(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(td)
            overview = {
                "active_leases": [
                    {
                        "lease_id": "ls_spot",
                        "node": "gpu-workstation-1",
                        "task_name": "idle-llm-serving",
                        "status": "PREEMPTED",
                    }
                ]
            }
            with (
                mock.patch.object(ctl, "lease_api", return_value=(200, overview)),
                mock.patch.object(ctl, "docker_container_status", return_value="running"),
                mock.patch.object(ctl, "cmd_stop") as mock_stop,
            ):
                ctl.cmd_yield_check(argparse.Namespace(auto_renew_under_mins=0, renew_hours=2.0), cfg)
                mock_stop.assert_called_once()


if __name__ == "__main__":
    unittest.main()

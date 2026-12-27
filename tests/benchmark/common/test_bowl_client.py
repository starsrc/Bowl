"""Unit tests for tests/benchmark/common/bowl_client.py."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


BENCH_DIR = str(Path(__file__).resolve().parents[1])
if BENCH_DIR not in sys.path:
    sys.path.insert(0, BENCH_DIR)

from common.bowl_client import BowlClient, ResourceGuard, load_env_file


class LoadEnvFileTests(unittest.TestCase):
    def test_missing_file_returns_empty_dict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(load_env_file(Path(tmp) / "missing.env"), {})

    def test_parses_exports_quotes_comments_and_equals_in_value(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / "volumes.env"
            env_path.write_text(
                "\n".join(
                    [
                        "# comment line",
                        "",
                        "PLAIN=value",
                        'export DOUBLE_QUOTED="hello world"',
                        "SINGLE_QUOTED='foo=bar'",
                        "  SPACED_KEY  =  spaced_val  ",
                        "INVALID_LINE_WITHOUT_EQUALS",
                        "=empty_key_ignored",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            self.assertEqual(
                load_env_file(env_path),
                {
                    "PLAIN": "value",
                    "DOUBLE_QUOTED": "hello world",
                    "SINGLE_QUOTED": "foo=bar",
                    "SPACED_KEY": "spaced_val",
                },
            )


class BowlClientTests(unittest.TestCase):
    def setUp(self) -> None:
        self.client = BowlClient("/usr/local/bin/bowl", "/tmp/bowl/test.sock")

    def _mock_completed(
        self,
        stdout: str = "{}",
        stderr: str = "",
        returncode: int = 0,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(
            args=[],
            returncode=returncode,
            stdout=stdout,
            stderr=stderr,
        )

    def test_call_returns_four_tuple_and_parses_json(self) -> None:
        with patch("common.bowl_client.subprocess.run") as mock_run:
            mock_run.return_value = self._mock_completed(
                stdout='{"status": "ok"}',
                stderr="  warn  ",
                returncode=0,
            )
            data, elapsed_ms, rc, stderr = self.client.call(["health"])

        self.assertEqual(data, {"status": "ok"})
        self.assertGreaterEqual(elapsed_ms, 0.0)
        self.assertEqual(rc, 0)
        self.assertEqual(stderr, "warn")
        mock_run.assert_called_once_with(
            [
                "/usr/local/bin/bowl",
                "--config",
                "",
                "--socket",
                "/tmp/bowl/test.sock",
                "--json",
                "health",
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=600.0,
        )

    def test_call_raises_on_nonzero_when_check_true_and_returns_when_false(self) -> None:
        with patch("common.bowl_client.subprocess.run") as mock_run:
            mock_run.return_value = self._mock_completed(
                stdout="out",
                stderr="boom",
                returncode=2,
            )
            with self.assertRaises(RuntimeError) as ctx:
                self.client.call(["health"], check=True)
            self.assertIn("rc=2", str(ctx.exception))
            self.assertIn("boom", str(ctx.exception))

            raw, _, rc, stderr = self.client.call(["health"], check=False)
            self.assertEqual(raw, "out")
            self.assertEqual(rc, 2)
            self.assertEqual(stderr, "boom")

    def test_volume_and_resolve_commands(self) -> None:
        seen_cmds: list[list[str]] = []

        def fake_run(cmd: list[str], **_: object) -> subprocess.CompletedProcess[str]:
            seen_cmds.append(cmd)
            return self._mock_completed(stdout=json.dumps({"id": "vol-1"}))

        with patch("common.bowl_client.subprocess.run", side_effect=fake_run):
            self.assertEqual(self.client.resolve_ref("vol-1", "main"), {"id": "vol-1"})
            self.assertEqual(self.client.volume_inspect("vol-1"), {"id": "vol-1"})
            data, _ = self.client.volume_create_rootfs("v1", "ubuntu:24.04", 1024)
            self.assertEqual(data, {"id": "vol-1"})
            self.client.volume_create_rootfs("v2", "ubuntu:24.04", 0)
            self.client.volume_rm("vol-1", check=True)

        base = ["/usr/local/bin/bowl", "--config", "", "--socket", "/tmp/bowl/test.sock", "--json"]
        self.assertEqual(seen_cmds[0], base + ["volume", "resolve", "vol-1", "main"])
        self.assertEqual(seen_cmds[1], base + ["volume", "inspect", "vol-1"])
        self.assertEqual(
            seen_cmds[2],
            base
            + [
                "volume",
                "create",
                "--name",
                "v1",
                "--kind",
                "rootfs",
                "--image",
                "ubuntu:24.04",
                "--pull-policy",
                "never",
                "--max-bytes",
                "1024",
            ],
        )
        self.assertEqual(
            seen_cmds[3],
            base
            + [
                "volume",
                "create",
                "--name",
                "v2",
                "--kind",
                "rootfs",
                "--image",
                "ubuntu:24.04",
                "--pull-policy",
                "never",
            ],
        )
        self.assertEqual(seen_cmds[4], base + ["volume", "rm", "vol-1"])

    def test_sandbox_and_branch_command_flags(self) -> None:
        seen_cmds: list[list[str]] = []

        def fake_run(cmd: list[str], **_: object) -> subprocess.CompletedProcess[str]:
            seen_cmds.append(cmd)
            if "--json" in cmd:
                return self._mock_completed(stdout=json.dumps({"id": "sb-1"}))
            return self._mock_completed(stdout="exec-output\n")

        with patch("common.bowl_client.subprocess.run", side_effect=fake_run):
            self.client.branch_create("vol-1", "feat", "main")
            self.client.branch_rm("vol-1", "feat")
            sb, _ = self.client.sandbox_create(
                "vol-1",
                "feat",
                vcpu=4,
                mem_mib=2048,
                read_only=True,
                sb_id="sb-custom",
            )
            self.assertEqual(sb, {"id": "sb-1"})
            out, _ = self.client.sandbox_exec("sb-custom", "echo hi", timeout_arg="30s")
            self.assertEqual(out, "exec-output\n")
            self.client.volume_commit("vol-1", "checkpoint 1", branch="feat")
            self.client.volume_commit("vol-1", "default branch", author="bench")
            self.client.sandbox_fork(
                "sb-custom",
                "child-br",
                vcpu=2,
                mem_mib=512,
                read_only=True,
            )
            self.client.sandbox_rm("sb-custom")

        base_json = [
            "/usr/local/bin/bowl",
            "--config",
            "",
            "--socket",
            "/tmp/bowl/test.sock",
            "--json",
        ]
        base_raw = [
            "/usr/local/bin/bowl",
            "--config",
            "",
            "--socket",
            "/tmp/bowl/test.sock",
        ]
        self.assertEqual(seen_cmds[0], base_json + ["volume", "branch", "create", "vol-1", "feat", "main"])
        self.assertEqual(seen_cmds[1], base_json + ["volume", "branch", "rm", "vol-1", "feat"])
        self.assertEqual(
            seen_cmds[2],
            base_json
            + [
                "sandbox",
                "create",
                "--volume",
                "vol-1",
                "--branch",
                "feat",
                "--vcpu",
                "4",
                "--mem",
                "2048",
                "--ro",
                "--id",
                "sb-custom",
            ],
        )
        self.assertEqual(
            seen_cmds[3],
            base_raw + ["sandbox", "exec", "sb-custom", "--timeout", "30s", "--", "sh", "-c", "echo hi"],
        )
        self.assertEqual(
            seen_cmds[4],
            base_json + ["volume", "commit", "vol-1", "--branch", "feat", "-m", "checkpoint 1"],
        )
        self.assertEqual(
            seen_cmds[5],
            base_json + ["volume", "commit", "vol-1", "-m", "default branch", "--author", "bench"],
        )
        self.assertEqual(
            seen_cmds[6],
            base_json
            + [
                "sandbox",
                "fork",
                "sb-custom",
                "--branch",
                "child-br",
                "--vcpu",
                "2",
                "--mem",
                "512",
                "--ro",
            ],
        )
        self.assertEqual(seen_cmds[7], base_json + ["sandbox", "rm", "sb-custom"])


class ResourceGuardTests(unittest.TestCase):
    def test_cleanup_all_runs_in_reverse_order_sandboxes_then_branches_then_volumes(self) -> None:
        calls: list[tuple[str, ...]] = []

        class FakeClient:
            def sandbox_rm(self, sb_id: str, *, check: bool = False) -> float:
                calls.append(("sandbox_rm", sb_id, str(check)))
                return 1.0

            def branch_rm(self, vol_id: str, branch: str, *, check: bool = False) -> float:
                calls.append(("branch_rm", vol_id, branch, str(check)))
                return 1.0

            def volume_rm(self, vol_id: str, *, check: bool = False) -> float:
                calls.append(("volume_rm", vol_id, str(check)))
                return 1.0

        guard = ResourceGuard(FakeClient(), max_workers=1)  # type: ignore[arg-type]
        guard.add_volume("vol-1")
        guard.add_volume("vol-2")
        guard.add_branch("vol-1", "br-1")
        guard.add_branch("vol-1", "br-2")
        guard.add_sandbox("sb-1")
        guard.add_sandbox("sb-2")
        guard.add_sandbox("sb-3")

        # Removing tracked resources before cleanup skips them.
        guard.remove_sandbox("sb-2")
        guard.remove_branch("vol-1", "br-1")
        guard.remove_volume("vol-1")

        guard.cleanup_all()

        self.assertEqual(
            calls,
            [
                ("sandbox_rm", "sb-3", "False"),
                ("sandbox_rm", "sb-1", "False"),
                ("branch_rm", "vol-1", "br-2", "False"),
                ("volume_rm", "vol-2", "False"),
            ],
        )

        # Second cleanup_all is a no-op because tracked lists were cleared.
        calls.clear()
        guard.cleanup_all()
        self.assertEqual(calls, [])

    def test_cleanup_all_skips_volume_calls_when_none_registered(self) -> None:
        calls: list[str] = []

        class FakeClient:
            def sandbox_rm(self, sb_id: str, *, check: bool = False) -> float:
                calls.append(f"sb:{sb_id}")
                return 1.0

            def branch_rm(self, vol_id: str, branch: str, *, check: bool = False) -> float:
                calls.append(f"br:{vol_id}:{branch}")
                return 1.0

            def volume_rm(self, vol_id: str, *, check: bool = False) -> float:
                calls.append(f"vol:{vol_id}")
                return 1.0

        guard = ResourceGuard(FakeClient(), max_workers=4)  # type: ignore[arg-type]
        guard.add_branch("vol-1", "b1")
        guard.add_sandbox("sb-1")
        guard.add_sandbox("sb-2")

        guard.cleanup_all()

        self.assertEqual(set(calls[:2]), {"sb:sb-1", "sb:sb-2"})
        self.assertEqual(calls[2:], ["br:vol-1:b1"])
        self.assertFalse(any(c.startswith("vol:") for c in calls))


if __name__ == "__main__":
    unittest.main()

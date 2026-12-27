"""Shared Bowl CLI client, env loader, and resource cleanup guard for benchmarks."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import threading
import time
from typing import Any


def load_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k:
            values[k] = v
    return values


class BowlClient:
    def __init__(self, bowl_bin: str, socket_path: str) -> None:
        self.bowl_bin = bowl_bin
        self.socket_path = socket_path

    def _base_cmd(self, json_out: bool = True) -> list[str]:
        cmd = [self.bowl_bin, "--config", "", "--socket", self.socket_path]
        if json_out:
            cmd.append("--json")
        return cmd

    def call(
        self,
        args: list[str],
        *,
        json_out: bool = True,
        timeout_s: float = 600.0,
        check: bool = True,
    ) -> tuple[Any, float, int, str]:
        cmd = self._base_cmd(json_out=json_out) + args
        t0 = time.perf_counter()
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_s,
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"command failed (rc={proc.returncode}): {' '.join(cmd)}\n"
                f"stdout: {proc.stdout.strip()}\nstderr: {proc.stderr.strip()}"
            )
        parsed: Any = proc.stdout
        if json_out and proc.returncode == 0 and proc.stdout.strip():
            parsed = json.loads(proc.stdout)
        return parsed, elapsed_ms, proc.returncode, proc.stderr.strip()

    def health(self) -> dict[str, Any]:
        data, _, _, _ = self.call(["health"])
        return data

    def resolve_ref(self, vol_id: str, ref: str) -> dict[str, Any]:
        data, _, _, _ = self.call(["volume", "resolve", vol_id, ref])
        return data

    def volume_inspect(self, vol_id: str) -> dict[str, Any]:
        data, _, _, _ = self.call(["volume", "inspect", vol_id])
        return data

    def volume_create_rootfs(
        self,
        name: str,
        image_ref: str,
        max_bytes: int,
    ) -> tuple[dict[str, Any], float]:
        args = [
            "volume",
            "create",
            "--name",
            name,
            "--kind",
            "rootfs",
            "--image",
            image_ref,
            "--pull-policy",
            "never",
        ]
        if max_bytes > 0:
            args += ["--max-bytes", str(max_bytes)]
        data, ms, _, _ = self.call(args)
        return data, ms

    def volume_rm(self, vol_id: str, *, check: bool = False) -> float:
        _, ms, _, _ = self.call(["volume", "rm", vol_id], check=check)
        return ms

    def branch_create(
        self, vol_id: str, branch: str, from_ref: str = "main"
    ) -> tuple[dict[str, Any], float]:
        data, ms, _, _ = self.call(["volume", "branch", "create", vol_id, branch, from_ref])
        return data, ms

    def branch_rm(self, vol_id: str, branch: str, *, check: bool = False) -> float:
        _, ms, _, _ = self.call(["volume", "branch", "rm", vol_id, branch], check=check)
        return ms

    def sandbox_create(
        self,
        vol_id: str,
        branch: str,
        *,
        vcpu: int,
        mem_mib: int,
        read_only: bool = False,
        sb_id: str | None = None,
    ) -> tuple[dict[str, Any], float]:
        args = [
            "sandbox",
            "create",
            "--volume",
            vol_id,
            "--branch",
            branch,
            "--vcpu",
            str(vcpu),
            "--mem",
            str(mem_mib),
        ]
        if read_only:
            args.append("--ro")
        if sb_id:
            args += ["--id", sb_id]
        data, ms, _, _ = self.call(args)
        return data, ms

    def sandbox_exec(
        self,
        sb_id: str,
        shell_script: str,
        *,
        timeout_arg: str = "0",
    ) -> tuple[str, float]:
        out, ms, _, _ = self.call(
            ["sandbox", "exec", sb_id, "--timeout", timeout_arg, "--", "sh", "-c", shell_script],
            json_out=False,
        )
        return out, ms

    def volume_commit(
        self,
        vol_id: str,
        message: str = "",
        *,
        branch: str | None = None,
        author: str | None = None,
    ) -> tuple[dict[str, Any], float]:
        args = ["volume", "commit", vol_id]
        if branch:
            args += ["--branch", branch]
        if message:
            args += ["-m", message]
        if author:
            args += ["--author", author]
        data, ms, _, _ = self.call(args)
        return data, ms

    def sandbox_fork(
        self,
        sb_id: str,
        new_branch: str,
        *,
        vcpu: int,
        mem_mib: int,
        read_only: bool = False,
    ) -> tuple[dict[str, Any], float]:
        args = [
            "sandbox",
            "fork",
            sb_id,
            "--branch",
            new_branch,
            "--vcpu",
            str(vcpu),
            "--mem",
            str(mem_mib),
        ]
        if read_only:
            args.append("--ro")
        data, ms, _, _ = self.call(args)
        return data, ms

    def sandbox_rm(self, sb_id: str, *, check: bool = False) -> float:
        _, ms, _, _ = self.call(["sandbox", "rm", sb_id], check=check)
        return ms


class ResourceGuard:
    """Tracks temporary sandboxes, branches, and volumes for guaranteed reverse cleanup."""

    def __init__(self, client: BowlClient, max_workers: int = 8) -> None:
        self.client = client
        self.max_workers = max_workers
        self._lock = threading.Lock()
        self.sandboxes: list[str] = []
        self.branches: list[tuple[str, str]] = []
        self.volumes: list[str] = []

    def add_sandbox(self, sb_id: str) -> None:
        with self._lock:
            self.sandboxes.append(sb_id)

    def remove_sandbox(self, sb_id: str) -> None:
        with self._lock:
            if sb_id in self.sandboxes:
                self.sandboxes.remove(sb_id)

    def add_branch(self, vol_id: str, branch: str) -> None:
        with self._lock:
            self.branches.append((vol_id, branch))

    def remove_branch(self, vol_id: str, branch: str) -> None:
        with self._lock:
            if (vol_id, branch) in self.branches:
                self.branches.remove((vol_id, branch))

    def add_volume(self, vol_id: str) -> None:
        with self._lock:
            self.volumes.append(vol_id)

    def remove_volume(self, vol_id: str) -> None:
        with self._lock:
            if vol_id in self.volumes:
                self.volumes.remove(vol_id)

    def cleanup_all(self) -> None:
        with self._lock:
            sbs = list(reversed(self.sandboxes))
            brs = list(reversed(self.branches))
            vols = list(reversed(self.volumes))
            self.sandboxes.clear()
            self.branches.clear()
            self.volumes.clear()

        if sbs:
            with ThreadPoolExecutor(max_workers=min(self.max_workers, len(sbs))) as pool:
                list(pool.map(lambda s: self.client.sandbox_rm(s, check=False), sbs))
        for vol_id, br in brs:
            self.client.branch_rm(vol_id, br, check=False)
        for vol_id in vols:
            self.client.volume_rm(vol_id, check=False)

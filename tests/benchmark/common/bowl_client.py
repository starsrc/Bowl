"""Shared Bowl CLI client, metrics/duration helpers, and resource cleanup guard."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import http.client
import json
from pathlib import Path
import re
import socket
import subprocess
import threading
import time
from typing import Any
import urllib.error
import urllib.request


_DURATION_TOKEN_RE = re.compile(r"(\d+(?:\.\d+)?)(ns|us|µs|μs|ms|s|m|h)")
_DURATION_UNIT_S = {
    "ns": 1e-9,
    "us": 1e-6,
    "µs": 1e-6,
    "μs": 1e-6,
    "ms": 1e-3,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
}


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


def parse_go_duration_s(raw: str | None, default_s: float = 0.0) -> float:
    """Parse a Go duration string (e.g. '30s', '500ms', '1m30s', '0') into seconds."""
    if raw is None:
        return default_s
    text = raw.strip()
    if not text:
        return default_s
    if text in ("0", "0s", "0ms", "0m", "0h"):
        return 0.0
    try:
        return float(text)
    except ValueError:
        pass
    pos = 0
    total = 0.0
    for m in _DURATION_TOKEN_RE.finditer(text):
        if m.start() != pos:
            return default_s
        total += float(m.group(1)) * _DURATION_UNIT_S[m.group(2)]
        pos = m.end()
    if pos != len(text):
        return default_s
    return total


def detect_bowl_commit(repo_root: Path) -> str:
    sha_file = repo_root / ".bench_git_sha"
    if sha_file.is_file():
        val = sha_file.read_text(encoding="utf-8").strip()
        if val:
            return val
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "rev-parse", "--short=12", "HEAD"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5.0,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    except Exception:
        pass
    return "unknown"


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 5.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


def fetch_metrics_text(admin_addr: str, timeout_s: float = 5.0) -> str | None:
    """Fetch raw Prometheus exposition text from bowld's admin /metrics endpoint."""
    addr = (admin_addr or "").strip()
    if not addr:
        return None
    try:
        if addr.startswith("unix://"):
            conn = _UnixHTTPConnection(addr[len("unix://") :], timeout=timeout_s)
            try:
                conn.request("GET", "/metrics")
                resp = conn.getresponse()
                if resp.status != 200:
                    return None
                return resp.read().decode("utf-8", errors="replace")
            finally:
                conn.close()
        url = addr if addr.startswith(("http://", "https://")) else f"http://{addr}"
        if not url.endswith("/metrics"):
            url = url.rstrip("/") + "/metrics"
        with urllib.request.urlopen(url, timeout=timeout_s) as resp:
            if getattr(resp, "status", 200) != 200:
                return None
            return resp.read().decode("utf-8", errors="replace")
    except Exception:
        return None


def _parse_prom_labels(raw: str) -> dict[str, str]:
    labels: dict[str, str] = {}
    i = 0
    n = len(raw)
    while i < n:
        while i < n and raw[i] in " \t,":
            i += 1
        if i >= n:
            break
        eq = raw.find("=", i)
        if eq == -1:
            break
        key = raw[i:eq].strip()
        i = eq + 1
        while i < n and raw[i] in " \t":
            i += 1
        if i >= n or raw[i] != '"':
            break
        i += 1
        chars: list[str] = []
        while i < n:
            ch = raw[i]
            if ch == "\\" and i + 1 < n:
                nxt = raw[i + 1]
                chars.append("\n" if nxt == "n" else nxt)
                i += 2
            elif ch == '"':
                i += 1
                break
            else:
                chars.append(ch)
                i += 1
        if key:
            labels[key] = "".join(chars)
    return labels


def parse_prometheus_samples(
    text: str | None,
) -> list[tuple[str, dict[str, str], float]]:
    """Parse Prometheus exposition text into (metric_name, labels, value) tuples."""
    if not text:
        return []
    out: list[tuple[str, dict[str, str], float]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        i = 0
        n = len(line)
        while i < n and line[i] not in " \t{":
            i += 1
        if i == 0:
            continue
        name = line[:i]
        labels: dict[str, str] = {}
        if i < n and line[i] == "{":
            i += 1
            start = i
            in_q = False
            esc = False
            while i < n:
                ch = line[i]
                if in_q:
                    if esc:
                        esc = False
                    elif ch == "\\":
                        esc = True
                    elif ch == '"':
                        in_q = False
                else:
                    if ch == '"':
                        in_q = True
                    elif ch == "}":
                        break
                i += 1
            if i >= n or line[i] != "}":
                continue
            labels = _parse_prom_labels(line[start:i])
            i += 1
        rest = line[i:].strip()
        if not rest:
            continue
        try:
            val = float(rest.split()[0])
        except ValueError:
            continue
        out.append((name, labels, val))
    return out


def metric_present(
    samples: list[tuple[str, dict[str, str], float]],
    name: str,
) -> bool:
    return any(n == name for n, _, _ in samples)


def metric_sum(
    samples: list[tuple[str, dict[str, str], float]],
    name: str,
    **label_filter: str,
) -> float:
    total = 0.0
    for n, labels, val in samples:
        if n != name:
            continue
        if all(labels.get(k) == v for k, v in label_filter.items()):
            total += val
    return total


def make_semantic(
    name: str,
    passed: bool,
    expected: str,
    observed: str,
    evidence: str = "",
) -> dict[str, Any]:
    return {
        "name": name,
        "passed": bool(passed),
        "expected": expected,
        "observed": observed,
        "evidence": evidence,
    }


def format_semantics_markdown(semantics: list[dict[str, Any]]) -> list[str]:
    passed = sum(1 for s in semantics if s.get("passed"))
    total = len(semantics)
    lines = [
        f"### Semantics & Invariants ({passed}/{total} passed)",
        "",
        "| Invariant | Result | Expected | Observed | Evidence |",
        "| :--- | :--- | :--- | :--- | :--- |",
    ]
    for item in semantics:
        badge = "PASS" if item.get("passed") else "**FAIL**"
        exp = str(item.get("expected", "")).replace("|", "\\|")
        obs = str(item.get("observed", "")).replace("|", "\\|")
        ev = str(item.get("evidence", "")).replace("|", "\\|") or "—"
        lines.append(f"| `{item.get('name', '')}` | {badge} | {exp} | {obs} | {ev} |")
    lines.append("")
    return lines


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

    def branch_inspect(self, vol_id: str, branch: str) -> dict[str, Any]:
        data, _, _, _ = self.call(["volume", "branch", "inspect", vol_id, branch])
        return data

    def branch_rm(self, vol_id: str, branch: str, *, check: bool = False) -> float:
        _, ms, _, _ = self.call(["volume", "branch", "rm", vol_id, branch], check=check)
        return ms

    def volume_fs_cat(
        self,
        vol_id: str,
        path: str,
        *,
        ref: str = "",
        timeout_s: float = 120.0,
        check: bool = True,
    ) -> tuple[bytes, int, str]:
        args = ["volume", "fs", "cat", vol_id, path]
        if ref:
            args += ["--ref", ref]
        cmd = self._base_cmd(json_out=False) + args
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=False,
            timeout=timeout_s,
        )
        stderr = (
            proc.stderr.decode("utf-8", errors="replace").strip()
            if isinstance(proc.stderr, bytes)
            else str(proc.stderr).strip()
        )
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"command failed (rc={proc.returncode}): {' '.join(cmd)}\nstderr: {stderr}"
            )
        return proc.stdout, proc.returncode, stderr

    def sandbox_create(
        self,
        vol_id: str,
        branch: str = "",
        *,
        commit_id: str = "",
        vcpu: int,
        mem_mib: int,
        read_only: bool = False,
        sb_id: str | None = None,
    ) -> tuple[dict[str, Any], float]:
        if branch and commit_id:
            raise ValueError("sandbox_create accepts either branch or commit_id, not both")
        args = [
            "sandbox",
            "create",
            "--volume",
            vol_id,
        ]
        if commit_id:
            args += ["--commit", commit_id]
        elif branch:
            args += ["--branch", branch]
        args += [
            "--vcpu",
            str(vcpu),
            "--mem",
            str(mem_mib),
        ]
        if read_only and not commit_id:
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

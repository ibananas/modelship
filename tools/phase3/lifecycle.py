"""Regression scenarios for daemon sessions and interrupted worker frames."""

from __future__ import annotations

import json
import os
import pty
import signal
import socket
import sqlite3
import subprocess
import time
from pathlib import Path
from typing import Any


def wait_until(check, description: str, timeout: float = 10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.02)
    raise AssertionError(f"timed out: {description}")


def v1_health(home: Path) -> int:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.settimeout(2)
        stream.connect(str(home / "daemon-v1.sock"))
        stream.sendall(
            json.dumps(
                {
                    "protocol_version": 8,
                    "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "method": "daemon.health",
                    "params": {},
                }
            ).encode()
            + b"\n"
        )
        with stream.makefile("rb") as reader:
            response = json.loads(reader.readline(1024 * 1024))
    return int(response["result"]["data"]["daemon_pid"])


def test_v1_autostart_survives_terminal_hangup(harness: Any) -> None:
    fixture = {
        "huggingface": {
            "revision": "session-fixture",
            "files": [
                {"relative_path": "config.json", "content": "{}"},
                {"relative_path": "model.bin", "content": "verified weights"},
            ],
        }
    }
    with harness.case(fixture) as (home, calls, environment):
        environment.pop("MODELSHIP_LEGACY_CLI", None)
        environment["MODELSHIP_V1_FAKE_STEP_MS"] = "1"
        release = home.parent / "download.release"
        fixture["huggingface"]["download_release_file"] = str(release)
        Path(environment["MODELSHIP_ADAPTER_FIXTURE"]).write_text(json.dumps(fixture))
        observer, master = pty.fork()
        if observer == 0:
            os.execve(
                harness.modelship,
                [
                    str(harness.modelship),
                    "pull",
                    "huggingface:owner/session",
                    "--to",
                    str(home / "storage"),
                    "--json",
                ],
                environment,
            )
        daemon = None
        try:
            wait_until(
                lambda: calls.exists() and '"download_waiting"' in calls.read_text(),
                "worker reaches its download barrier",
            )
            daemon = v1_health(home)
            assert os.getsid(observer) == observer
            assert os.getpgid(observer) == observer
            assert os.getsid(daemon) == daemon
            assert os.getpgid(daemon) == daemon
            with sqlite3.connect(home / "registry-v2.db") as registry:
                task_id, status = registry.execute(
                    "SELECT task_id, status FROM tasks"
                ).fetchone()
            assert status == "downloading"
            os.close(master)
            master = -1
            wait_until(
                lambda: os.waitpid(observer, os.WNOHANG)[0], "hung-up observer exits"
            )
            observer = 0
            assert v1_health(home) == daemon
            duplicate = subprocess.run(
                [str(harness.modelshipd), "--v1", "--home", str(home)],
                env=environment,
                capture_output=True,
                timeout=5,
                check=False,
            )
            assert duplicate.returncode == 0, duplicate.stderr
            assert v1_health(home) == daemon
            release.touch()
            result = harness.run_cli(
                home, ["task", "--task-id", task_id, "--watch", "--json"], environment
            )
            terminal = json.loads(result.stdout.splitlines()[-1])
            assert terminal["type"] == "task_completed", result.stdout
            target = Path(terminal["data"]["task"]["target_path"])
            assert (target / "model.bin").read_bytes() == b"verified weights"
            assert v1_health(home) == daemon
            stopped = subprocess.run(
                [str(harness.modelshipd), "--home", str(home), "__shutdown-existing"],
                env=environment,
                capture_output=True,
                timeout=15,
                check=False,
            )
            assert stopped.returncode == 0, stopped.stderr
            assert not (home / "daemon-v1.sock").exists()
            daemon = None
        finally:
            if master != -1:
                os.close(master)
            if observer:
                try:
                    os.kill(observer, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                os.waitpid(observer, 0)
            if daemon is not None:
                try:
                    os.kill(daemon, signal.SIGKILL)
                except ProcessLookupError:
                    pass


# A valid protocol worker splits Ready and waits for the test to observe a
# persisted daemon heartbeat before releasing the rest of that same frame.
SPLIT_WORKER = """
import hashlib, json, os, sys, time
from pathlib import Path
request = json.loads(sys.stdin.readline())
def event(sequence, kind, **fields):
    return dict(protocol_version=2, request_id=request["request_id"], sequence=sequence, type=kind, **fields)
ready = event(0, "ready", runtime=dict(python_version="3.10.20", dependencies={}))
if request["operation"] == "resolve":
    print(json.dumps(ready), flush=True)
    print(json.dumps(event(1, "resolved", revision="split-frame", total_bytes=7, files=[dict(relative_path="model.bin", size_bytes=7, checksum_kind="sha256", checksum_value=hashlib.sha256(b"payload").hexdigest(), source_etag=None)])), flush=True)
else:
    frame = json.dumps(ready)
    split = len(frame) // 2
    sys.stdout.write(frame[:split]); sys.stdout.flush()
    Path(os.environ["SPLIT_WRITTEN"]).touch()
    deadline = time.monotonic() + 20
    while not Path(os.environ["SPLIT_RELEASE"]).exists():
        if time.monotonic() > deadline:
            raise RuntimeError("split-frame barrier timed out")
        time.sleep(0.01)
    sys.stdout.write(frame[split:] + "\\n"); sys.stdout.flush()
    destination = Path(request["destination"])
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "model.bin").write_bytes(b"payload")
    print(json.dumps(event(1, "completed", destination=str(destination), bytes_downloaded=7, files_downloaded=1)), flush=True)
"""


def test_legacy_half_frame_survives_heartbeat(harness: Any) -> None:
    with harness.case({}) as (home, _calls, environment):
        worker = home.parent / "split-worker"
        worker.write_text(f"#!{harness.worker_python}\n" + SPLIT_WORKER)
        worker.chmod(0o700)
        written = home.parent / "split.written"
        release = home.parent / "split.release"
        environment.update(
            MODELSHIP_WORKER_PYTHON=str(worker),
            SPLIT_WRITTEN=str(written),
            SPLIT_RELEASE=str(release),
        )
        submitted = json.loads(harness.pull(home, environment).stdout)
        task_id = submitted["task_id"]
        wait_until(written.exists, "worker writes first half of Ready")
        first = harness.task_info(home, task_id, environment)["last_heartbeat_at"]
        wait_until(
            lambda: (
                harness.task_info(home, task_id, environment)["last_heartbeat_at"]
                != first
            ),
            "heartbeat persists while worker frame is incomplete",
        )
        release.touch()
        task = harness.wait_for_terminal(home, task_id, environment)
        assert task["bytes_downloaded"] == 7
        model = harness.model_info(home, submitted["model_id"], environment)
        assert (Path(model["final_path"]) / "model.bin").read_bytes() == b"payload"

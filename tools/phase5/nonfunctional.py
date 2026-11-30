#!/usr/bin/env python3
"""Linux non-functional acceptance gates for the ModelShip MVP."""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import pty
import re
import select
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from types import ModuleType
from typing import Any


def load_phase2() -> ModuleType:
    path = Path(__file__).resolve().parents[1] / "phase2" / "e2e.py"
    spec = importlib.util.spec_from_file_location("modelship_phase2_e2e", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load stage 2 harness: {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


PHASE2 = load_phase2()
AcceptanceError = PHASE2.AcceptanceError
Harness = PHASE2.Harness
assert_equal = PHASE2.assert_equal
snapshot_statuses = PHASE2.snapshot_statuses

RSS_LIMIT_KIB = 50 * 1024
IDLE_SAMPLE_SECONDS = 2.0
IDLE_CPU_LIMIT_SECONDS = 0.10
LIST_RECORD_COUNT = 10_000
LIST_FIRST_BYTE_LIMIT_SECONDS = 5.0
LIST_TOTAL_LIMIT_SECONDS = 10.0
LIST_PAGE_TRAVERSAL_LIMIT_SECONDS = 10.0
LIST_RSS_LIMIT_KIB = 128 * 1024
LIST_HEALTH_LIMIT_SECONDS = 1.0
P19_TARGET_LOOKUP_BASELINE_SECONDS = 0.576
P19_LIST_FIRST_BYTE_BASELINE_SECONDS = 3.563
P19_LIST_TOTAL_BASELINE_SECONDS = 3.574
P19_LIST_CLI_RSS_BASELINE_KIB = 30 * 1024
P19_LIST_DAEMON_RSS_BASELINE_KIB = int(27.3 * 1024)
P20_REGRESSION_LIMIT = 1.20
TARGET_LOOKUP_LIMIT_SECONDS = P19_TARGET_LOOKUP_BASELINE_SECONDS * P20_REGRESSION_LIMIT
SHORT_SELECTOR_FIRST_BYTE_LIMIT_SECONDS = (
    P19_LIST_FIRST_BYTE_BASELINE_SECONDS * P20_REGRESSION_LIMIT
)
SHORT_SELECTOR_TOTAL_LIMIT_SECONDS = (
    P19_LIST_TOTAL_BASELINE_SECONDS * P20_REGRESSION_LIMIT
)
SHORT_SELECTOR_CLI_RSS_LIMIT_KIB = int(
    P19_LIST_CLI_RSS_BASELINE_KIB * P20_REGRESSION_LIMIT
)
SHORT_SELECTOR_DAEMON_RSS_LIMIT_KIB = int(
    P19_LIST_DAEMON_RSS_BASELINE_KIB * P20_REGRESSION_LIMIT
)
PROGRESS_DISPLAY_LIMIT_SECONDS = 1.0
TTY_PROGRESS_BAR_WIDTH = 28
ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
ANSI_CSI = re.compile(rb"\x1b\[[0-?]*[ -/]*[@-~]")
IPC_PROTOCOL_VERSION = 8


def proc_rss_kib(pid: int) -> int:
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    raise AcceptanceError(f"VmRSS is missing for daemon pid {pid}")


def proc_cpu_seconds(pid: int) -> float:
    raw = Path(f"/proc/{pid}/stat").read_text()
    fields = raw[raw.rfind(")") + 2 :].split()
    ticks = int(fields[11]) + int(fields[12])
    return ticks / float(os.sysconf("SC_CLK_TCK"))


def test_idle_resources(harness: Any) -> tuple[int, float]:
    with harness.isolated_home() as home:
        environment = harness.environment(home)
        harness.run_cli(home, ["list", "--json"], environment=environment)
        pid = int(harness.health(home)["daemon_pid"])
        rss_kib = proc_rss_kib(pid)
        cpu_before = proc_cpu_seconds(pid)
        time.sleep(IDLE_SAMPLE_SECONDS)
        cpu_used = proc_cpu_seconds(pid) - cpu_before
        if rss_kib > RSS_LIMIT_KIB:
            raise AcceptanceError(
                f"idle daemon RSS is {rss_kib} KiB, limit is {RSS_LIMIT_KIB} KiB"
            )
        if cpu_used > IDLE_CPU_LIMIT_SECONDS:
            raise AcceptanceError(
                f"idle daemon used {cpu_used:.3f}s CPU over {IDLE_SAMPLE_SECONDS:.1f}s"
            )
        return rss_kib, cpu_used


def interrupt_watch(
    harness: Any,
    home: Path,
    task_id: str,
    environment: dict[str, str],
) -> None:
    process = subprocess.Popen(
        [str(harness.modelship), "task", "watch", task_id, "--json"],
        cwd=home.parent,
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    assert process.stdout is not None
    ready, _, _ = select.select([process.stdout], [], [], 2)
    if not ready:
        process.kill()
        process.communicate(timeout=2)
        raise AcceptanceError("watch did not return an initial task snapshot")
    first_line = process.stdout.readline()
    if json.loads(first_line).get("type") != "task_snapshot":
        process.kill()
        process.communicate(timeout=2)
        raise AcceptanceError(f"watch returned an unexpected frame: {first_line}")
    process.send_signal(signal.SIGINT)
    _, stderr = process.communicate(timeout=3)
    assert_equal(process.returncode, 130, "watch Ctrl+C exit code")
    if task_id not in stderr:
        raise AcceptanceError("watch detach diagnostic omitted the task ID")


def test_twenty_watch_reconnections(harness: Any) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES=str(32 * 1024 * 1024),
            MODELSHIP_FAKE_STEP_BYTES=str(64 * 1024),
            MODELSHIP_FAKE_INTERVAL_MS="20",
        )
        model_id, task_id, _ = harness.pull_detached(
            home, "Qwen/Qwen3.6-27B", environment
        )
        harness.wait_for_status(home, task_id, {"downloading"}, environment)
        for _ in range(20):
            interrupt_watch(harness, home, task_id, environment)
            task = harness.task_info(home, task_id, environment)
            if task["status"] != "downloading":
                raise AcceptanceError(
                    f"task left downloading during 20 reconnects: {task['status']}"
                )
        responses = harness.watch(home, task_id, environment)
        assert_equal(snapshot_statuses(responses)[-1], "completed", "reattached task")
        assert_completed_snapshot(
            harness, home, environment, model_id, task_id, 32 * 1024 * 1024
        )


def drain_pty(master: int) -> bytes:
    chunks = []
    while True:
        ready, _, _ = select.select([master], [], [], 0)
        if not ready:
            break
        try:
            chunk = os.read(master, 65_536)
        except OSError:
            break
        if not chunk:
            break
        chunks.append(chunk)
    return b"".join(chunks)


def test_tty_progress_latency(harness: Any) -> float:
    total_bytes = 4 * 1024 * 1024
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES=str(total_bytes),
            MODELSHIP_FAKE_STEP_BYTES=str(64 * 1024),
            MODELSHIP_FAKE_INTERVAL_MS="100",
            TERM="xterm-256color",
            CLICOLOR="1",
        )
        _, task_id, _ = harness.pull_detached(home, "Qwen/Qwen3.6-27B", environment)
        task = harness.wait_for_status(home, task_id, {"downloading"}, environment)
        payload = Path(task["temp_path"]) / "payload.bin"
        master, slave = pty.openpty()
        process = subprocess.Popen(
            [str(harness.modelship), "task", "watch", task_id],
            cwd=home.parent,
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=slave,
            stderr=slave,
            close_fds=True,
        )
        os.close(slave)
        try:
            ready, _, _ = select.select([master], [], [], 2)
            if not ready:
                raise AcceptanceError("TTY watch did not render its initial snapshot")
            drain_pty(master)
            previous_size = payload.stat().st_size if payload.exists() else 0
            change_deadline = time.monotonic() + 2
            changed_size = previous_size
            while time.monotonic() < change_deadline:
                changed_size = payload.stat().st_size if payload.exists() else 0
                if changed_size > previous_size:
                    break
                time.sleep(0.01)
            if changed_size <= previous_size:
                raise AcceptanceError(
                    "fake payload did not change during TTY latency test"
                )
            changed_at = time.monotonic()
            minimum_percent = changed_size * 100 / total_bytes
            output = b""
            while time.monotonic() - changed_at <= PROGRESS_DISPLAY_LIMIT_SECONDS:
                ready, _, _ = select.select([master], [], [], 0.05)
                if ready:
                    output += os.read(master, 65_536)
                    percentages = [
                        float(value)
                        for value in re.findall(rb"([0-9]+\.[0-9])%", output)
                    ]
                    if any(value >= minimum_percent for value in percentages):
                        latency = time.monotonic() - changed_at
                        break
            else:
                raise AcceptanceError(
                    "TTY progress did not reflect a payload change within 1 second"
                )
            if b"\x1b[32m" not in output or b"\x1b[38;5;8m" not in output:
                raise AcceptanceError(
                    "TTY progress did not color downloaded and remaining segments"
                )
            plain_output = ANSI_CSI.sub(b"", output)
            if ("━" * TTY_PROGRESS_BAR_WIDTH).encode() not in plain_output:
                raise AcceptanceError("TTY progress track is not visually continuous")
            if "╸".encode() in plain_output:
                raise AcceptanceError(
                    "TTY progress retained the old broken boundary glyph"
                )
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
            process.wait(timeout=3)
            os.close(master)
        assert_equal(process.returncode, 130, "TTY watch Ctrl+C exit code")
        harness.wait_for_status(home, task_id, {"completed"}, environment, timeout=10)
        return latency


def test_progress_persistence_rate(harness: Any) -> tuple[int, float]:
    total_bytes = 4 * 1024 * 1024
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES=str(total_bytes),
            MODELSHIP_FAKE_STEP_BYTES=str(64 * 1024),
            MODELSHIP_FAKE_INTERVAL_MS="100",
        )
        model_id, task_id, _ = harness.pull_detached(
            home, "Qwen/Qwen3.6-27B", environment
        )
        harness.wait_for_status(home, task_id, {"downloading"}, environment)
        connection = sqlite3.connect(home / "models.db", timeout=1)
        updates: list[float] = []
        last_version: int | None = None
        last_bytes: int | None = None
        deadline = time.monotonic() + 10
        try:
            while time.monotonic() < deadline:
                row = connection.execute(
                    "SELECT status, state_version, bytes_downloaded "
                    "FROM pull_tasks WHERE task_id = ?",
                    (task_id,),
                ).fetchone()
                if row is None:
                    raise AcceptanceError("progress task disappeared from Registry")
                status, version, downloaded = str(row[0]), int(row[1]), int(row[2])
                if last_version is None:
                    last_version, last_bytes = version, downloaded
                elif status == "downloading" and downloaded != last_bytes:
                    updates.extend([time.monotonic()] * max(1, version - last_version))
                    last_version, last_bytes = version, downloaded
                else:
                    last_version, last_bytes = version, downloaded
                if status != "downloading":
                    break
                time.sleep(0.02)
        finally:
            connection.close()
        if len(updates) < 2:
            raise AcceptanceError(
                f"observed too few persisted progress updates: {len(updates)}"
            )
        maximum_rate = max(
            sum(start <= observed < start + 1 for observed in updates)
            for start in updates
        )
        if maximum_rate > 2:
            raise AcceptanceError(
                f"progress caused {maximum_rate} SQLite transactions in a one-second window"
            )
        harness.wait_for_status(home, task_id, {"completed"}, environment, timeout=10)
        assert_completed_snapshot(
            harness, home, environment, model_id, task_id, total_bytes
        )
        elapsed = updates[-1] - updates[0] if len(updates) > 1 else 0.0
        return maximum_rate, elapsed


def assert_completed_snapshot(
    harness: Any,
    home: Path,
    environment: dict[str, str],
    model_id: str,
    task_id: str,
    expected_bytes: int,
) -> None:
    task = harness.task_info(home, task_id, environment)
    assert_equal(task["status"], "completed", "completed task status")
    final_path = Path(task["final_path"])
    payload = final_path / "payload.bin"
    if not final_path.is_dir() or payload.stat().st_size != expected_bytes:
        raise AcceptanceError("completed task does not have its verified final payload")
    result = harness.run_cli(
        home, ["info", model_id, "--json"], environment=environment
    )
    model = json.loads(result.stdout)["model"]
    assert_equal(model["verification_status"], "verified", "model verification")
    assert_equal(model["file_count"], 1, "model file count")
    assert_equal(model["size_bytes"], expected_bytes, "model size")
    assert_equal(len(model["files"]), 1, "manifest file count")
    assert_equal(model["files"][0]["verified"], True, "manifest verification")


def encode_ulid(value: int) -> str:
    encoded = []
    for _ in range(26):
        encoded.append(ULID_ALPHABET[value & 31])
        value >>= 5
    if value:
        raise AcceptanceError("fixture ULID overflow")
    return "".join(reversed(encoded))


def v1_environment(harness: Any, home: Path) -> dict[str, str]:
    environment = harness.environment(home)
    environment.pop("MODELSHIP_LEGACY_CLI", None)
    environment.pop("MODELSHIP_USE_FAKE_WORKER", None)
    return environment


def v1_ipc(home: Path, method: str, params: dict[str, Any]) -> dict[str, Any]:
    request = {
        "protocol_version": IPC_PROTOCOL_VERSION,
        "request_id": f"req_{encode_ulid(time.time_ns())}",
        "method": method,
        "params": params,
    }
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(LIST_HEALTH_LIMIT_SECONDS)
        client.connect(str(home / "daemon-v1.sock"))
        client.sendall(json.dumps(request, separators=(",", ":")).encode() + b"\n")
        with client.makefile("rb") as response:
            line = response.readline(1024 * 1024 + 1)
    if not line.endswith(b"\n"):
        raise AcceptanceError(f"truncated v1 IPC response for {method}")
    document = dict(json.loads(line))
    if document.get("status") != "success":
        raise AcceptanceError(f"v1 IPC {method} failed: {document}")
    return document


def stop_v1_daemon(home: Path) -> None:
    socket_path = home / "daemon-v1.sock"
    if not socket_path.exists():
        return
    try:
        response = v1_ipc(home, "daemon.health", {})
        pid = int(response["result"]["data"]["daemon_pid"])
        os.kill(pid, signal.SIGINT)
    except (AcceptanceError, KeyError, OSError, ValueError):
        return
    deadline = time.monotonic() + 5
    while socket_path.exists() and time.monotonic() < deadline:
        time.sleep(0.02)


def insert_v1_failed_records(database: Path, storage: Path, count: int) -> None:
    connection = sqlite3.connect(database)
    connection.execute("PRAGMA foreign_keys = ON")
    models: list[tuple[object, ...]] = []
    tasks: list[tuple[object, ...]] = []
    requests: list[tuple[object, ...]] = []
    bindings: list[tuple[str, str]] = []
    for index in range(count):
        model_id = f"mdl_{encode_ulid(index + 1)}"
        task_id = f"tsk_{encode_ulid(index + count + 1)}"
        shared_name = index < 4097
        repository = "shared" if shared_name else f"repo-{index}"
        storage_root = storage / "roots" / str(index) if shared_name else storage
        timestamp = (
            f"2026-08-07T{index // 3600:02d}:"
            f"{(index // 60) % 60:02d}:{index % 60:02d}.000Z"
        )
        final_path = storage_root / "huggingface" / "bench" / repository / "revision"
        models.append(
            (
                model_id,
                "huggingface",
                "managed",
                "bench",
                repository,
                f"bench/{repository}",
                "revision",
                str(storage_root),
                str(final_path),
                "failed",
                timestamp,
                timestamp,
            )
        )
        tasks.append(
            (
                task_id,
                "pull",
                model_id,
                "failed",
                "NETWORK_ERROR",
                "fixture network failure",
                1,
                timestamp,
                timestamp,
                timestamp,
            )
        )
        requests.append(
            (
                task_id,
                json.dumps(
                    {
                        "kind": "pull",
                        "model": {
                            "source": "huggingface",
                            "namespace": "bench",
                            "repository": repository,
                            "revision": "main",
                        },
                        "source": "huggingface",
                        "resolved_revision": "revision",
                        "storage_root": str(storage_root),
                        "staging_key": f"stg_bench_{index}",
                        "replace": False,
                    },
                    separators=(",", ":"),
                ),
                timestamp,
            )
        )
        bindings.append((task_id, model_id))
    try:
        with connection:
            connection.executemany(
                "INSERT INTO models ("
                "model_id, source, ownership, namespace, repository, display_name, "
                "resolved_revision, canonical_storage_root, final_path, state, "
                "created_at, updated_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                models,
            )
            connection.executemany(
                "INSERT INTO tasks ("
                "task_id, kind, model_id, status, error_code, error_message, "
                "error_retryable, created_at, updated_at, finished_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                tasks,
            )
            connection.executemany(
                "INSERT INTO task_requests (task_id, request_json, created_at) "
                "VALUES (?, ?, ?)",
                requests,
            )
            connection.executemany(
                "UPDATE models SET latest_task_id = ? WHERE model_id = ?", bindings
            )
    finally:
        connection.close()


def test_ten_thousand_record_list(
    harness: Any,
) -> tuple[float, float, int, int, float, float, float, float, float, int, int]:
    with harness.isolated_home() as home:
        environment = v1_environment(harness, home)
        try:
            harness.run_cli(home, ["list", "--json"], environment=environment)
            stop_v1_daemon(home)
            insert_v1_failed_records(
                home / "registry-v2.db", home / "storage", LIST_RECORD_COUNT
            )

            page_started = time.monotonic()
            cursor: str | None = None
            model_ids: set[str] = set()
            while True:
                arguments = [
                    "list",
                    "--state",
                    "missing",
                    "--limit",
                    "256",
                    "--json",
                ]
                if cursor is not None:
                    arguments.extend(["--cursor", cursor])
                result = harness.run_cli(
                    home, arguments, environment=environment, timeout=5
                )
                document = json.loads(result.stdout)
                assert_equal(document["schema_version"], "3", "model list schema")
                assert_equal(document["type"], "model_list", "model list type")
                assert_equal(document["data"]["scope"], "local", "model list scope")
                assert_equal(
                    document["data"]["remote_peer_id"],
                    None,
                    "local model list remote peer",
                )
                for item in document["data"]["items"]:
                    assert_equal(item["state"], "missing", "model list availability")
                    model_id = str(item["model_id"])
                    if model_id in model_ids:
                        raise AcceptanceError(f"v1 keyset repeated model ID {model_id}")
                    model_ids.add(model_id)
                cursor = document["data"]["next_cursor"]
                if cursor is None:
                    break
            page_elapsed = time.monotonic() - page_started
            assert_equal(len(model_ids), LIST_RECORD_COUNT, "v1 paged model count")
            if page_elapsed > LIST_PAGE_TRAVERSAL_LIMIT_SECONDS:
                raise AcceptanceError(
                    f"v1 page traversal took {page_elapsed:.3f}s, "
                    f"limit is {LIST_PAGE_TRAVERSAL_LIMIT_SECONDS:.1f}s"
                )

            discovery_cases = (
                (
                    [
                        "list",
                        "--name",
                        "bench/shared",
                        "--source",
                        "huggingface",
                        "--state",
                        "missing",
                    ],
                    "model_list",
                    4097,
                ),
                (
                    [
                        "task",
                        "--name",
                        "bench/shared",
                        "--source",
                        "huggingface",
                        "--state",
                        "failed",
                    ],
                    "task_list",
                    4097,
                ),
                (
                    [
                        "list",
                        "shared",
                        "--source",
                        "huggingface",
                        "--state",
                        "missing",
                    ],
                    "model_list",
                    4097,
                ),
                (
                    [
                        "task",
                        "shared",
                        "--source",
                        "huggingface",
                        "--state",
                        "failed",
                    ],
                    "task_list",
                    4097,
                ),
                (
                    ["list", "no-such-model", "--state", "missing"],
                    "model_list",
                    0,
                ),
                (
                    ["task", "no-such-model", "--state", "failed"],
                    "task_list",
                    0,
                ),
            )
            for base_arguments, expected_type, expected_count in discovery_cases:
                discovery_started = time.monotonic()
                cursor = None
                discovered_ids: set[str] = set()
                while True:
                    arguments = [*base_arguments, "--limit", "256", "--json"]
                    if cursor is not None:
                        arguments.extend(["--cursor", cursor])
                    result = harness.run_cli(
                        home, arguments, environment=environment, timeout=5
                    )
                    document = json.loads(result.stdout)
                    assert_equal(document["type"], expected_type, "P16 discovery type")
                    items = document["data"]["items"]
                    identifier = (
                        "model_id" if expected_type == "model_list" else "task_id"
                    )
                    for item in items:
                        value = str(item[identifier])
                        if value in discovered_ids:
                            raise AcceptanceError(
                                f"P16 {expected_type} discovery repeated {value}"
                            )
                        discovered_ids.add(value)
                    cursor = document["data"]["next_cursor"]
                    if cursor is None:
                        break
                assert_equal(
                    len(discovered_ids),
                    expected_count,
                    f"P16 {expected_type} discovery result count",
                )
                discovery_elapsed = time.monotonic() - discovery_started
                if discovery_elapsed > LIST_PAGE_TRAVERSAL_LIMIT_SECONDS:
                    raise AcceptanceError(
                        f"P16 {expected_type} discovery took {discovery_elapsed:.3f}s, "
                        f"limit is {LIST_PAGE_TRAVERSAL_LIMIT_SECONDS:.1f}s"
                    )

            lookup_index = LIST_RECORD_COUNT // 2
            lookup_cases = (
                (
                    ["show", "--model-id", f"mdl_{encode_ulid(lookup_index + 1)}"],
                    "model_info",
                ),
                (
                    [
                        "show",
                        "--task-id",
                        f"tsk_{encode_ulid(lookup_index + LIST_RECORD_COUNT + 1)}",
                    ],
                    "task_info",
                ),
                (
                    [
                        "show",
                        "--model-id",
                        f"mdl_{encode_ulid(lookup_index + 2)}",
                    ],
                    "model_info",
                ),
            )
            lookup_started = time.monotonic()
            for arguments, expected_type in lookup_cases:
                result = harness.run_cli(
                    home,
                    [*arguments, "--json"],
                    environment=environment,
                    timeout=5,
                )
                document = json.loads(result.stdout)
                assert_equal(
                    document["type"], expected_type, f"target lookup {arguments!r}"
                )
            lookup_elapsed = time.monotonic() - lookup_started
            if lookup_elapsed > TARGET_LOOKUP_LIMIT_SECONDS:
                raise AcceptanceError(
                    f"three 10,000-record target lookups took {lookup_elapsed:.3f}s, "
                    f"limit is {TARGET_LOOKUP_LIMIT_SECONDS:.1f}s"
                )

            started = time.monotonic()
            process = subprocess.Popen(
                [str(harness.modelship), "list", "--state", "missing"],
                cwd=home.parent,
                env=environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            assert process.stdout is not None
            health_started = time.monotonic()
            health = v1_ipc(home, "daemon.health", {})
            health_latency = time.monotonic() - health_started
            daemon_pid = int(health["result"]["data"]["daemon_pid"])
            daemon_rss = proc_rss_kib(daemon_pid)
            ready, _, _ = select.select(
                [process.stdout], [], [], LIST_FIRST_BYTE_LIMIT_SECONDS
            )
            if not ready:
                process.kill()
                process.communicate(timeout=2)
                raise AcceptanceError(
                    "v1 10,000-record list did not start output within "
                    f"{LIST_FIRST_BYTE_LIMIT_SECONDS:.1f}s"
                )
            first = os.read(process.stdout.fileno(), 1)
            first_byte = time.monotonic() - started
            try:
                cli_rss = proc_rss_kib(process.pid)
            except (AcceptanceError, FileNotFoundError, ProcessLookupError):
                cli_rss = 0
            remaining, stderr = process.communicate(timeout=LIST_TOTAL_LIMIT_SECONDS)
            total_elapsed = time.monotonic() - started
            if process.returncode != 0:
                raise AcceptanceError(
                    f"v1 10,000-record list failed with {process.returncode}: "
                    f"{stderr.decode(errors='replace')}"
                )
            text_lines = (first + remaining).decode().splitlines()
            assert_equal(
                len(text_lines), LIST_RECORD_COUNT + 1, "v1 large text list line count"
            )
            if "CREATED" not in text_lines[0]:
                raise AcceptanceError("v1 large text list omitted the created column")
            if (
                not text_lines[1].startswith("mdl_")
                or "bench/repo-" not in text_lines[1]
                or re.search(r"\s\d{4}-\d{2}-\d{2}$", text_lines[1]) is None
            ):
                raise AcceptanceError(
                    "v1 large text list omitted display IDs, model names, or dates"
                )
            if total_elapsed > LIST_TOTAL_LIMIT_SECONDS:
                raise AcceptanceError(f"v1 full list took {total_elapsed:.3f}s")
            if cli_rss == 0:
                raise AcceptanceError("v1 large list CLI RSS sample was unavailable")
            if cli_rss > LIST_RSS_LIMIT_KIB or daemon_rss > LIST_RSS_LIMIT_KIB:
                raise AcceptanceError(
                    "v1 large list exceeded RSS limit: "
                    f"CLI={cli_rss} KiB daemon={daemon_rss} KiB"
                )
            if health_latency > LIST_HEALTH_LIMIT_SECONDS:
                raise AcceptanceError(
                    f"daemon health response took {health_latency:.3f}s during v1 list"
                )

            short_selector = f"tsk_{encode_ulid(LIST_RECORD_COUNT + 1)[:12]}"
            short_started = time.monotonic()
            short_process = subprocess.Popen(
                [
                    str(harness.modelship),
                    "task",
                    "--task-id",
                    short_selector,
                    "--state",
                    "failed",
                ],
                cwd=home.parent,
                env=environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            assert short_process.stdout is not None
            short_ready, _, _ = select.select(
                [short_process.stdout], [], [], SHORT_SELECTOR_FIRST_BYTE_LIMIT_SECONDS
            )
            if not short_ready:
                short_process.kill()
                short_process.communicate(timeout=2)
                raise AcceptanceError(
                    "12-character selector suffix over 10,000 records did not start output within "
                    f"{SHORT_SELECTOR_FIRST_BYTE_LIMIT_SECONDS:.3f}s"
                )
            short_first = os.read(short_process.stdout.fileno(), 1)
            short_first_byte = time.monotonic() - short_started
            short_daemon_rss = proc_rss_kib(daemon_pid)
            try:
                short_cli_rss = proc_rss_kib(short_process.pid)
            except (AcceptanceError, FileNotFoundError, ProcessLookupError):
                short_cli_rss = 0
            short_remaining, short_stderr = short_process.communicate(
                timeout=SHORT_SELECTOR_TOTAL_LIMIT_SECONDS
            )
            short_total = time.monotonic() - short_started
            if short_process.returncode != 0:
                raise AcceptanceError(
                    "12-character selector suffix list failed with "
                    f"{short_process.returncode}: "
                    f"{short_stderr.decode(errors='replace')}"
                )
            short_lines = (short_first + short_remaining).decode().splitlines()
            assert_equal(
                len(short_lines),
                LIST_RECORD_COUNT + 1,
                "12-character selector suffix list line count",
            )
            if short_total > SHORT_SELECTOR_TOTAL_LIMIT_SECONDS:
                raise AcceptanceError(
                    f"12-character selector suffix full output took {short_total:.3f}s, "
                    f"limit is {SHORT_SELECTOR_TOTAL_LIMIT_SECONDS:.3f}s"
                )
            if short_cli_rss == 0:
                raise AcceptanceError(
                    "12-character selector suffix CLI RSS sample was unavailable"
                )
            if short_cli_rss > SHORT_SELECTOR_CLI_RSS_LIMIT_KIB:
                raise AcceptanceError(
                    f"12-character selector suffix CLI RSS is {short_cli_rss} KiB, "
                    f"limit is {SHORT_SELECTOR_CLI_RSS_LIMIT_KIB} KiB"
                )
            if short_daemon_rss > SHORT_SELECTOR_DAEMON_RSS_LIMIT_KIB:
                raise AcceptanceError(
                    f"12-character selector suffix daemon RSS is {short_daemon_rss} KiB, "
                    f"limit is {SHORT_SELECTOR_DAEMON_RSS_LIMIT_KIB} KiB"
                )
            return (
                first_byte,
                total_elapsed,
                cli_rss,
                daemon_rss,
                health_latency,
                page_elapsed,
                lookup_elapsed,
                short_first_byte,
                short_total,
                short_cli_rss,
                short_daemon_rss,
            )
        finally:
            stop_v1_daemon(home)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    return parser.parse_args()


def test_v1_bounded_progress(harness: Any) -> tuple[float, float, int]:
    modules = []
    for filename in ("e2e", "progress_e2e"):
        path = Path(__file__).resolve().parents[1] / "phase7" / f"{filename}.py"
        spec = importlib.util.spec_from_file_location(f"modelship_p21_{filename}", path)
        if spec is None or spec.loader is None:
            raise AcceptanceError(f"cannot load P21 harness: {path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        modules.append(module)
    workflows, progress = modules
    return progress.measure_v1_progress(
        (harness.modelship, harness.modelshipd, Path(sys.executable)),
        workflows.scenario,
    )


def main() -> int:
    if not Path("/proc/self/status").exists():
        raise AcceptanceError("non-functional acceptance requires Linux /proc")
    arguments = parse_arguments()
    harness = Harness(arguments.bin_dir)
    started = time.monotonic()

    rss_kib, cpu_seconds = test_idle_resources(harness)
    print(
        f"PASS  idle daemon resources (RSS {rss_kib / 1024:.1f} MiB, "
        f"CPU {cpu_seconds:.3f}s/{IDLE_SAMPLE_SECONDS:.0f}s)",
        flush=True,
    )
    test_twenty_watch_reconnections(harness)
    print("PASS  20 watch detach/reconnect cycles", flush=True)
    latency = test_tty_progress_latency(harness)
    print(f"PASS  TTY progress latency ({latency:.3f}s)", flush=True)
    first, update, samples = test_v1_bounded_progress(harness)
    print(
        f"PASS  P21 v1 1000-file bounded PTY (first {first:.3f}s, "
        f"max update {update:.3f}s, {samples} samples)",
        flush=True,
    )
    rate, interval = test_progress_persistence_rate(harness)
    print(
        f"PASS  progress persistence rate (max {rate}/s over {interval:.2f}s)",
        flush=True,
    )
    (
        first_byte,
        total,
        cli_rss,
        daemon_rss,
        health,
        pages,
        lookups,
        short_first_byte,
        short_total,
        short_cli_rss,
        short_daemon_rss,
    ) = test_ten_thousand_record_list(harness)
    print(
        "PASS  v1 10,000-record list "
        f"(first byte {first_byte:.3f}s, full {total:.3f}s, pages {pages:.3f}s, "
        f"CLI RSS {cli_rss / 1024:.1f} MiB, daemon RSS {daemon_rss / 1024:.1f} MiB, "
        f"health {health:.3f}s, three lookups {lookups:.3f}s)",
        flush=True,
    )
    print(
        "PASS  v1 10,000-record 12-character selector suffix "
        f"(first byte {short_first_byte:.3f}s, full {short_total:.3f}s, "
        f"CLI RSS {short_cli_rss / 1024:.1f} MiB, "
        f"daemon RSS {short_daemon_rss / 1024:.1f} MiB)",
        flush=True,
    )
    print(f"PASS  non-functional suite ({time.monotonic() - started:.2f}s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

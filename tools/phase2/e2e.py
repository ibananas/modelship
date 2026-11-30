#!/usr/bin/env python3
"""Black-box stage 2 acceptance tests for the ModelShip daemon and CLI."""

from __future__ import annotations

import argparse
import json
import os
import re
import select
import signal
import socket
import sqlite3
import stat
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

REQUEST_ID = "req_01ARZ3NDEKTSV4RRFFQ69G5FAV"
FAKE_ENVIRONMENT_KEYS = (
    "MODELSHIP_FAKE_TOTAL_BYTES",
    "MODELSHIP_FAKE_STEP_BYTES",
    "MODELSHIP_FAKE_INTERVAL_MS",
    "MODELSHIP_FAKE_FAIL_AT_BYTES",
    "MODELSHIP_FAKE_CRASH_AT_BYTES",
    "MODELSHIP_FAKE_IGNORE_SIGTERM",
    "MODELSHIP_RECOVERY_TIMEOUT_SECONDS",
)


class AcceptanceError(RuntimeError):
    """Raised when a stage 2 acceptance assertion fails."""


class Harness:
    def __init__(self, bin_dir: Path) -> None:
        self.modelship = (bin_dir / "modelship").resolve()
        self.modelshipd = (bin_dir / "modelshipd").resolve()
        for executable in (self.modelship, self.modelshipd):
            if not executable.is_file() or not os.access(executable, os.X_OK):
                raise AcceptanceError(f"missing executable: {executable}")

    def environment(self, home: Path, **overrides: str) -> dict[str, str]:
        environment = os.environ.copy()
        for key in FAKE_ENVIRONMENT_KEYS:
            environment.pop(key, None)
        environment.update(
            {
                "MODELSHIP_HOME": str(home),
                "MODELSHIP_DAEMON_PATH": str(self.modelshipd),
                "MODELSHIP_USE_FAKE_WORKER": "1",
                "MODELSHIP_LEGACY_CLI": "1",
                "RUST_BACKTRACE": "1",
            }
        )
        environment.update(overrides)
        return environment

    def run_cli(
        self,
        home: Path,
        arguments: list[str],
        *,
        environment: dict[str, str] | None = None,
        timeout: float = 15,
        expected_code: int = 0,
    ) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            [str(self.modelship), *arguments],
            cwd=home.parent,
            env=environment or self.environment(home),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if result.returncode != expected_code:
            raise AcceptanceError(
                f"command returned {result.returncode}, expected {expected_code}: "
                f"{arguments!r}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
            )
        return result

    def pull_detached(
        self,
        home: Path,
        model: str,
        environment: dict[str, str],
    ) -> tuple[str, str, subprocess.CompletedProcess[str]]:
        storage = home / "storage"
        result = self.run_cli(
            home,
            ["pull", model, "--dir", str(storage), "--detach", "--json"],
            environment=environment,
        )
        response = only_json_line(result.stdout)
        assert_equal(response.get("type"), "pull_submitted", "pull response type")
        return str(response["model_id"]), str(response["task_id"]), result

    def task_info(
        self,
        home: Path,
        task_id: str,
        environment: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        result = self.run_cli(
            home,
            ["task", "info", task_id, "--json"],
            environment=environment,
        )
        document = json.loads(result.stdout)
        return dict(document["task"])

    def wait_for_status(
        self,
        home: Path,
        task_id: str,
        statuses: set[str],
        environment: dict[str, str] | None = None,
        timeout: float = 10,
    ) -> dict[str, Any]:
        return wait_for(
            f"task {task_id} to enter {sorted(statuses)}",
            lambda: self._task_if_status(home, task_id, statuses, environment),
            timeout=timeout,
        )

    def _task_if_status(
        self,
        home: Path,
        task_id: str,
        statuses: set[str],
        environment: dict[str, str] | None,
    ) -> dict[str, Any] | None:
        task = self.task_info(home, task_id, environment)
        return task if task["status"] in statuses else None

    def watch(
        self,
        home: Path,
        task_id: str,
        environment: dict[str, str] | None = None,
        expected_code: int = 0,
    ) -> list[dict[str, Any]]:
        result = self.run_cli(
            home,
            ["task", "watch", task_id, "--json"],
            environment=environment,
            timeout=20,
            expected_code=expected_code,
        )
        return json_lines(result.stdout)

    def ipc(self, home: Path, method: str) -> dict[str, Any]:
        request = {
            "protocol_version": 6,
            "request_id": REQUEST_ID,
            "method": method,
        }
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(2)
            client.connect(str(home / "daemon.sock"))
            client.sendall(json.dumps(request, separators=(",", ":")).encode() + b"\n")
            with client.makefile("rb") as response:
                line = response.readline(1024 * 1024 + 1)
        if not line.endswith(b"\n"):
            raise AcceptanceError(f"truncated IPC response for {method}")
        return dict(json.loads(line))

    def health(self, home: Path) -> dict[str, Any]:
        response = self.ipc(home, "daemon.health")
        assert_equal(response.get("type"), "health", "health response type")
        return response

    def stop_daemon(self, home: Path) -> None:
        socket_path = home / "daemon.sock"
        if not socket_path.exists():
            return
        try:
            self.ipc(home, "daemon.shutdown")
        except (AcceptanceError, ConnectionError, OSError, TimeoutError):
            return
        wait_for(
            "daemon socket removal",
            lambda: True if not socket_path.exists() else None,
            timeout=8,
        )

    @contextmanager
    def isolated_home(self) -> Iterator[Path]:
        with tempfile.TemporaryDirectory(prefix="modelship-phase2-") as directory:
            home = Path(directory) / "home"
            try:
                yield home
            finally:
                self.stop_daemon(home)


def assert_equal(actual: object, expected: object, subject: str) -> None:
    if actual != expected:
        raise AcceptanceError(f"{subject}: expected {expected!r}, got {actual!r}")


def wait_for(
    description: str,
    probe: Callable[[], Any | None],
    *,
    timeout: float,
    interval: float = 0.05,
) -> Any:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = probe()
            if result is not None:
                return result
        except (
            ConnectionError,
            OSError,
            json.JSONDecodeError,
            subprocess.SubprocessError,
        ) as error:
            last_error = error
        time.sleep(interval)
    suffix = f"; last error: {last_error}" if last_error else ""
    raise AcceptanceError(f"timed out waiting for {description}{suffix}")


def json_lines(output: str) -> list[dict[str, Any]]:
    try:
        return [dict(json.loads(line)) for line in output.splitlines() if line.strip()]
    except json.JSONDecodeError as error:
        raise AcceptanceError(f"invalid JSONL output:\n{output}") from error


def only_json_line(output: str) -> dict[str, Any]:
    lines = json_lines(output)
    if len(lines) != 1:
        raise AcceptanceError(
            f"expected exactly one JSON line, got {len(lines)}:\n{output}"
        )
    return lines[0]


def snapshot_statuses(responses: list[dict[str, Any]]) -> list[str]:
    return [
        str(response["task"]["status"])
        for response in responses
        if response.get("type") == "task_snapshot"
    ]


def test_pull_autostarts_daemon_and_watches(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="524288",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="30",
        )
        result = harness.run_cli(
            home,
            [
                "pull",
                "Qwen/Qwen3.6-27B",
                "--dir",
                str(home / "storage"),
                "--json",
            ],
            environment=environment,
            timeout=15,
        )
        responses = json_lines(result.stdout)
        assert_equal(
            responses[0].get("type"), "pull_submitted", "initial pull response"
        )
        statuses = snapshot_statuses(responses[1:])
        if not statuses or statuses[-1] != "completed" or "downloading" not in statuses:
            raise AcceptanceError(
                f"default pull did not follow download to completion: {statuses}"
            )
        if "\x1b" in result.stdout or "\r" in result.stdout:
            raise AcceptanceError(
                "non-TTY progress contained terminal control characters"
            )
        health = harness.health(home)
        if int(health["daemon_pid"]) <= 1:
            raise AcceptanceError(f"invalid daemon pid: {health['daemon_pid']}")


def test_ctrl_c_detaches_without_cancel(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="2097152",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="100",
        )
        process = subprocess.Popen(
            [
                str(harness.modelship),
                "pull",
                "Qwen/Qwen3.6-27B",
                "--dir",
                str(home / "storage"),
                "--json",
            ],
            cwd=home.parent,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        assert process.stdout is not None
        assert process.stderr is not None
        ready, _, _ = select.select([process.stdout], [], [], 8)
        if not ready:
            process.kill()
            raise AcceptanceError("pull did not emit its persisted task before timeout")
        first_line = process.stdout.readline()
        submitted = json.loads(first_line)
        task_id = str(submitted["task_id"])
        harness.wait_for_status(home, task_id, {"downloading"}, environment)
        process.send_signal(signal.SIGINT)
        remaining_stdout, stderr = process.communicate(timeout=5)
        assert_equal(process.returncode, 130, "Ctrl+C exit code")
        if task_id not in stderr or "still running in the background" not in stderr:
            raise AcceptanceError(
                f"detach diagnostic did not explain recovery:\n{stderr}"
            )
        if "\x1b" in first_line + remaining_stdout:
            raise AcceptanceError("JSON watch output contained ANSI escapes")

        task = harness.task_info(home, task_id, environment)
        if task["status"] == "canceled":
            raise AcceptanceError("Ctrl+C canceled the daemon task")
        responses = harness.watch(home, task_id, environment)
        assert_equal(
            snapshot_statuses(responses)[-1], "completed", "reattached task status"
        )


def test_detach_returns_after_persist(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="1048576",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="100",
        )
        started = time.monotonic()
        _, task_id, result = harness.pull_detached(
            home, "Qwen/Qwen3.6-27B", environment
        )
        elapsed = time.monotonic() - started
        if elapsed >= 3:
            raise AcceptanceError(f"--detach did not return promptly: {elapsed:.2f}s")
        only_json_line(result.stdout)
        task = harness.task_info(home, task_id, environment)
        if task["status"] not in {"queued", "resolving", "downloading"}:
            raise AcceptanceError(f"detached task was not running: {task['status']}")
        assert_equal(
            snapshot_statuses(harness.watch(home, task_id, environment))[-1],
            "completed",
            "task",
        )


def test_model_selector_versions_and_short_ids(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="131072",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="10",
        )
        model_ref = "owner/repo"
        first_model, first_task, _ = harness.pull_detached(
            home, f"{model_ref}@rev-a", environment
        )
        assert_equal(
            snapshot_statuses(harness.watch(home, first_task, environment))[-1],
            "completed",
            "rev-a task",
        )
        second_model, second_task, _ = harness.pull_detached(
            home, f"{model_ref}@rev-b", environment
        )
        assert_equal(
            snapshot_statuses(harness.watch(home, second_task, environment))[-1],
            "completed",
            "rev-b task",
        )

        listed = harness.run_cli(
            home,
            ["list", model_ref, "--json"],
            environment=environment,
        )
        listed_models = json.loads(listed.stdout)["models"]
        assert_equal(len(listed_models), 2, "MODEL list version count")
        assert_equal(
            {str(candidate["model_id"]) for candidate in listed_models},
            {first_model, second_model},
            "MODEL list candidate IDs",
        )
        assert_equal(
            {str(candidate["resolved_revision"]) for candidate in listed_models},
            {"rev-a", "rev-b"},
            "MODEL list revisions",
        )

        text_list = harness.run_cli(home, ["list", model_ref], environment=environment)
        displayed_model_ids = re.findall(r"Model ID: (mdl_[0-9A-Z]+)", text_list.stdout)
        displayed_task_ids = re.findall(
            r"Latest task: (pull_[0-9A-Z]+)", text_list.stdout
        )
        assert_equal(len(displayed_model_ids), 2, "text list model ID count")
        assert_equal(len(displayed_task_ids), 2, "text list task ID count")
        for candidate in listed_models:
            updated_at = str(candidate["updated_at"])
            if f"Updated: {updated_at}" not in text_list.stdout:
                raise AcceptanceError(
                    f"MODEL list did not retain full updated timestamp {updated_at}"
                )

        default_text_list = harness.run_cli(home, ["list"], environment=environment)
        default_text_lines = default_text_list.stdout.splitlines()
        if not default_text_lines or "CREATED" not in default_text_lines[0]:
            raise AcceptanceError("default list did not contain the created column")
        displayed_created_days = [
            match.group(1)
            for line in default_text_lines[1:]
            if (match := re.search(r"\s(\d{4}-\d{2}-\d{2})$", line)) is not None
        ]
        assert_equal(len(displayed_created_days), 2, "default list created day count")
        for display_id in displayed_model_ids:
            matches = [
                model_id
                for model_id in (first_model, second_model)
                if model_id.startswith(display_id)
            ]
            assert_equal(len(matches), 1, f"unique displayed model ID {display_id}")
            displayed_info = harness.run_cli(
                home, ["info", display_id, "--json"], environment=environment
            )
            assert_equal(
                json.loads(displayed_info.stdout)["model"]["model_id"],
                matches[0],
                "displayed model ID lookup",
            )
        for display_id in displayed_task_ids:
            matches = [
                task_id
                for task_id in (first_task, second_task)
                if task_id.startswith(display_id)
            ]
            assert_equal(len(matches), 1, f"unique displayed task ID {display_id}")
            displayed_info = harness.run_cli(
                home,
                ["task", "info", display_id, "--json"],
                environment=environment,
            )
            assert_equal(
                json.loads(displayed_info.stdout)["task"]["task_id"],
                matches[0],
                "displayed task ID lookup",
            )

        ambiguous = harness.run_cli(
            home,
            ["info", model_ref, "--json", "--no-input"],
            environment=environment,
            expected_code=2,
        )
        selection = only_json_line(ambiguous.stdout)
        assert_equal(selection.get("type"), "selection_required", "selection type")
        assert_equal(
            selection.get("code"), "SELECTION_REQUIRED", "selection error code"
        )
        assert_equal(selection.get("resource"), "model", "selection resource")
        candidates = selection.get("candidates")
        if not isinstance(candidates, list):
            raise AcceptanceError(
                f"selection candidates are not a list: {candidates!r}"
            )
        assert_equal(len(candidates), 2, "selection candidate count")
        assert_equal(
            {str(candidate["model_id"]) for candidate in candidates},
            {first_model, second_model},
            "selection candidate IDs",
        )
        for candidate in candidates:
            model_id = str(candidate["model_id"])
            if (
                not model_id.startswith("mdl_")
                or len(model_id.removeprefix("mdl_")) != 26
            ):
                raise AcceptanceError(
                    f"selection returned a shortened model ID: {model_id}"
                )

        revision_info = harness.run_cli(
            home,
            ["info", f"{model_ref}@rev-a", "--json"],
            environment=environment,
        )
        revision_document = json.loads(revision_info.stdout)
        assert_equal(
            revision_document["model"]["model_id"],
            first_model,
            "revision-qualified model info",
        )

        short_model_info = harness.run_cli(
            home,
            ["info", first_model[:-1], "--json"],
            environment=environment,
        )
        assert_equal(
            json.loads(short_model_info.stdout)["model"]["model_id"],
            first_model,
            "short model ID lookup",
        )
        short_task_info = harness.run_cli(
            home,
            ["task", "info", first_task[:-1], "--json"],
            environment=environment,
        )
        assert_equal(
            json.loads(short_task_info.stdout)["task"]["task_id"],
            first_task,
            "short task ID lookup",
        )

        model_task_info = harness.run_cli(
            home,
            ["task", "info", f"{model_ref}@rev-a", "--json"],
            environment=environment,
        )
        selected_task = json.loads(model_task_info.stdout)["task"]
        assert_equal(selected_task["task_id"], first_task, "MODEL latest task")
        assert_equal(selected_task["model_id"], first_model, "MODEL latest task owner")


def test_fifo_single_slot_and_cancel(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="8388608",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="100",
        )
        _, first_task, _ = harness.pull_detached(home, "Qwen/Qwen3.6-27B", environment)
        _, second_task, _ = harness.pull_detached(
            home, "BAAI/bge-small-en-v1.5", environment
        )

        def single_slot_snapshot() -> tuple[dict[str, Any], dict[str, Any]] | None:
            first = harness.task_info(home, first_task, environment)
            second = harness.task_info(home, second_task, environment)
            if first["status"] == "downloading" and second["status"] == "queued":
                return first, second
            return None

        first, second = wait_for(
            "FIFO single execution slot", single_slot_snapshot, timeout=8
        )
        assert_equal(
            first["events"][-1]["event_type"], "worker_started", "first worker event"
        )
        if any(event["event_type"] == "worker_started" for event in second["events"]):
            raise AcceptanceError("second queued task started a worker")

        canceled = harness.run_cli(
            home,
            ["task", "cancel", "Qwen/Qwen3.6-27B", "--json"],
            environment=environment,
            timeout=10,
        )
        assert_equal(
            json.loads(canceled.stdout)["status"], "canceled", "active cancellation"
        )
        harness.run_cli(
            home,
            ["task", "cancel", second_task, "--json"],
            environment=environment,
            timeout=10,
        )


def test_worker_crash_and_retry(harness: Harness) -> None:
    with harness.isolated_home() as home:
        crashing_environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="524288",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="30",
            MODELSHIP_FAKE_CRASH_AT_BYTES="131072",
        )
        _, failed_task, _ = harness.pull_detached(
            home, "Qwen/Qwen3.6-27B", crashing_environment
        )
        failed = harness.wait_for_status(
            home, failed_task, {"failed"}, crashing_environment, timeout=8
        )
        assert_equal(failed["error_code"], "WORKER_CRASHED", "worker crash error code")
        assert_equal(failed["source_attempts"][0]["status"], "failed", "source attempt")
        harness.stop_daemon(home)

        healthy_environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="524288",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="30",
        )
        retry = harness.run_cli(
            home,
            ["retry", failed_task, "--json"],
            environment=healthy_environment,
            timeout=15,
        )
        responses = json_lines(retry.stdout)
        assert_equal(responses[0]["type"], "pull_submitted", "retry response")
        retry_task = str(responses[0]["task_id"])
        if retry_task == failed_task:
            raise AcceptanceError("retry reused the failed task ID")
        assert_equal(
            snapshot_statuses(responses[1:])[-1], "completed", "retry terminal status"
        )
        retry_info = harness.task_info(home, retry_task, healthy_environment)
        assert_equal(retry_info["parent_task_id"], failed_task, "retry parent task")


def test_daemon_kill_recovers_task(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="2097152",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="100",
        )
        _, task_id, _ = harness.pull_detached(home, "Qwen/Qwen3.6-27B", environment)
        harness.wait_for_status(home, task_id, {"downloading"}, environment)
        old_pid = int(harness.health(home)["daemon_pid"])
        os.kill(old_pid, signal.SIGKILL)
        wait_for(
            "daemon lock release",
            lambda: True if not process_exists(old_pid) else None,
            timeout=5,
        )

        recovery_environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="2097152",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="30",
            MODELSHIP_RECOVERY_TIMEOUT_SECONDS="0",
        )
        harness.task_info(home, task_id, recovery_environment)
        new_pid = int(harness.health(home)["daemon_pid"])
        if new_pid == old_pid:
            raise AcceptanceError("daemon restart did not produce a new process")
        responses = harness.watch(home, task_id, recovery_environment)
        assert_equal(
            snapshot_statuses(responses)[-1], "completed", "recovered task status"
        )
        recovered = harness.task_info(home, task_id, recovery_environment)
        if not any(
            event["event_type"] == "task_recovered" for event in recovered["events"]
        ):
            raise AcceptanceError("daemon restart did not record task recovery")


def process_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_concurrent_clients_start_one_daemon_and_permissions(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(home)
        processes = [
            subprocess.Popen(
                [str(harness.modelship), "list", "--json"],
                cwd=home.parent,
                env=environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for _ in range(10)
        ]
        for process in processes:
            stdout, stderr = process.communicate(timeout=10)
            if process.returncode != 0:
                raise AcceptanceError(
                    f"concurrent client failed with {process.returncode}\n"
                    f"stdout:\n{stdout}\nstderr:\n{stderr}"
                )
            assert_equal(json.loads(stdout)["models"], [], "concurrent list response")

        health = harness.health(home)
        if int(health["daemon_pid"]) <= 1:
            raise AcceptanceError("concurrent start returned an invalid daemon pid")
        log = (home / "logs" / "modelshipd.log").read_text()
        assert_equal(log.count("daemon ready"), 1, "effective daemon instance count")
        harness.run_cli(
            home,
            ["config", "set", "storage.path", str(home / "storage")],
            environment=environment,
        )
        for path, expected_mode in [
            (home, 0o700),
            (home / "config.yaml", 0o600),
            (home / "models.db", 0o600),
            (home / "daemon.sock", 0o600),
            (home / "daemon.lock", 0o600),
            (home / "logs" / "modelshipd.log", 0o600),
        ]:
            mode = stat.S_IMODE(path.stat().st_mode)
            assert_equal(mode, expected_mode, f"permissions for {path.name}")
        for path in (home / "models.db-wal", home / "models.db-shm"):
            if path.exists():
                mode = stat.S_IMODE(path.stat().st_mode)
                assert_equal(mode, 0o600, f"permissions for {path.name}")


def test_concurrent_first_pull_reuses_one_model_and_task(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(
            home,
            MODELSHIP_FAKE_TOTAL_BYTES="8388608",
            MODELSHIP_FAKE_STEP_BYTES="65536",
            MODELSHIP_FAKE_INTERVAL_MS="100",
        )
        harness.run_cli(home, ["list", "--json"], environment=environment)
        model_ref = "concurrency/first-pull"
        storage = home / "storage"
        processes = [
            subprocess.Popen(
                [
                    str(harness.modelship),
                    "pull",
                    model_ref,
                    "--dir",
                    str(storage),
                    "--detach",
                    "--json",
                ],
                cwd=home.parent,
                env=environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for _ in range(12)
        ]
        submissions: list[dict[str, Any]] = []
        for process in processes:
            stdout, stderr = process.communicate(timeout=10)
            if process.returncode != 0:
                raise AcceptanceError(
                    f"concurrent pull failed with {process.returncode}\n"
                    f"stdout:\n{stdout}\nstderr:\n{stderr}"
                )
            submission = only_json_line(stdout)
            assert_equal(
                submission.get("type"), "pull_submitted", "concurrent pull type"
            )
            submissions.append(submission)

        model_ids = {str(response["model_id"]) for response in submissions}
        task_ids = {str(response["task_id"]) for response in submissions}
        assert_equal(len(model_ids), 1, "concurrent pull model IDs")
        assert_equal(len(task_ids), 1, "concurrent pull task IDs")

        with sqlite3.connect(home / "models.db") as registry:
            model_count = int(
                registry.execute("SELECT count(*) FROM models").fetchone()[0]
            )
            task_count = int(
                registry.execute("SELECT count(*) FROM pull_tasks").fetchone()[0]
            )
        assert_equal(model_count, 1, "concurrent pull Registry model count")
        assert_equal(task_count, 1, "concurrent pull Registry task count")
        only_task_id = next(iter(task_ids))
        canceled = harness.run_cli(
            home,
            ["task", "cancel", only_task_id, "--json"],
            environment=environment,
            timeout=10,
        )
        assert_equal(
            json.loads(canceled.stdout)["status"],
            "canceled",
            "concurrent pull cleanup",
        )


def test_cli_surface_matches_p28_commands(harness: Harness) -> None:
    result = subprocess.run(
        [str(harness.modelship), "--help"],
        capture_output=True,
        text=True,
        timeout=5,
        check=True,
    )
    help_text = result.stdout.lower()
    commands: set[str] = set()
    in_commands = False
    for line in help_text.splitlines():
        if line == "commands:":
            in_commands = True
            continue
        if in_commands and line and not line.startswith(" "):
            break
        match = re.match(r"^  ([a-z][a-z0-9-]*)\s", line) if in_commands else None
        if match:
            commands.add(match.group(1))
    required = {
        "config",
        "import",
        "list",
        "login",
        "logout",
        "pull",
        "push",
        "remote",
        "remove",
        "server",
        "show",
        "task",
    }
    allowed = required | {"help"}
    if not required.issubset(commands) or not commands.issubset(allowed):
        raise AcceptanceError(
            "P28 command scope mismatch: "
            f"required={sorted(required)}, actual={sorted(commands)}"
        )


def test_duplicate_daemon_does_not_rotate_active_log(harness: Harness) -> None:
    with harness.isolated_home() as home:
        environment = harness.environment(home)
        harness.run_cli(home, ["list", "--json"], environment=environment)
        pid = harness.health(home)["daemon_pid"]
        log = home / "logs/modelshipd.log"
        inode = log.stat().st_ino
        with log.open("ab") as stream:
            stream.truncate(10 * 1024 * 1024 + 1)
        result = subprocess.run(
            [str(harness.modelshipd), "--home", str(home)],
            env=environment,
            capture_output=True,
            timeout=5,
            check=False,
        )
        assert_equal(result.returncode, 0, "duplicate daemon exits normally")
        assert_equal(harness.health(home)["daemon_pid"], pid, "active daemon identity")
        assert_equal(log.stat().st_ino, inode, "active log inode")
        assert_equal(
            log.with_suffix(".log.1").exists(), False, "no duplicate-start rotation"
        )
        harness.stop_daemon(home)
        assert_equal(log.stat().st_ino, inode, "stopped log inode")
        if not log.read_text().rstrip().endswith("daemon stopped"):
            raise AcceptanceError("original daemon stopped writing to its current log")


TESTS: tuple[tuple[str, Callable[[Harness], None]], ...] = (
    (
        "duplicate daemon preserves active log",
        test_duplicate_daemon_does_not_rotate_active_log,
    ),
    (
        "AC-01 daemon auto-start and default watch",
        test_pull_autostarts_daemon_and_watches,
    ),
    ("AC-02 Ctrl+C detaches without cancel", test_ctrl_c_detaches_without_cancel),
    ("AC-03 detach returns after persistence", test_detach_returns_after_persist),
    (
        "MODEL version selection and short IDs",
        test_model_selector_versions_and_short_ids,
    ),
    ("FIFO single slot and active cancellation", test_fifo_single_slot_and_cancel),
    ("worker crash and retry", test_worker_crash_and_retry),
    ("daemon crash recovery", test_daemon_kill_recovers_task),
    (
        "10-client startup race and permissions",
        test_concurrent_clients_start_one_daemon_and_permissions,
    ),
    (
        "concurrent first pull reuses one model and task",
        test_concurrent_first_pull_reuses_one_model_and_task,
    ),
    ("AC-10 P28 CLI surface", test_cli_surface_matches_p28_commands),
)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bin-dir",
        type=Path,
        default=Path("target/debug"),
        help="directory containing modelship and modelshipd",
    )
    return parser.parse_args()


def main() -> int:
    arguments = parse_arguments()
    harness = Harness(arguments.bin_dir)
    started = time.monotonic()
    for name, test in TESTS:
        test_started = time.monotonic()
        test(harness)
        print(f"PASS  {name} ({time.monotonic() - test_started:.2f}s)", flush=True)
    print(
        f"PASS  stage 2 E2E ({len(TESTS)} scenarios, {time.monotonic() - started:.2f}s)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

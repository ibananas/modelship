#!/usr/bin/env python3
"""Black-box stage 3 acceptance tests for real-worker orchestration."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from lifecycle import (
    test_legacy_half_frame_survives_heartbeat,
    test_v1_autostart_survives_terminal_hangup,
)

REQUEST_ID = "req_01ARZ3NDEKTSV4RRFFQ69G5FAV"
SECRET = "hf_stage3_secret_credential"


class AcceptanceError(RuntimeError):
    """Raised when a stage 3 acceptance assertion fails."""


class Harness:
    def __init__(self, bin_dir: Path, worker_python: Path) -> None:
        self.modelship = (bin_dir / "modelship").resolve()
        self.modelshipd = (bin_dir / "modelshipd").resolve()
        worker_executable = shutil.which(str(worker_python)) or str(worker_python)
        self.worker_python = Path(worker_executable).absolute()
        for executable in (self.modelship, self.modelshipd, self.worker_python):
            if not executable.is_file() or not os.access(executable, os.X_OK):
                raise AcceptanceError(f"missing executable: {executable}")

    def environment(
        self,
        home: Path,
        fixture: Path,
        call_log: Path,
        **overrides: str,
    ) -> dict[str, str]:
        environment = os.environ.copy()
        for key in (
            "MODELSHIP_USE_FAKE_WORKER",
            "MODELSHIP_ADAPTER_FIXTURE",
            "MODELSHIP_ADAPTER_FIXTURE_LOG",
            "HF_TOKEN",
            "HUGGING_FACE_HUB_TOKEN",
            "MODELSCOPE_API_TOKEN",
        ):
            environment.pop(key, None)
        environment.update(
            {
                "MODELSHIP_HOME": str(home),
                "MODELSHIP_DAEMON_PATH": str(self.modelshipd),
                "MODELSHIP_WORKER_PYTHON": str(self.worker_python),
                "MODELSHIP_ADAPTER_FIXTURE": str(fixture),
                "MODELSHIP_ADAPTER_FIXTURE_LOG": str(call_log),
                "MODELSHIP_LEGACY_CLI": "1",
                "MODELSHIP_RETRY_DELAYS_MS": "1,1,1",
                "RUST_BACKTRACE": "1",
            }
        )
        environment.update(overrides)
        return environment

    def run_cli(
        self,
        home: Path,
        arguments: list[str],
        environment: dict[str, str],
        *,
        expected_code: int = 0,
        timeout: float = 20,
    ) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            [str(self.modelship), *arguments],
            cwd=home.parent,
            env=environment,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if result.returncode != expected_code:
            call_log = Path(environment["MODELSHIP_ADAPTER_FIXTURE_LOG"])
            daemon_log = home / "logs" / "modelshipd.log"
            calls = call_log.read_text() if call_log.exists() else "<missing>"
            daemon_output = (
                daemon_log.read_text() if daemon_log.exists() else "<missing>"
            )
            raise AcceptanceError(
                f"command returned {result.returncode}, expected {expected_code}: "
                f"{arguments!r}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
                f"\nworker calls:\n{calls}\ndaemon log:\n{daemon_output[-4000:]}"
            )
        return result

    def pull(
        self,
        home: Path,
        environment: dict[str, str],
        *extra: str,
        expected_code: int = 0,
    ) -> subprocess.CompletedProcess[str]:
        return self.run_cli(
            home,
            [
                "pull",
                "owner/repo",
                "--dir",
                str(home / "storage"),
                "--detach",
                "--json",
                *extra,
            ],
            environment,
            expected_code=expected_code,
        )

    def task_info(
        self, home: Path, task_id: str, environment: dict[str, str]
    ) -> dict[str, Any]:
        result = self.run_cli(
            home,
            ["task", "info", task_id, "--json"],
            environment,
        )
        return dict(json.loads(result.stdout)["task"])

    def model_info(
        self, home: Path, model_id: str, environment: dict[str, str]
    ) -> dict[str, Any]:
        result = self.run_cli(home, ["info", model_id, "--json"], environment)
        return dict(json.loads(result.stdout)["model"])

    def wait_for_terminal(
        self,
        home: Path,
        task_id: str,
        environment: dict[str, str],
        *,
        timeout: float = 15,
    ) -> dict[str, Any]:
        task = wait_for(
            f"task {task_id} to finish",
            lambda: self._terminal_task(home, task_id, environment),
            timeout=timeout,
        )
        if task["status"] != "completed":
            raise AcceptanceError(
                f"task {task_id} failed: {task.get('error_code')} {task.get('error_message')}"
            )
        return task

    def _terminal_task(
        self, home: Path, task_id: str, environment: dict[str, str]
    ) -> dict[str, Any] | None:
        task = self.task_info(home, task_id, environment)
        return task if task["status"] in {"completed", "failed", "canceled"} else None

    def stop_daemon(self, home: Path) -> None:
        socket_path = home / "daemon.sock"
        if not socket_path.exists():
            return
        request = {
            "protocol_version": 6,
            "request_id": REQUEST_ID,
            "method": "daemon.shutdown",
        }
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.settimeout(2)
                client.connect(str(socket_path))
                client.sendall(json.dumps(request).encode() + b"\n")
                client.recv(4096)
        except OSError:
            return
        wait_for(
            "daemon socket removal",
            lambda: True if not socket_path.exists() else None,
            timeout=5,
        )

    @contextmanager
    def case(
        self, fixture_document: dict[str, object], **overrides: str
    ) -> Iterator[tuple[Path, Path, dict[str, str]]]:
        with tempfile.TemporaryDirectory(prefix="modelship-phase3-") as directory:
            root = Path(directory)
            home = root / "home"
            fixture = root / "fixture.json"
            call_log = root / "worker-calls.jsonl"
            fixture.write_text(json.dumps(fixture_document))
            environment = self.environment(home, fixture, call_log, **overrides)
            try:
                yield home, call_log, environment
            finally:
                self.stop_daemon(home)


def source_fixture(
    *,
    revision: str,
    content: str,
    resolve_error: dict[str, object] | None = None,
    download_error: dict[str, object] | None = None,
) -> dict[str, object]:
    fixture: dict[str, object] = {
        "revision": revision,
        "files": [
            {"relative_path": "config.json", "content": "{}"},
            {"relative_path": "weights/model.bin", "content": content},
        ],
    }
    if resolve_error is not None:
        fixture["resolve_error"] = resolve_error
    if download_error is not None:
        fixture["download_error"] = download_error
    return fixture


def submitted_ids(result: subprocess.CompletedProcess[str]) -> tuple[str, str]:
    response = json.loads(result.stdout)
    assert_equal(response.get("type"), "pull_submitted", "pull response type")
    return str(response["model_id"]), str(response["task_id"])


def read_calls(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def call_pairs(path: Path) -> list[tuple[str, str]]:
    return [
        (str(call["source"]), str(call["operation"]))
        for call in read_calls(path)
        if call["operation"] in {"resolve", "download"}
    ]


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
        except (OSError, json.JSONDecodeError, subprocess.SubprocessError) as error:
            last_error = error
        time.sleep(interval)
    suffix = f"; last error: {last_error}" if last_error else ""
    raise AcceptanceError(f"timed out waiting for {description}{suffix}")


def test_resolve_fallback_records_actual_source(harness: Harness) -> None:
    fixture = {
        "modelscope": source_fixture(
            revision="unused-ms",
            content="unused",
            resolve_error={
                "code": "MODEL_NOT_FOUND",
                "message": "missing on modelscope",
            },
        ),
        "huggingface": source_fixture(revision="hf-commit", content="hf-payload"),
    }
    with harness.case(fixture) as (home, call_log, environment):
        model_id, task_id = submitted_ids(harness.pull(home, environment))
        task = harness.wait_for_terminal(home, task_id, environment)
        model = harness.model_info(home, model_id, environment)

        assert_equal(model["actual_source"], "huggingface", "resolved model source")
        assert_equal(model["resolved_revision"], "hf-commit", "resolved revision")
        assert_equal(task["current_source"], "huggingface", "task source")
        assert_equal(
            [
                (item["source"], item["status"], item["error_code"])
                for item in task["source_attempts"]
            ],
            [
                ("modelscope", "failed", "MODEL_NOT_FOUND"),
                ("huggingface", "succeeded", None),
            ],
            "resolve attempts",
        )
        assert_equal(
            call_pairs(call_log),
            [
                ("modelscope", "resolve"),
                ("huggingface", "resolve"),
                ("huggingface", "download"),
            ],
            "worker calls",
        )


def test_explicit_source_never_falls_back_and_redacts_token(harness: Harness) -> None:
    fixture = {
        "modelscope": source_fixture(
            revision="unused-ms",
            content="unused",
            resolve_error={
                "code": "MODEL_NOT_FOUND",
                "message": f"request failed with Bearer {SECRET} token={SECRET}",
            },
        ),
        "huggingface": source_fixture(revision="hf-commit", content="hf-payload"),
    }
    with harness.case(fixture, HF_TOKEN=SECRET) as (home, call_log, environment):
        result = harness.pull(
            home,
            environment,
            "--source",
            "modelscope",
            expected_code=4,
        )
        assert_equal(
            call_pairs(call_log),
            [("modelscope", "resolve")],
            "explicit-source worker calls",
        )
        assert "MODEL_NOT_FOUND" in result.stderr
        assert_secret_absent(result.stdout.encode(), "CLI stdout")
        assert_secret_absent(result.stderr.encode(), "CLI stderr")
        for path in [
            home / "models.db",
            home / "models.db-wal",
            home / "logs" / "modelshipd.log",
            call_log,
        ]:
            if path.exists():
                assert_secret_absent(path.read_bytes(), str(path))


def test_download_failure_switches_manifest_and_source(harness: Harness) -> None:
    fixture = {
        "modelscope": source_fixture(
            revision="ms-commit",
            content="ms-payload",
            download_error={
                "code": "NETWORK_ERROR",
                "message": "modelscope download unavailable",
                "retryable": False,
            },
        ),
        "huggingface": source_fixture(revision="hf-commit", content="hf-payload"),
    }
    with harness.case(fixture) as (home, call_log, environment):
        model_id, task_id = submitted_ids(harness.pull(home, environment))
        task = harness.wait_for_terminal(home, task_id, environment)
        model = harness.model_info(home, model_id, environment)

        assert_equal(model["actual_source"], "huggingface", "fallback model source")
        assert_equal(model["resolved_revision"], "hf-commit", "fallback revision")
        assert_equal(task["current_source"], "huggingface", "fallback task source")
        assert_equal(
            [
                (item["source"], item["status"], item["error_code"])
                for item in task["source_attempts"]
            ],
            [
                ("modelscope", "failed", "NETWORK_ERROR"),
                ("huggingface", "succeeded", None),
            ],
            "download fallback attempts",
        )
        assert "source_fallback" in [event["event_type"] for event in task["events"]]
        assert_equal(
            call_pairs(call_log),
            [
                ("modelscope", "resolve"),
                ("modelscope", "download"),
                ("huggingface", "resolve"),
                ("huggingface", "download"),
            ],
            "download fallback worker calls",
        )
        final_path = Path(model["final_path"])
        assert_equal(
            (final_path / "weights" / "model.bin").read_text(),
            "hf-payload",
            "fallback snapshot content",
        )


def test_reused_model_explicit_source_never_falls_back(harness: Harness) -> None:
    initial_fixture = {
        "modelscope": source_fixture(revision="ms-commit", content="ms-payload"),
        "huggingface": source_fixture(revision="hf-commit", content="hf-payload"),
    }
    with harness.case(initial_fixture) as (home, call_log, environment):
        _model_id, initial_task_id = submitted_ids(harness.pull(home, environment))
        harness.wait_for_terminal(home, initial_task_id, environment)

        failing_fixture = {
            "modelscope": source_fixture(
                revision="ms-commit",
                content="ms-payload",
                download_error={
                    "code": "NETWORK_ERROR",
                    "message": "modelscope download unavailable",
                    "retryable": False,
                },
            ),
            "huggingface": source_fixture(revision="hf-commit", content="hf-payload"),
        }
        Path(environment["MODELSHIP_ADAPTER_FIXTURE"]).write_text(
            json.dumps(failing_fixture)
        )
        _model_id, task_id = submitted_ids(
            harness.pull(
                home,
                environment,
                "--source",
                "modelscope",
                "--force",
                "--yes",
            )
        )
        task = wait_for(
            f"task {task_id} to fail",
            lambda: harness._terminal_task(home, task_id, environment),
            timeout=15,
        )

        assert_equal(task["status"], "failed", "explicit-source reused task status")
        assert_equal(
            task["current_source"], "modelscope", "explicit-source reused task source"
        )
        assert_equal(
            call_pairs(call_log),
            [
                ("modelscope", "resolve"),
                ("modelscope", "download"),
                ("modelscope", "resolve"),
                ("modelscope", "download"),
            ],
            "explicit-source reused worker calls",
        )


def assert_secret_absent(content: bytes, subject: str) -> None:
    if SECRET.encode() in content:
        raise AcceptanceError(f"token leaked into {subject}")


def test_missing_runtime_has_actionable_error(harness: Harness) -> None:
    fixture = {
        "modelscope": source_fixture(revision="ms-commit", content="payload"),
        "huggingface": source_fixture(revision="hf-commit", content="payload"),
    }
    with harness.case(
        fixture,
        MODELSHIP_WORKER_PYTHON="/definitely/missing/modelship-worker-python",
    ) as (home, _call_log, environment):
        result = harness.pull(
            home,
            environment,
            "--source",
            "huggingface",
            expected_code=6,
        )
        assert "WORKER_START_FAILED" in result.stderr
        assert "Install the worker from requirements.lock" in result.stderr
        assert "MODELSHIP_WORKER_PYTHON" in result.stderr


def test_completed_watch_restores_per_file_progress(harness: Harness) -> None:
    fixture = {
        "modelscope": source_fixture(revision="ms-commit", content="payload"),
        "huggingface": source_fixture(revision="hf-commit", content="payload"),
    }
    with harness.case(fixture) as (home, _call_log, environment):
        _model_id, task_id = submitted_ids(
            harness.pull(home, environment, "--source", "huggingface")
        )
        harness.wait_for_terminal(home, task_id, environment)

        json_watch = harness.run_cli(
            home,
            ["task", "watch", task_id, "--json"],
            environment,
        )
        snapshot = json.loads(json_watch.stdout.splitlines()[-1])
        assert_equal(snapshot["type"], "task_snapshot", "watch response type")
        assert_equal(
            {file["relative_path"]: file["status"] for file in snapshot["files"]},
            {"config.json": "completed", "weights/model.bin": "completed"},
            "restored file progress",
        )

        plain_watch = harness.run_cli(
            home,
            ["task", "watch", task_id],
            environment,
        )
        assert_equal(
            plain_watch.stdout.count("config.json"),
            1,
            "plain config progress line",
        )
        assert_equal(
            plain_watch.stdout.count("weights/model.bin"),
            1,
            "plain weights progress line",
        )
        progress_lines = [
            line
            for line in plain_watch.stdout.splitlines()
            if "config.json" in line or "weights/model.bin" in line
        ]
        assert_equal(len(progress_lines), 2, "plain aligned progress line count")
        assert_equal(
            progress_lines[0].index("config.json"),
            progress_lines[1].index("weights/model.bin"),
            "plain file name column",
        )
        if not plain_watch.stdout.rstrip().endswith("Completed: 2 files, 9 B"):
            raise AcceptanceError(f"missing final file summary:\n{plain_watch.stdout}")


TESTS: tuple[tuple[str, Callable[[Harness], None]], ...] = (
    (
        "v1 autostart survives terminal hangup",
        test_v1_autostart_survives_terminal_hangup,
    ),
    ("legacy half frame survives heartbeat", test_legacy_half_frame_survives_heartbeat),
    (
        "AC-04 resolve fallback records actual source",
        test_resolve_fallback_records_actual_source,
    ),
    (
        "AC-05 explicit source does not fallback and token is redacted",
        test_explicit_source_never_falls_back_and_redacts_token,
    ),
    (
        "download failure switches source and manifest",
        test_download_failure_switches_manifest_and_source,
    ),
    (
        "reused model explicit source does not fallback",
        test_reused_model_explicit_source_never_falls_back,
    ),
    (
        "missing Python runtime has actionable error",
        test_missing_runtime_has_actionable_error,
    ),
    (
        "completed watch restores per-file progress",
        test_completed_watch_restores_per_file_progress,
    ),
)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bin-dir",
        type=Path,
        default=Path("target/debug"),
        help="directory containing modelship and modelshipd",
    )
    parser.add_argument(
        "--worker-python",
        type=Path,
        default=Path(os.environ.get("MODELSHIP_WORKER_PYTHON", "python3")),
        help="Python executable with modelship_worker and locked dependencies installed",
    )
    return parser.parse_args()


def main() -> int:
    arguments = parse_arguments()
    harness = Harness(arguments.bin_dir, arguments.worker_python)
    started = time.monotonic()
    for name, test in TESTS:
        test_started = time.monotonic()
        test(harness)
        print(f"PASS  {name} ({time.monotonic() - test_started:.2f}s)", flush=True)
    print(
        f"PASS  stage 3 E2E ({len(TESTS)} scenarios, {time.monotonic() - started:.2f}s)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

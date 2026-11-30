#!/usr/bin/env python3
"""Black-box stage 4 acceptance tests for local snapshot consistency."""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any


def load_phase3() -> ModuleType:
    path = Path(__file__).resolve().parents[1] / "phase3" / "e2e.py"
    spec = importlib.util.spec_from_file_location("modelship_phase3_e2e", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load stage 3 harness: {path}")
    module = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(path.parent))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.pop(0)
    return module


PHASE3 = load_phase3()
AcceptanceError = PHASE3.AcceptanceError
Harness = PHASE3.Harness
assert_equal = PHASE3.assert_equal
submitted_ids = PHASE3.submitted_ids
wait_for = PHASE3.wait_for


def source_fixture(
    content: str,
    *,
    revision: str = "fixture-commit",
    **options: object,
) -> dict[str, object]:
    fixture: dict[str, object] = {
        "revision": revision,
        "files": [
            {"relative_path": "config.json", "content": "{}"},
            {"relative_path": "weights/model.bin", "content": content},
        ],
    }
    fixture.update(options)
    return fixture


def document(content: str, **options: object) -> dict[str, object]:
    source = source_fixture(content, **options)
    return {"huggingface": source, "modelscope": source}


def rewrite_fixture(environment: dict[str, str], fixture: dict[str, object]) -> None:
    Path(environment["MODELSHIP_ADAPTER_FIXTURE"]).write_text(json.dumps(fixture))


def pull_model(
    harness: Any,
    home: Path,
    environment: dict[str, str],
    model: str,
    *extra: str,
    expected_code: int = 0,
) -> subprocess.CompletedProcess[str]:
    return harness.run_cli(
        home,
        [
            "pull",
            model,
            "--source",
            "huggingface",
            "--dir",
            str(home / "storage"),
            "--detach",
            "--json",
            *extra,
        ],
        environment,
        expected_code=expected_code,
    )


def wait_terminal_any(
    harness: Any,
    home: Path,
    task_id: str,
    environment: dict[str, str],
    *,
    timeout: float = 15,
) -> dict[str, Any]:
    return wait_for(
        f"task {task_id} terminal state",
        lambda: harness._terminal_task(home, task_id, environment),
        timeout=timeout,
    )


def first_json_line(result: subprocess.CompletedProcess[str]) -> dict[str, Any]:
    lines = [line for line in result.stdout.splitlines() if line]
    if not lines:
        raise AcceptanceError(f"command produced no JSON: {result.args!r}")
    return dict(json.loads(lines[0]))


def task_count(home: Path) -> int:
    with sqlite3.connect(home / "models.db") as connection:
        row = connection.execute("SELECT count(*) FROM pull_tasks").fetchone()
    if row is None:
        raise AcceptanceError("task count query returned no row")
    return int(row[0])


def list_models(
    harness: Any,
    home: Path,
    environment: dict[str, str],
    status: str | None = None,
) -> list[dict[str, Any]]:
    arguments = ["list", "--json"]
    if status is not None:
        arguments.extend(["--status", status])
    result = harness.run_cli(home, arguments, environment)
    return list(json.loads(result.stdout)["models"])


def file_actions(call_log: Path) -> list[tuple[str, str]]:
    if not call_log.exists():
        return []
    actions = []
    for line in call_log.read_text().splitlines():
        call = json.loads(line)
        if str(call["operation"]).startswith("file_"):
            actions.append((str(call["operation"]), str(call["relative_path"])))
    return actions


def test_duplicate_confirmation_and_force(harness: Any) -> None:
    fixture = document("old-data")
    with harness.case(fixture) as (home, _call_log, environment):
        model_id, first_task = submitted_ids(
            pull_model(harness, home, environment, "owner/repo")
        )
        harness.wait_for_terminal(home, first_task, environment)
        model = harness.model_info(home, model_id, environment)
        final_path = Path(model["final_path"])
        old_payload = (final_path / "weights/model.bin").read_bytes()
        before = task_count(home)

        refused = pull_model(
            harness,
            home,
            environment,
            "owner/repo",
            expected_code=2,
        )
        if "INTERACTION_REQUIRED" not in refused.stderr:
            raise AcceptanceError(f"missing confirmation error: {refused.stderr}")
        assert_equal(task_count(home), before, "unconfirmed task count")
        assert_equal(
            (final_path / "weights/model.bin").read_bytes(),
            old_payload,
            "unconfirmed snapshot",
        )

        forced = pull_model(
            harness,
            home,
            environment,
            "owner/repo",
            "--force",
            "--yes",
        )
        forced_model, forced_task = submitted_ids(forced)
        assert_equal(forced_model, model_id, "forced model ID")
        if forced_task == first_task:
            raise AcceptanceError("forced re-download reused the completed task ID")
        harness.wait_for_terminal(home, forced_task, environment)
        assert_equal(task_count(home), before + 1, "forced task count")


def test_retry_reuses_files_and_restart_is_scoped(harness: Any) -> None:
    partial = document(
        "resume-data",
        download_error_after_files=1,
        download_error_after_files_detail={
            "code": "SERVER_ERROR",
            "message": "injected partial failure",
            "retryable": False,
        },
    )
    with harness.case(partial) as (home, call_log, environment):
        model_id, failed_task = submitted_ids(
            pull_model(harness, home, environment, "owner/resume")
        )
        failed = wait_terminal_any(harness, home, failed_task, environment)
        assert_equal(failed["status"], "failed", "partial task status")
        failed_key = str(failed["staging_key"])
        rewrite_fixture(environment, document("resume-data"))

        retry = harness.run_cli(
            home,
            ["retry", failed_task, "--json"],
            environment,
            timeout=20,
        )
        retry_response = first_json_line(retry)
        retry_task = str(retry_response["task_id"])
        if retry_task == failed_task:
            raise AcceptanceError("retry reused the failed task ID")
        retried = harness.task_info(home, retry_task, environment)
        assert_equal(retried["status"], "completed", "retry status")
        assert_equal(retried["parent_task_id"], failed_task, "retry parent")
        assert_equal(retried["staging_key"], failed_key, "retry staging key")
        if ("file_reused", "config.json") not in file_actions(call_log):
            raise AcceptanceError(
                f"retry did not reuse config.json: {file_actions(call_log)}"
            )
        watch = harness.run_cli(
            home,
            ["task", "watch", retry_task, "--json"],
            environment,
        )
        snapshot = json.loads(watch.stdout.splitlines()[-1])
        statuses = {file["relative_path"]: file["status"] for file in snapshot["files"]}
        assert_equal(statuses["config.json"], "cached", "retried cached file")
        assert_equal(
            statuses["weights/model.bin"],
            "completed",
            "retried downloaded file",
        )
        model = harness.model_info(home, model_id, environment)
        assert_equal(
            (Path(model["final_path"]) / "weights/model.bin").read_text(),
            "resume-data",
            "retried payload",
        )

        rewrite_fixture(environment, partial)
        _, restart_parent = submitted_ids(
            pull_model(harness, home, environment, "owner/restart")
        )
        restart_failed = wait_terminal_any(harness, home, restart_parent, environment)
        assert_equal(restart_failed["status"], "failed", "restart parent status")
        old_root = (
            home / "storage" / ".modelship-staging" / str(restart_failed["staging_key"])
        )
        unrelated = home / "storage" / ".modelship-staging" / "unrelated"
        unrelated.mkdir(parents=True)
        (unrelated / "keep").write_text("keep")
        rewrite_fixture(environment, document("resume-data"))
        restarted = harness.run_cli(
            home,
            ["retry", restart_parent, "--restart", "--json"],
            environment,
            timeout=20,
        )
        restarted_task = str(first_json_line(restarted)["task_id"])
        restarted_info = harness.task_info(home, restarted_task, environment)
        assert_equal(restarted_info["status"], "completed", "restart status")
        if restarted_info["staging_key"] == restart_failed["staging_key"]:
            raise AcceptanceError("--restart reused the old staging key")
        if old_root.exists():
            raise AcceptanceError("--restart left the old staging root")
        assert_equal((unrelated / "keep").read_text(), "keep", "unrelated staging")


def test_list_status_filters(harness: Any) -> None:
    with harness.case(document("completed")) as (home, _call_log, environment):
        completed_model, completed_task = submitted_ids(
            pull_model(harness, home, environment, "owner/completed")
        )
        harness.wait_for_terminal(home, completed_task, environment)

        rewrite_fixture(
            environment,
            document(
                "failed",
                download_error={
                    "code": "FORBIDDEN",
                    "message": "injected terminal failure",
                    "retryable": False,
                },
            ),
        )
        failed_model, failed_task = submitted_ids(
            pull_model(harness, home, environment, "owner/failed")
        )
        assert_equal(
            wait_terminal_any(harness, home, failed_task, environment)["status"],
            "failed",
            "failed filter fixture",
        )

        rewrite_fixture(
            environment,
            document("active", download_delay_seconds=2),
        )
        active_model, _active_task = submitted_ids(
            pull_model(harness, home, environment, "owner/active")
        )
        active = wait_for(
            "active model listing",
            lambda: list_models(harness, home, environment, "active") or None,
            timeout=5,
        )

        assert_equal(
            [item["model_id"] for item in list_models(harness, home, environment)],
            [completed_model],
            "default completed filter",
        )
        assert_equal(
            [
                item["model_id"]
                for item in list_models(harness, home, environment, "failed")
            ],
            [failed_model],
            "failed filter",
        )
        assert_equal(
            [item["model_id"] for item in active], [active_model], "active filter"
        )
        assert_equal(
            {
                item["model_id"]
                for item in list_models(harness, home, environment, "all")
            },
            {completed_model, failed_model, active_model},
            "all filter",
        )


def test_checksum_failure_preserves_old_snapshot(harness: Any) -> None:
    with harness.case(document("old-data")) as (home, call_log, environment):
        model_id, old_task = submitted_ids(
            pull_model(harness, home, environment, "owner/checksum")
        )
        harness.wait_for_terminal(home, old_task, environment)
        model = harness.model_info(home, model_id, environment)
        final_path = Path(model["final_path"])
        assert_equal(
            (final_path / "weights/model.bin").read_text(),
            "old-data",
            "old checksum fixture",
        )
        corrupt = document("new-data")
        source = corrupt["huggingface"]
        assert isinstance(source, dict)
        files = source["files"]
        assert isinstance(files, list)
        files[1]["download_content"] = "bad-data"
        corrupt["modelscope"] = source
        rewrite_fixture(environment, corrupt)

        _, failed_task = submitted_ids(
            pull_model(
                harness,
                home,
                environment,
                "owner/checksum",
                "--force",
                "--yes",
            )
        )
        failed = wait_terminal_any(harness, home, failed_task, environment)
        assert_equal(failed["status"], "failed", "checksum task status")
        assert_equal(failed["error_code"], "INTEGRITY_ERROR", "checksum error code")
        assert_equal(
            (final_path / "weights/model.bin").read_text(),
            "old-data",
            "old snapshot after checksum failure",
        )
        completed = list_models(harness, home, environment)
        assert_equal(len(completed), 1, "completed listing after checksum failure")
        assert_equal(completed[0]["task_id"], old_task, "preserved completed task")
        harness.run_cli(home, ["remove", model_id, "--yes", "--json"], environment)
        rewrite_fixture(environment, document("old-data"))
        calls_before_restore = PHASE3.call_pairs(call_log)
        restored_model, restored_task = submitted_ids(
            pull_model(harness, home, environment, "owner/checksum")
        )
        assert_equal(restored_model, model_id, "restored model after failed redownload")
        assert_equal(restored_task, old_task, "restoration returns completed task")
        harness.wait_for_terminal(home, restored_task, environment)
        new_calls = PHASE3.call_pairs(call_log)[len(calls_before_restore) :]
        if any(operation == "download" for _, operation in new_calls):
            raise AcceptanceError("registration restoration started another download")


def test_disk_full_error_is_durable(harness: Any) -> None:
    fixture = document(
        "payload",
        download_error={
            "code": "DISK_FULL",
            "message": "injected disk full",
            "retryable": False,
        },
    )
    with harness.case(fixture) as (home, _call_log, environment):
        _, task_id = submitted_ids(
            pull_model(harness, home, environment, "owner/disk-full")
        )
        task = wait_terminal_any(harness, home, task_id, environment)
        assert_equal(task["status"], "failed", "disk-full task status")
        assert_equal(task["error_code"], "DISK_FULL", "disk-full error code")


def test_commit_crash_points_recover(harness: Any) -> None:
    for point in (
        "before_verify",
        "before_exchange",
        "after_exchange",
        "before_db_commit",
    ):
        with harness.case(document("old-data")) as (home, _call_log, environment):
            model_id, old_task = submitted_ids(
                pull_model(harness, home, environment, f"owner/crash-{point}")
            )
            harness.wait_for_terminal(home, old_task, environment)
            harness.stop_daemon(home)
            rewrite_fixture(environment, document("new-data"))
            crashing = environment.copy()
            crashing["MODELSHIP_COMMIT_CRASH_POINT"] = point
            _, task_id = submitted_ids(
                pull_model(
                    harness,
                    home,
                    crashing,
                    f"owner/crash-{point}",
                    "--force",
                    "--yes",
                )
            )
            time.sleep(0.3)
            recovery = environment.copy()
            recovery["MODELSHIP_RECOVERY_TIMEOUT_SECONDS"] = "0"
            task = wait_for(
                f"{point} recovery",
                lambda task_id=task_id, recovery=recovery: terminal_or_none(
                    harness, home, task_id, recovery
                ),
                timeout=20,
                interval=0.1,
            )
            assert_equal(task["status"], "completed", f"{point} recovered status")
            model = harness.model_info(home, model_id, recovery)
            assert_equal(
                (Path(model["final_path"]) / "weights/model.bin").read_text(),
                "new-data",
                f"{point} recovered payload",
            )
            journals = list((home / "storage" / ".modelship-journal").glob("*.json"))
            assert_equal(journals, [], f"{point} journal cleanup")


def terminal_or_none(
    harness: Any,
    home: Path,
    task_id: str,
    environment: dict[str, str],
) -> dict[str, Any] | None:
    try:
        task = harness.task_info(home, task_id, environment)
    except AcceptanceError:
        return None
    return task if task["status"] in {"completed", "failed", "canceled"} else None


TESTS: tuple[tuple[str, Callable[[Any], None]], ...] = (
    ("AC-06 duplicate confirmation and force", test_duplicate_confirmation_and_force),
    (
        "AC-07 retry reuse and restart cleanup",
        test_retry_reuses_files_and_restart_is_scoped,
    ),
    ("AC-08 list status filters", test_list_status_filters),
    (
        "AC-09 checksum failure preserves old snapshot",
        test_checksum_failure_preserves_old_snapshot,
    ),
    ("disk-full error is durable", test_disk_full_error_is_durable),
    ("commit crash points recover", test_commit_crash_points_recover),
)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    parser.add_argument(
        "--worker-python",
        type=Path,
        default=Path(os.environ.get("MODELSHIP_WORKER_PYTHON", "python3")),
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
        f"PASS  stage 4 E2E ({len(TESTS)} scenarios, {time.monotonic() - started:.2f}s)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

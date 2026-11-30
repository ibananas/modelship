#!/usr/bin/env python3
"""Verify first use, restart and reinstallation with current candidate binaries."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

IPC_VERSION = 8
REGISTRY_FINGERPRINT = "modelship-registry-v2-p24-remote-20261029"


class FirstUseError(RuntimeError):
    """Raised when first use or current-version recovery loses durable state."""


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current-version", required=True)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    return parser.parse_args()


def run(
    command: list[str],
    *,
    environment: dict[str, str],
    cwd: Path,
    expected: int = 0,
    timeout: float = 300,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        command,
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )
    if result.returncode != expected:
        raise FirstUseError(
            f"command returned {result.returncode}, expected {expected}: {command!r}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    return result


def json_documents(result: subprocess.CompletedProcess[str]) -> list[dict[str, Any]]:
    documents = [
        json.loads(line) for line in result.stdout.splitlines() if line.strip()
    ]
    if not documents:
        raise FirstUseError(f"command returned no JSON documents: {result.args!r}")
    return documents


def run_json(
    executable: Path,
    arguments: list[str],
    *,
    environment: dict[str, str],
    cwd: Path,
    expected: int = 0,
    timeout: float = 300,
) -> list[dict[str, Any]]:
    return json_documents(
        run(
            [str(executable), *arguments, "--json"],
            environment=environment,
            cwd=cwd,
            expected=expected,
            timeout=timeout,
        )
    )


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_manifest(package_root: Path) -> None:
    lines = []
    for path in sorted(item for item in package_root.rglob("*") if item.is_file()):
        relative = path.relative_to(package_root)
        if relative == Path("MANIFEST.sha256"):
            continue
        lines.append(f"{sha256(path)}  {relative.as_posix()}")
    (package_root / "MANIFEST.sha256").write_text("\n".join(lines) + "\n")


def prepare_candidate_bundle(
    candidate: Path, workspace: Path, bin_dir: Path, current_version: str
) -> Path:
    """Make a disposable installer fixture using only current code and pinned QA deps."""
    for directory in ("bin", "worker", "wheelhouse", "runtime"):
        (candidate / directory).mkdir(parents=True, exist_ok=True)
    for name in ("modelship", "modelshipd"):
        shutil.copy2(bin_dir / name, candidate / "bin" / name)
    for name in ("install.sh", "uninstall.sh"):
        shutil.copy2(workspace / "packaging" / name, candidate / name)
    for name in ("LICENSE", "README.md", "README.en.md"):
        shutil.copy2(workspace / name, candidate / name)
    worker = workspace / "python/modelship-worker"
    for name in ("pyproject.toml", "requirements-runtime.lock"):
        shutil.copy2(worker / name, candidate / "worker" / name)
    environment = os.environ.copy()
    with tempfile.TemporaryDirectory(prefix="modelship-p29-worker-build-") as directory:
        worker_source = Path(directory)
        shutil.copy2(worker / "pyproject.toml", worker_source / "pyproject.toml")
        shutil.copytree(
            worker / "src",
            worker_source / "src",
            ignore=shutil.ignore_patterns("__pycache__", "*.egg-info"),
        )
        run(
            [
                sys.executable,
                "-m",
                "pip",
                "wheel",
                "--no-deps",
                "--no-build-isolation",
                "--no-index",
                "--wheel-dir",
                str(candidate / "wheelhouse"),
                str(worker_source),
            ],
            environment=environment,
            cwd=worker_source,
        )
    wheel = (
        candidate / f"wheelhouse/modelship_worker-{current_version}-py3-none-any.whl"
    )
    if not wheel.is_file():
        raise FirstUseError(f"current worker wheel is missing: {wheel}")
    runtime = candidate / "runtime/python"
    shutil.copytree(Path(sys.prefix), runtime, symlinks=True)
    for directory in (runtime, *(path for path in runtime.rglob("*") if path.is_dir())):
        directory.chmod(directory.stat().st_mode | stat.S_IWUSR)
    run(
        [
            str(runtime / "bin/python3"),
            "-I",
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            str(wheel),
        ],
        environment=environment,
        cwd=workspace,
    )
    (candidate / "PLATFORM").write_text(
        "format_version=1\nos=linux\narch=x86_64\nlibc=glibc\n"
        "glibc_min=2.28\nrust_target=x86_64-unknown-linux-gnu\n"
    )
    (candidate / "runtime/PYTHON_RUNTIME").write_text("version=3.10.20\n")
    run(
        [
            sys.executable,
            str(workspace / "tools/phase5/audit.py"),
            "--bin-dir",
            str(bin_dir),
            "--worker-python",
            sys.executable,
            "--license-output",
            str(candidate / "THIRD_PARTY_LICENSES.md"),
        ],
        environment=environment,
        cwd=workspace,
    )
    write_manifest(candidate)
    return runtime


def receive_line(stream: socket.socket) -> bytes:
    payload = bytearray()
    while not payload.endswith(b"\n"):
        block = stream.recv(4096)
        if not block:
            break
        payload.extend(block)
    return bytes(payload)


def daemon_pid(home: Path) -> int:
    request = {
        "protocol_version": IPC_VERSION,
        "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "method": "daemon.health",
        "params": {},
    }
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.settimeout(2)
        stream.connect(str(home / "daemon-v1.sock"))
        stream.sendall(json.dumps(request, separators=(",", ":")).encode() + b"\n")
        response = json.loads(receive_line(stream))
    return int(response["result"]["data"]["daemon_pid"])


def wait_for_exit(pid: int) -> None:
    for _ in range(200):
        if not Path(f"/proc/{pid}").exists():
            return
        time.sleep(0.05)
    raise FirstUseError(f"daemon process {pid} did not exit")


def task_id(documents: list[dict[str, Any]]) -> str:
    for document in reversed(documents):
        data = document.get("data")
        if isinstance(data, dict):
            task = data.get("task")
            if isinstance(task, dict) and isinstance(task.get("task_id"), str):
                return str(task["task_id"])
    raise FirstUseError(f"JSON stream contains no task identity: {documents}")


def task_model(database: Path, selected_task: str) -> str:
    with sqlite3.connect(database) as connection:
        row = connection.execute(
            "SELECT model_id FROM tasks WHERE task_id = ?", (selected_task,)
        ).fetchone()
    if row is None or row[0] is None:
        raise FirstUseError(f"task has no model: {selected_task}")
    return str(row[0])


def write_adapter_fixture(path: Path) -> None:
    source = {
        "revision": "p29-first-use-fixture-revision",
        "files": [
            {"relative_path": "config.json", "content": "{}\n"},
            {
                "relative_path": "weights/model.safetensors",
                "content": "p29-first-use-fixture-weights\n",
            },
        ],
    }
    path.write_text(json.dumps({"modelscope": source, "huggingface": source}))


def environment_for(base: dict[str, str], home: Path) -> dict[str, str]:
    environment = base.copy()
    environment["MODELSHIP_HOME"] = str(home)
    return environment


def create_key(path: Path, marker: str) -> None:
    payload = marker.encode("ascii") * 32
    if len(payload) != 32:
        raise FirstUseError("key marker must encode to exactly one ASCII byte")
    encoded = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    path.write_text(f"msk_{encoded}\n")
    path.chmod(0o600)


def server_status(document: dict[str, Any]) -> dict[str, Any]:
    data = document.get("data")
    if not isinstance(data, dict):
        raise FirstUseError(f"server result has no data: {document}")
    server = data.get("server", data)
    if not isinstance(server, dict):
        raise FirstUseError(f"server result has no status: {document}")
    return server


def registry_rows(
    database: Path, query: str, values: tuple[object, ...] = ()
) -> list[list[Any]]:
    with sqlite3.connect(f"file:{database}?mode=ro", uri=True) as connection:
        return [list(row) for row in connection.execute(query, values)]


def model_payloads(database: Path) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    for model_id, final_path in registry_rows(
        database,
        "SELECT model_id, final_path FROM models WHERE state = 'ready' ORDER BY model_id",
    ):
        root = Path(str(final_path))
        if not root.is_dir():
            raise FirstUseError(f"ready model payload is missing: {model_id} {root}")
        result[str(model_id)] = {
            path.relative_to(root).as_posix(): sha256(path)
            for path in sorted(root.rglob("*"))
            if path.is_file()
        }
    return result


def durable_snapshot(database: Path, task_ids: tuple[str, ...]) -> dict[str, Any]:
    placeholders = ",".join("?" for _ in task_ids)
    return {
        "metadata": registry_rows(
            database,
            "SELECT schema_version, schema_fingerprint FROM registry_metadata",
        ),
        "identity": registry_rows(
            database,
            "SELECT node_id, node_public_key, private_key_ref, created_at "
            "FROM remote_identity",
        ),
        "server": registry_rows(
            database,
            "SELECT desired_running, host, port, foreground, key_generation, "
            "bootstrap_key_ref, tls_mode, tls_cert_ref, tls_key_ref, tls_spki_sha256 "
            "FROM server_settings",
        ),
        "peers": registry_rows(
            database,
            "SELECT node_id, node_public_key, alias, last_observed_ip "
            "FROM remote_peers ORDER BY node_id",
        ),
        "endpoints": registry_rows(
            database,
            "SELECT peer_node_id, normalized_url, preferred, trust_mode, trust_ref, "
            "tls_spki_sha256 FROM remote_endpoints ORDER BY peer_node_id, normalized_url",
        ),
        "sessions": registry_rows(
            database,
            "SELECT peer_node_id, session_id, access_credential_ref, "
            "revoke_credential_ref, local_generation, disabled, revocation_state "
            "FROM client_sessions ORDER BY peer_node_id, session_id",
        ),
        "tasks": registry_rows(
            database,
            "SELECT task_id, kind, model_id, parent_task_id, remote_peer_id, "
            "remote_model_id, remote_task_id, operation_id, remote_commit_status, "
            "status, error_code, error_retryable FROM tasks "
            f"WHERE task_id IN ({placeholders}) ORDER BY task_id",
            task_ids,
        ),
        "models": registry_rows(
            database,
            "SELECT model_id, source, normalized_name, content_digest, final_path, "
            "source_peer_id, source_endpoint, remote_origin_json, state, latest_task_id "
            "FROM models ORDER BY model_id",
        ),
        "payloads": model_payloads(database),
    }


def assert_private_permissions(home: Path) -> None:
    private_directories = [home, home / "remote"]
    private_files = [home / "registry-v2.db"]
    remote = home / "remote"
    if remote.is_dir():
        private_directories.extend(path for path in remote.rglob("*") if path.is_dir())
        private_files.extend(path for path in remote.rglob("*") if path.is_file())
    for path in private_directories:
        if path.exists() and stat.S_IMODE(path.stat().st_mode) & 0o077:
            raise FirstUseError(
                f"private directory is accessible to other users: {path}"
            )
    for path in private_files:
        if path.exists() and stat.S_IMODE(path.stat().st_mode) & 0o077:
            raise FirstUseError(f"private file is accessible to other users: {path}")


def assert_no_migration_assets(home: Path) -> None:
    if (home / "migration-backups").exists():
        raise FirstUseError("current first use/recovery created migration assets")


def seed_remote_state(
    cli: Path,
    daemon: Path,
    *,
    base_environment: dict[str, str],
    root: Path,
    home_a: Path,
    home_b: Path,
) -> tuple[dict[str, Any], int]:
    env_a = environment_for(base_environment, home_a)
    env_b = environment_for(base_environment, home_b)
    storage_a = root / "storage-a"
    storage_b = root / "storage-b"
    storage_a.mkdir()
    storage_b.mkdir()
    run_json(cli, ["config", "--storage", str(storage_a)], environment=env_a, cwd=root)
    run_json(cli, ["config", "--storage", str(storage_b)], environment=env_b, cwd=root)

    local = root / "local-model-a"
    local.mkdir()
    (local / "config.json").write_text("{}\n")
    (local / "weights.bin").write_bytes(b"p29-local-model\n")
    local_task = task_id(
        run_json(
            cli,
            ["import", str(local), "--copy", "--name", "p29-first-use-local"],
            environment=env_a,
            cwd=root,
        )
    )
    _server_model_task = task_id(
        run_json(
            cli,
            ["pull", "Qwen/P29FirstUseRemote"],
            environment=env_b,
            cwd=root,
        )
    )

    key_a = root / "key-a"
    key_b = root / "key-b"
    create_key(key_a, "A")
    create_key(key_b, "B")
    started_a = server_status(
        run_json(
            cli,
            [
                "server",
                "start",
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--key-file",
                str(key_a),
            ],
            environment=env_a,
            cwd=root,
        )[0]
    )
    run_json(
        cli,
        ["server", "key", "rotate"],
        environment=env_a,
        cwd=root,
    )
    started_a = server_status(
        run_json(cli, ["server", "status"], environment=env_a, cwd=root)[0]
    )
    if int(started_a["key_generation"]) < 2:
        raise FirstUseError(f"server key generation did not rotate: {started_a}")
    started_b = server_status(
        run_json(
            cli,
            [
                "server",
                "start",
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--key-file",
                str(key_b),
            ],
            environment=env_b,
            cwd=root,
        )[0]
    )
    endpoint_b = str(started_b["connect_endpoints"][0])
    fingerprint_b = str(started_b["tls_spki_sha256"])
    login = run_json(
        cli,
        [
            "login",
            endpoint_b,
            "--alias",
            "gpu-b",
            "--key-file",
            str(key_b),
            "--fingerprint",
            fingerprint_b,
        ],
        environment=env_a,
        cwd=root,
    )[0]
    if login.get("type") != "login_result":
        raise FirstUseError(f"current login failed: {login}")

    remote_pull = task_id(
        run_json(
            cli,
            [
                "pull",
                "Qwen/P29FirstUseRemote",
                "--remote",
                "gpu-b",
                "--to",
                str(storage_a),
            ],
            environment=env_a,
            cwd=root,
        )
    )
    database_a = home_a / "registry-v2.db"
    local_model = task_model(database_a, local_task)
    completed_push_documents = run_json(
        cli,
        ["push", "--model-id", local_model, "gpu-b"],
        environment=env_a,
        cwd=root,
    )
    completed_push = task_id(completed_push_documents)
    if not any(
        document.get("type") == "transfer_receipt"
        for document in completed_push_documents
    ):
        raise FirstUseError("current push returned no persistent transfer receipt")

    run_json(cli, ["server", "stop"], environment=env_b, cwd=root)
    failed_push = task_id(
        run_json(
            cli,
            ["push", "--model-id", local_model, "gpu-b", "--background"],
            environment=env_a,
            cwd=root,
        )
    )
    run_json(
        cli,
        ["task", "--task-id", failed_push, "--watch"],
        environment=env_a,
        cwd=root,
        expected=1,
    )
    failed = registry_rows(
        database_a,
        "SELECT status, error_retryable FROM tasks WHERE task_id = ?",
        (failed_push,),
    )
    if failed != [["failed", 1]]:
        raise FirstUseError(f"offline current push is not retryable: {failed}")

    logout = run_json(
        cli,
        ["logout", "gpu-b"],
        environment=env_a,
        cwd=root,
        expected=1,
    )[0]
    items = logout.get("data", {}).get("items", [])
    if len(items) != 1 or items[0].get("result") != "pending":
        raise FirstUseError(f"offline current logout is not pending: {logout}")
    source = run_json(cli, ["list", "--from", "gpu-b"], environment=env_a, cwd=root)[0]
    if not source.get("data", {}).get("items"):
        raise FirstUseError(f"remote SOURCE fixture is missing: {source}")

    run(
        [str(daemon), "--home", str(home_b), "__shutdown-existing"],
        environment=env_b,
        cwd=root,
    )
    selected_tasks = (local_task, remote_pull, completed_push, failed_push)
    snapshot = durable_snapshot(database_a, selected_tasks)
    if snapshot["metadata"] != [["2", REGISTRY_FINGERPRINT]]:
        raise FirstUseError(f"current has an unexpected Registry identity: {snapshot}")
    if not any(row[6] == "pending" for row in snapshot["sessions"]):
        raise FirstUseError("current fixture has no pending logout state")
    if not any(row[8] == "completed" for row in snapshot["tasks"]):
        raise FirstUseError("current fixture has no completed push receipt")
    assert_private_permissions(home_a)
    return {
        "snapshot": snapshot,
        "selected_tasks": selected_tasks,
        "source_display": source["data"]["items"][0]["source_display"],
        "server": started_a,
    }, daemon_pid(home_a)


def assert_current_state(
    cli: Path,
    *,
    environment: dict[str, str],
    root: Path,
    home: Path,
    expected: dict[str, Any],
) -> int:
    database = home / "registry-v2.db"
    current = durable_snapshot(database, tuple(expected["selected_tasks"]))
    if current != expected["snapshot"]:
        raise FirstUseError("current-version recovery changed durable remote state")
    assert_no_migration_assets(home)
    status = server_status(
        run_json(cli, ["server", "status"], environment=environment, cwd=root)[0]
    )
    previous_status = expected["server"]
    for key in (
        "node_id",
        "host",
        "port",
        "key_generation",
        "tls_spki_sha256",
        "desired_running",
    ):
        if status.get(key) != previous_status.get(key):
            raise FirstUseError(f"server field changed during recovery: {key} {status}")
    if status.get("runtime_state") != "running":
        raise FirstUseError(f"desired listener was not restored: {status}")
    peer = run_json(
        cli, ["remote", "show", "gpu-b"], environment=environment, cwd=root
    )[0]
    if peer.get("type") != "remote_info":
        raise FirstUseError(f"peer/endpoint/alias state is unusable: {peer}")
    source = run_json(
        cli, ["list", "--from", "gpu-b"], environment=environment, cwd=root
    )[0]
    items = source.get("data", {}).get("items", [])
    if not items or items[0].get("source_display") != expected["source_display"]:
        raise FirstUseError(f"remote SOURCE changed during recovery: {source}")
    for selected_task in expected["selected_tasks"]:
        shown = run_json(
            cli,
            ["show", "--task-id", selected_task],
            environment=environment,
            cwd=root,
        )[0]
        if shown.get("type") != "task_info":
            raise FirstUseError(f"recovered task is not queryable: {shown}")
    assert_private_permissions(home)
    return daemon_pid(home)


def assert_active_reinstall_refused(
    cli: Path,
    install_command: list[str],
    environment: dict[str, str],
    root: Path,
    candidate: Path,
    home: Path,
    fixture: Path,
) -> None:
    original = fixture.read_text()
    slow = json.loads(original)
    for source in slow.values():
        source["download_delay_seconds"] = 30
    fixture.write_text(json.dumps(slow))
    active = task_id(
        run_json(
            cli,
            ["pull", "Qwen/P29Active", "--background"],
            environment=environment,
            cwd=root,
        )
    )
    database = home / "registry-v2.db"
    try:
        deadline = time.monotonic() + 10
        while registry_rows(
            database, "SELECT status FROM tasks WHERE task_id = ?", (active,)
        ) != [["downloading"]]:
            if time.monotonic() > deadline:
                raise FirstUseError(
                    "active reinstall fixture did not start downloading"
                )
            time.sleep(0.02)
        pid = daemon_pid(home)
        binary_hash = sha256(cli)
        refused = run(
            install_command, environment=environment, cwd=candidate, expected=3
        )
        if "active tasks are still running" not in refused.stderr:
            raise FirstUseError(
                f"installer did not explain active-task refusal: {refused}"
            )
        if daemon_pid(home) != pid or sha256(cli) != binary_hash:
            raise FirstUseError(
                "refused reinstall replaced the active daemon or binary"
            )
    finally:
        fixture.write_text(original)
        run_json(
            cli,
            ["task", "--task-id", active, "--cancel"],
            environment=environment,
            cwd=root,
        )
        deadline = time.monotonic() + 10
        while registry_rows(
            database, "SELECT status FROM tasks WHERE task_id = ?", (active,)
        ) != [["canceled"]]:
            if time.monotonic() > deadline:
                raise FirstUseError("active reinstall fixture did not cancel")
            time.sleep(0.02)


def main() -> int:
    arguments = parse_arguments()
    workspace = Path(__file__).resolve().parents[2]
    bin_dir = arguments.bin_dir.resolve()
    current_version = str(arguments.current_version)
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", current_version):
        raise FirstUseError(f"invalid current semantic version: {current_version}")

    with tempfile.TemporaryDirectory(prefix="modelship-p29-first-use-") as directory:
        root = Path(directory)
        candidate = root / "candidate"
        runtime = prepare_candidate_bundle(
            candidate, workspace, bin_dir, current_version
        )
        user_home = root / "user"
        home_a = root / "home-a"
        home_b = root / "home-b"
        prefix = root / "prefix"
        fixture = root / "adapter-fixture.json"
        user_home.mkdir()
        write_adapter_fixture(fixture)
        environment = os.environ.copy()
        environment.update(
            {
                "HOME": str(user_home),
                "MODELSHIP_HOME": str(home_a),
                "MODELSHIP_ADAPTER_FIXTURE": str(fixture),
                "MODELSHIP_ADAPTER_FIXTURE_LOG": str(root / "fixture-calls.jsonl"),
                "MODELSHIP_RETRY_DELAYS_MS": "1,1,1",
                "SHELL": "/bin/sh",
                "MODELSHIP_INSTALL_RUNTIME_TEMPLATE": str(runtime),
            }
        )
        environment.pop("MODELSHIP_LEGACY_CLI", None)
        environment.pop("MODELSHIP_WORKER_PYTHON", None)
        install_command = [
            str(candidate / "install.sh"),
            "--prefix",
            str(prefix),
            "--no-path-update",
        ]
        run(install_command, environment=environment, cwd=candidate)
        cli = prefix / "bin/modelship"
        daemon = prefix / "bin/modelshipd"
        try:
            defaults = run_json(cli, ["config"], environment=environment, cwd=root)[0]
            if defaults["data"]["pull_concurrency"] != 5:
                raise FirstUseError(f"first-use defaults are invalid: {defaults}")
            empty = run_json(cli, ["list"], environment=environment, cwd=root)[0]
            if empty["data"]["items"]:
                raise FirstUseError(f"first-use catalog is not empty: {empty}")
            uninitialized = run(
                [str(cli), "server", "status", "--json"],
                environment=environment,
                cwd=root,
                expected=1,
            )
            status = json.loads(uninitialized.stderr)
            if status.get("error", {}).get("code") != "STATE_CONFLICT":
                raise FirstUseError(f"unexpected uninitialized server status: {status}")
            if registry_rows(
                home_a / "registry-v2.db", "SELECT count(*) FROM server_settings"
            ) != [[0]]:
                raise FirstUseError("first use unexpectedly initialized a listener")
            assert_no_migration_assets(home_a)
            expected, initial_pid = seed_remote_state(
                cli,
                daemon,
                base_environment=environment,
                root=root,
                home_a=home_a,
                home_b=home_b,
            )
            run(
                [str(daemon), "--home", str(home_a), "__shutdown-existing"],
                environment=environment,
                cwd=root,
            )
            wait_for_exit(initial_pid)
            restarted_pid = assert_current_state(
                cli,
                environment=environment,
                root=root,
                home=home_a,
                expected=expected,
            )
            reinstalled = run(install_command, environment=environment, cwd=candidate)
            if "Stopped running ModelShip daemon." not in reinstalled.stdout:
                raise FirstUseError("reinstallation did not stop the current daemon")
            wait_for_exit(restarted_pid)
            version_output = run(
                [str(cli), "--version"], environment=environment, cwd=root
            ).stdout
            if current_version not in version_output:
                raise FirstUseError(f"unexpected installed version: {version_output}")
            current_pid = assert_current_state(
                cli,
                environment=environment,
                root=root,
                home=home_a,
                expected=expected,
            )
            if current_pid in (initial_pid, restarted_pid):
                raise FirstUseError("reinstallation reused a stopped daemon process")
            assert_active_reinstall_refused(
                cli,
                install_command,
                environment,
                root,
                candidate,
                home_a,
                fixture,
            )
            before_uninstall = durable_snapshot(
                home_a / "registry-v2.db",
                tuple(expected["selected_tasks"]),
            )
            uninstalled = run(
                [str(candidate / "uninstall.sh"), "--prefix", str(prefix)],
                environment=environment,
                cwd=candidate,
            )
            if "Stopped running ModelShip daemon." not in uninstalled.stdout:
                raise FirstUseError("uninstall did not safely stop the current daemon")
            wait_for_exit(current_pid)
            if cli.exists() or (prefix / "lib/modelship").exists():
                raise FirstUseError("uninstall retained executables or runtime")
            if (
                durable_snapshot(
                    home_a / "registry-v2.db", tuple(expected["selected_tasks"])
                )
                != before_uninstall
            ):
                raise FirstUseError("uninstall changed home/storage data")
            assert_private_permissions(home_a)
        finally:
            for home in (home_a, home_b):
                run(
                    [
                        str(candidate / "bin/modelshipd"),
                        "--home",
                        str(home),
                        "__shutdown-existing",
                    ],
                    environment=environment,
                    cwd=root,
                )

    print(
        f"PASS  V{current_version} first use, restart and same-version reinstallation: "
        "default config, local commands, bundled worker, identity/TLS/key/listener, "
        "peer/endpoint/alias, SOURCE, receipt, pending logout, retryable transfer, "
        "private permissions, IDs and model bytes, active-task refusal and uninstall; "
        "no migration assets"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

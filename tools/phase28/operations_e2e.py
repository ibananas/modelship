#!/usr/bin/env python3
"""Exercise P28 backup/restore and offline TCP/TLS passthrough operations."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import select
import shutil
import socket
import sqlite3
import stat
import subprocess
import tempfile
import threading
from pathlib import Path
from typing import Any

from typing_extensions import Self


class OperationsError(RuntimeError):
    """Raised when an operational example is not executable or reproducible."""


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    parser.add_argument("--worker-python", type=Path, required=True)
    return parser.parse_args()


def run(
    command: list[str],
    *,
    environment: dict[str, str],
    cwd: Path,
    expected: int = 0,
    timeout: float = 120,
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
        raise OperationsError(
            f"command returned {result.returncode}, expected {expected}: {command!r}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    return result


def documents(result: subprocess.CompletedProcess[str]) -> list[dict[str, Any]]:
    parsed = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    if not parsed:
        raise OperationsError(f"command returned no JSON documents: {result.args!r}")
    return parsed


class Harness:
    def __init__(self, root: Path, bin_dir: Path, worker: Path) -> None:
        self.root = root
        self.cli = bin_dir / "modelship"
        self.daemon = bin_dir / "modelshipd"
        self.worker = worker
        self.fixture = root / "fixture.json"
        source = {
            "revision": "p28-operations-fixture",
            "files": [
                {"relative_path": "config.json", "content": "{}\n"},
                {"relative_path": "weights.bin", "content": "operations-weights\n"},
            ],
        }
        self.fixture.write_text(
            json.dumps({"huggingface": source, "modelscope": source})
        )

    def environment(self, home: Path) -> dict[str, str]:
        environment = os.environ.copy()
        environment.update(
            {
                "HOME": str(self.root / "user"),
                "MODELSHIP_HOME": str(home),
                "MODELSHIP_DAEMON_PATH": str(self.daemon),
                "MODELSHIP_WORKER_PYTHON": str(self.worker),
                "MODELSHIP_ADAPTER_FIXTURE": str(self.fixture),
                "MODELSHIP_ADAPTER_FIXTURE_LOG": str(self.root / "fixture.jsonl"),
                "MODELSHIP_RETRY_DELAYS_MS": "1,1,1",
            }
        )
        return environment

    def json(
        self,
        home: Path,
        arguments: list[str],
        *,
        expected: int = 0,
        timeout: float = 120,
    ) -> list[dict[str, Any]]:
        return documents(
            run(
                [str(self.cli), *arguments, "--json"],
                environment=self.environment(home),
                cwd=self.root,
                expected=expected,
                timeout=timeout,
            )
        )

    def stop(self, home: Path) -> None:
        run(
            [str(self.daemon), "--home", str(home), "__shutdown-existing"],
            environment=self.environment(home),
            cwd=self.root,
        )


def task_id(items: list[dict[str, Any]]) -> str:
    for item in reversed(items):
        data = item.get("data")
        if isinstance(data, dict):
            task = data.get("task")
            if isinstance(task, dict) and isinstance(task.get("task_id"), str):
                return str(task["task_id"])
    raise OperationsError(f"no task identity in JSON stream: {items}")


def task_model(database: Path, selected_task: str) -> str:
    with sqlite3.connect(database) as connection:
        row = connection.execute(
            "SELECT model_id FROM tasks WHERE task_id = ?", (selected_task,)
        ).fetchone()
    if row is None or row[0] is None:
        raise OperationsError(f"task has no model: {selected_task}")
    return str(row[0])


def server(document: dict[str, Any]) -> dict[str, Any]:
    data = document.get("data")
    if not isinstance(data, dict):
        raise OperationsError(f"server document has no data: {document}")
    status = data.get("server", data)
    if not isinstance(status, dict):
        raise OperationsError(f"server document has no status: {document}")
    return status


def create_key(path: Path, marker: str) -> None:
    payload = marker.encode("ascii") * 32
    if len(payload) != 32:
        raise OperationsError("key marker must encode to exactly one ASCII byte")
    encoded = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    path.write_text(f"msk_{encoded}\n")
    path.chmod(0o600)


def file_hashes(root: Path) -> dict[str, str]:
    result = {}
    for path in sorted(root.rglob("*")):
        if path.is_file():
            result[path.relative_to(root).as_posix()] = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
    return result


def stable_database_snapshot(database: Path) -> dict[str, list[list[Any]]]:
    queries = {
        "metadata": "SELECT schema_version, schema_fingerprint FROM registry_metadata",
        "identity": "SELECT * FROM remote_identity ORDER BY singleton",
        "peers": "SELECT * FROM remote_peers ORDER BY node_id",
        "endpoints": "SELECT * FROM remote_endpoints ORDER BY endpoint_id",
        "settings": (
            "SELECT desired_running, host, port, foreground, key_generation, "
            "bootstrap_key_ref, tls_mode, tls_cert_ref, tls_key_ref, tls_spki_sha256 "
            "FROM server_settings"
        ),
        "sessions": (
            "SELECT peer_node_id, session_id, local_generation, disabled, "
            "revocation_state FROM client_sessions ORDER BY peer_node_id, session_id"
        ),
        "models": (
            "SELECT model_id, source, content_digest, canonical_storage_root, final_path, "
            "source_peer_id, source_endpoint, state, latest_task_id "
            "FROM models ORDER BY model_id"
        ),
        "tasks": (
            "SELECT task_id, kind, model_id, remote_peer_id, remote_model_id, "
            "remote_task_id, operation_id, remote_commit_status, status "
            "FROM tasks ORDER BY task_id"
        ),
    }
    with sqlite3.connect(f"file:{database}?mode=ro", uri=True) as connection:
        return {
            name: [list(row) for row in connection.execute(query)]
            for name, query in queries.items()
        }


def permission_snapshot(home: Path) -> dict[str, int]:
    paths = [home, home / "registry-v2.db"]
    remote = home / "remote"
    if remote.exists():
        paths.extend(sorted(remote.rglob("*")))
        paths.append(remote)
    result = {
        path.relative_to(home.parent).as_posix(): stat.S_IMODE(path.stat().st_mode)
        for path in paths
        if path.exists()
    }
    for path, mode in result.items():
        if mode & 0o077:
            raise OperationsError(
                f"private backup input has broad mode {mode:o}: {path}"
            )
    return result


def tree_permission_snapshot(root: Path) -> dict[str, int]:
    return {
        path.relative_to(root).as_posix() if path != root else ".": stat.S_IMODE(
            path.lstat().st_mode
        )
        for path in [root, *sorted(root.rglob("*"))]
    }


def copy_home_for_backup(source: Path, destination: Path) -> None:
    ignored = {
        "daemon-v1.sock",
        "daemon-v1.lock",
        "registry-v2.db",
        "registry-v2.db-wal",
        "registry-v2.db-shm",
        "logs",
    }

    def ignore(_directory: str, names: list[str]) -> set[str]:
        return set(names) & ignored

    shutil.copytree(source, destination, copy_function=shutil.copy2, ignore=ignore)


def sqlite_backup(source: Path, destination: Path) -> None:
    original = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    backup = sqlite3.connect(destination)
    try:
        original.backup(backup)
        result = backup.execute("PRAGMA quick_check").fetchone()
        if result != ("ok",):
            raise OperationsError(f"backup Registry quick_check failed: {result}")
    finally:
        backup.close()
        original.close()
    destination.chmod(0o600)


def test_backup_restore(harness: Harness) -> None:
    home_a = harness.root / "backup-home-a"
    home_b = harness.root / "backup-home-b"
    storage_a = harness.root / "backup-storage-a"
    storage_b = harness.root / "backup-storage-b"
    storage_a.mkdir()
    storage_b.mkdir()
    harness.json(home_a, ["config", "--storage", str(storage_a)])
    harness.json(home_b, ["config", "--storage", str(storage_b)])

    source = harness.root / "backup-source"
    source.mkdir()
    (source / "config.json").write_text("{}\n")
    (source / "weights.bin").write_bytes(b"backup-restore-weights\n")
    imported = task_id(
        harness.json(
            home_a,
            ["import", str(source), "--copy", "--name", "p28-backup-model"],
        )
    )
    local_model = task_model(home_a / "registry-v2.db", imported)
    started_a = server(
        harness.json(home_a, ["server", "start", "--host", "127.0.0.1", "--port", "0"])[
            0
        ]
    )
    key_b = harness.root / "backup-key-b"
    create_key(key_b, "B")
    started_b = server(
        harness.json(
            home_b,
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
        )[0]
    )
    harness.json(
        home_a,
        [
            "login",
            str(started_b["connect_endpoints"][0]),
            "--alias",
            "backup-b",
            "--key-file",
            str(key_b),
            "--fingerprint",
            str(started_b["tls_spki_sha256"]),
        ],
    )
    pushed = harness.json(home_a, ["push", "--model-id", local_model, "backup-b"])
    if not any(item.get("type") == "transfer_receipt" for item in pushed):
        raise OperationsError("backup fixture did not create a completed receipt")

    harness.stop(home_b)
    harness.stop(home_a)
    database = home_a / "registry-v2.db"
    before_database = stable_database_snapshot(database)
    before_payloads = file_hashes(storage_a)
    before_permissions = permission_snapshot(home_a)
    before_storage_permissions = tree_permission_snapshot(storage_a)
    backup_root = harness.root / "quiescent-backup"
    backup_root.mkdir(mode=0o700)
    copy_home_for_backup(home_a, backup_root / "home")
    sqlite_backup(database, backup_root / "registry-v2.db")
    shutil.copytree(storage_a, backup_root / "storage", copy_function=shutil.copy2)

    shutil.rmtree(home_a)
    shutil.rmtree(storage_a)
    shutil.copytree(backup_root / "home", home_a, copy_function=shutil.copy2)
    shutil.copy2(backup_root / "registry-v2.db", database)
    shutil.copytree(backup_root / "storage", storage_a, copy_function=shutil.copy2)

    after_database = stable_database_snapshot(database)
    if after_database != before_database:
        raise OperationsError("restored Registry differs from the quiescent backup")
    if file_hashes(storage_a) != before_payloads:
        raise OperationsError("restored storage differs from the quiescent backup")
    if permission_snapshot(home_a) != before_permissions:
        raise OperationsError("restored private permissions differ from the backup")
    if tree_permission_snapshot(storage_a) != before_storage_permissions:
        raise OperationsError("restored storage permissions differ from the backup")
    restored = server(harness.json(home_a, ["server", "status"])[0])
    for key in ("node_id", "port", "key_generation", "tls_spki_sha256"):
        if restored.get(key) != started_a.get(key):
            raise OperationsError(f"restored server identity changed: {key} {restored}")
    if restored.get("runtime_state") != "running":
        raise OperationsError(f"restored desired listener did not restart: {restored}")
    peer = harness.json(home_a, ["remote", "show", "backup-b"])[0]
    if peer.get("type") != "remote_info":
        raise OperationsError(f"restored peer is unusable: {peer}")
    receipt_task = task_id(pushed)
    shown = harness.json(home_a, ["show", "--task-id", receipt_task])[0]
    task = shown.get("data", {}).get("task", {})
    if task.get("remote_commit_status") != "completed":
        raise OperationsError(f"restored receipt is unusable: {shown}")
    harness.stop(home_a)
    print(
        "PASS  P28 quiescent home/SQLite/storage backup restored identity, TLS, "
        "permissions, models, peer, receipt, desired listener, and payload bytes"
    )


class TcpProxy:
    def __init__(self, target_host: str, target_port: int) -> None:
        self.target = (target_host, target_port)
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.2)
        self.port = int(self.listener.getsockname()[1])
        self.stop_event = threading.Event()
        self.bytes_forwarded = 0
        self.lock = threading.Lock()
        self.workers: list[threading.Thread] = []
        self.thread = threading.Thread(target=self._accept, daemon=True)

    def __enter__(self) -> Self:
        self.thread.start()
        return self

    def __exit__(self, *_args: object) -> None:
        self.stop_event.set()
        try:
            socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
        except OSError:
            pass
        self.thread.join(timeout=2)
        self.listener.close()
        for worker in self.workers:
            worker.join(timeout=2)

    def _accept(self) -> None:
        while not self.stop_event.is_set():
            try:
                client, _address = self.listener.accept()
            except TimeoutError:
                continue
            worker = threading.Thread(target=self._forward, args=(client,), daemon=True)
            self.workers.append(worker)
            worker.start()

    def _forward(self, client: socket.socket) -> None:
        try:
            upstream = socket.create_connection(self.target, timeout=2)
        except OSError:
            client.close()
            return
        with client, upstream:
            client.setblocking(False)
            upstream.setblocking(False)
            peers = {client: upstream, upstream: client}
            while not self.stop_event.is_set():
                readable, _, _ = select.select(list(peers), [], [], 0.2)
                if not readable:
                    continue
                for source in readable:
                    try:
                        payload = source.recv(64 * 1024)
                    except BlockingIOError:
                        continue
                    if not payload:
                        return
                    peers[source].sendall(payload)
                    with self.lock:
                        self.bytes_forwarded += len(payload)


def test_tcp_tls_passthrough(harness: Harness) -> None:
    client_home = harness.root / "proxy-client"
    server_home = harness.root / "proxy-server"
    key = harness.root / "proxy-key"
    create_key(key, "P")
    started = server(
        harness.json(
            server_home,
            [
                "server",
                "start",
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--key-file",
                str(key),
            ],
        )[0]
    )
    with TcpProxy("127.0.0.1", int(started["port"])) as proxy:
        login = harness.json(
            client_home,
            [
                "login",
                f"https://127.0.0.1:{proxy.port}",
                "--alias",
                "proxy-b",
                "--key-file",
                str(key),
                "--fingerprint",
                str(started["tls_spki_sha256"]),
            ],
        )[0]
        peer = login.get("data", {}).get("peer", {})
        if peer.get("node_id") != started.get("node_id"):
            raise OperationsError(
                f"TCP proxy changed the verified node identity: {login}"
            )
        shown = harness.json(client_home, ["remote", "show", "proxy-b"])[0]
        remote = shown.get("data")
        if shown.get("type") != "remote_info" or not isinstance(remote, dict):
            raise OperationsError(f"TCP proxy returned invalid remote info: {shown}")
        endpoints = remote.get("endpoints", [])
        if (
            remote.get("node_id") != started.get("node_id")
            or not endpoints
            or endpoints[0].get("tls_spki_sha256") != started.get("tls_spki_sha256")
        ):
            raise OperationsError(f"TCP proxy changed the verified TLS SPKI: {shown}")
        harness.json(client_home, ["list", "--remote", "proxy-b"])
        if proxy.bytes_forwarded <= 0:
            raise OperationsError("TCP passthrough forwarded no TLS bytes")
    harness.stop(client_home)
    harness.stop(server_home)
    print(
        "PASS  P28 real offline TCP passthrough preserved end-to-end TLS SPKI and node ID"
    )


def main() -> int:
    arguments = parse_arguments()
    bin_dir = arguments.bin_dir.resolve()
    worker = Path(shutil.which(str(arguments.worker_python)) or arguments.worker_python)
    for executable in (bin_dir / "modelship", bin_dir / "modelshipd", worker):
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise OperationsError(f"missing executable: {executable}")
    with tempfile.TemporaryDirectory(prefix="modelship-p28-operations-") as directory:
        root = Path(directory)
        (root / "user").mkdir()
        harness = Harness(root, bin_dir, worker)
        test_backup_restore(harness)
        test_tcp_tls_passthrough(harness)
    print("PASS  P28 executable operations gate")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

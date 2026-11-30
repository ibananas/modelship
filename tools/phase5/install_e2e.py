#!/usr/bin/env python3
"""Install a release archive and run a clean-prefix ModelShip command loop."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import socket
import stat
import subprocess
import tarfile
import tempfile
import threading
import time
from pathlib import Path, PurePosixPath
from typing import Any


class InstallError(RuntimeError):
    """Raised when release installation or the installed command loop fails."""


def workspace_version() -> str:
    workspace = Path(__file__).resolve().parents[2]
    match = re.search(
        r'^version = "([0-9]+\.[0-9]+\.[0-9]+)"$',
        (workspace / "Cargo.toml").read_text(),
        re.MULTILINE,
    )
    if match is None:
        raise InstallError("cannot read workspace version from Cargo.toml")
    return match.group(1)


def workspace_ipc_protocol_version() -> int:
    workspace = Path(__file__).resolve().parents[2]
    match = re.search(
        r"^pub const IPC_PROTOCOL_VERSION: u32 = ([1-9][0-9]*);$",
        (workspace / "crates/modelship-core/src/ipc.rs").read_text(),
        re.MULTILINE,
    )
    if match is None:
        raise InstallError("cannot read workspace IPC protocol version")
    return int(match.group(1))


IPC_PROTOCOL_VERSION = workspace_ipc_protocol_version()


def workspace_v1_ipc_protocol_version() -> int:
    workspace = Path(__file__).resolve().parents[2]
    match = re.search(
        r"^pub const IPC_PROTOCOL_VERSION: u16 = ([1-9][0-9]*);$",
        (workspace / "crates/modelship-core/src/v1/ipc.rs").read_text(),
        re.MULTILINE,
    )
    if match is None:
        raise InstallError("cannot read workspace v1 IPC protocol version")
    return int(match.group(1))


V1_IPC_PROTOCOL_VERSION = workspace_v1_ipc_protocol_version()


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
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
        raise InstallError(
            f"command returned {result.returncode}, expected {expected}: {command!r}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    return result


def normalized_archive_parts(path: PurePosixPath) -> tuple[str, ...]:
    parts: list[str] = []
    if path.is_absolute():
        raise InstallError(f"unsafe archive path: {path}")
    for part in path.parts:
        if part in {"", "."}:
            continue
        if part == "..":
            if not parts:
                raise InstallError(f"unsafe archive path: {path}")
            parts.pop()
        else:
            parts.append(part)
    return tuple(parts)


def safe_extract(archive: Path, destination: Path) -> Path:
    with tarfile.open(archive, "r:gz") as bundle:
        members = bundle.getmembers()
        for member in members:
            parts = normalized_archive_parts(PurePosixPath(member.name))
            if not parts or member.islnk():
                raise InstallError(f"unsafe archive member: {member.name}")
            if member.issym():
                target = PurePosixPath(member.name).parent / member.linkname
                target_parts = normalized_archive_parts(target)
                if not target_parts or target_parts[0] != parts[0]:
                    raise InstallError(f"unsafe archive symlink: {member.name}")
        bundle.extractall(destination)
    roots = [path for path in destination.iterdir() if path.is_dir()]
    if len(roots) != 1:
        raise InstallError(f"release archive must contain one root directory: {roots}")
    return roots[0]


def installer_path(root: Path) -> Path:
    directory = root / "installer-bin"
    directory.mkdir()
    required_commands = (
        "chmod",
        "cp",
        "dirname",
        "getconf",
        "install",
        "ln",
        "mkdir",
        "mv",
        "rm",
        "sha256sum",
        "uname",
    )
    for command in required_commands:
        source = shutil.which(command)
        if source is None:
            raise InstallError(f"install E2E host command is missing: {command}")
        (directory / command).symlink_to(source)
    for python_name in ("python", "python3", "python3.10", "python3.11"):
        if shutil.which(python_name, path=str(directory)) is not None:
            raise InstallError(
                f"isolated installer PATH unexpectedly contains {python_name}"
            )
    return directory


def cli(
    modelship: Path,
    arguments: list[str],
    environment: dict[str, str],
    cwd: Path,
    *,
    expected: int = 0,
) -> subprocess.CompletedProcess[str]:
    return run(
        [str(modelship), *arguments],
        environment=environment,
        cwd=cwd,
        expected=expected,
        timeout=30,
    )


def daemon_health(home: Path) -> dict[str, Any]:
    socket_path = home / "daemon.sock"
    request = {
        "protocol_version": IPC_PROTOCOL_VERSION,
        "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "method": "daemon.health",
    }
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(2)
        client.connect(str(socket_path))
        client.sendall(json.dumps(request).encode() + b"\n")
        payload = client.recv(4096)
    response = dict(json.loads(payload))
    if response.get("type") != "health":
        raise InstallError(f"unexpected daemon health response: {response}")
    return response


def v1_daemon_health(home: Path) -> dict[str, Any]:
    request = {
        "protocol_version": V1_IPC_PROTOCOL_VERSION,
        "request_id": "req_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "method": "daemon.health",
        "params": {},
    }
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(2)
        client.connect(str(home / "daemon-v1.sock"))
        client.sendall(json.dumps(request).encode() + b"\n")
        with client.makefile("rb") as stream:
            payload = stream.readline(1024 * 1024 + 1)
    if not payload.endswith(b"\n"):
        raise InstallError("truncated v1 daemon health response")
    response = dict(json.loads(payload))
    result = response.get("result")
    if (
        response.get("protocol_version") != V1_IPC_PROTOCOL_VERSION
        or response.get("status") != "success"
        or not isinstance(result, dict)
        or result.get("type") != "health"
        or not isinstance(result.get("data"), dict)
    ):
        raise InstallError(f"unexpected v1 daemon health response: {response}")
    return dict(result["data"])


class LegacyDaemon:
    def __init__(self, home: Path) -> None:
        self.home = home
        self.socket_path = home / "daemon.sock"
        self.lock_path = home / "daemon.lock"
        self.requests: list[tuple[int, str]] = []
        self.ready = threading.Event()
        self.stopped = threading.Event()
        self.error: Exception | None = None
        self.thread = threading.Thread(target=self._serve, daemon=True)

    def start(self) -> None:
        self.thread.start()
        if not self.ready.wait(5):
            raise InstallError("legacy daemon did not become ready")
        if self.error is not None:
            raise InstallError(f"legacy daemon failed to start: {self.error}")

    def wait(self) -> None:
        self.thread.join(timeout=5)
        if self.thread.is_alive():
            raise InstallError("legacy daemon did not stop")
        if self.error is not None:
            raise InstallError(f"legacy daemon failed: {self.error}")

    def _serve(self) -> None:
        import fcntl

        try:
            self.home.mkdir(parents=True, exist_ok=True)
            with self.lock_path.open("w+") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
                    server.bind(str(self.socket_path))
                    server.listen()
                    self.ready.set()
                    while not self.stopped.is_set():
                        client, _ = server.accept()
                        with client, client.makefile("rb") as stream:
                            request = json.loads(stream.readline())
                            protocol_version = int(request["protocol_version"])
                            method = str(request["method"])
                            self.requests.append((protocol_version, method))
                            if protocol_version != 1:
                                response: dict[str, object] = {
                                    "protocol_version": 1,
                                    "request_id": request["request_id"],
                                    "type": "error",
                                    "error": {
                                        "code": "PROTOCOL_VERSION_MISMATCH",
                                        "message": (
                                            "unsupported IPC protocol version "
                                            f"{protocol_version}; expected 1"
                                        ),
                                        "retryable": False,
                                        "action": None,
                                    },
                                }
                            elif method == "models.list":
                                response = {
                                    "protocol_version": 1,
                                    "request_id": request["request_id"],
                                    "type": "models_list",
                                    "document": {"schema_version": 1, "models": []},
                                }
                            elif method == "daemon.shutdown":
                                response = {
                                    "protocol_version": 1,
                                    "request_id": request["request_id"],
                                    "type": "acknowledged",
                                }
                                self.stopped.set()
                            else:
                                raise InstallError(
                                    f"unexpected legacy daemon request: {request}"
                                )
                            client.sendall(json.dumps(response).encode() + b"\n")
                self.socket_path.unlink(missing_ok=True)
        # Propagate any background-thread failure through start() or wait().
        except Exception as error:  # noqa: BLE001
            self.error = error
            self.ready.set()


def wait_for_process_exit(pid: int) -> None:
    deadline = time.monotonic() + 5
    process = Path(f"/proc/{pid}")
    while process.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    if process.exists():
        raise InstallError(f"daemon pid {pid} survived install or uninstall")


def prepare_runtime_template(
    bundle: Path,
    destination: Path,
    environment: dict[str, str],
    cwd: Path,
) -> None:
    """Install worker dependencies once for all installer lifecycle checks."""
    shutil.copytree(bundle / "runtime/python", destination, symlinks=True)
    python = destination / "bin/python3"
    run(
        [
            str(python),
            "-I",
            "-m",
            "pip",
            "--isolated",
            "install",
            "--disable-pip-version-check",
            "--no-input",
            "--no-index",
            "--only-binary=:all:",
            "--find-links",
            str(bundle / "wheelhouse"),
            "--requirement",
            str(bundle / "worker/requirements-runtime.lock"),
            str(
                bundle
                / f"wheelhouse/modelship_worker-{workspace_version()}-py3-none-any.whl"
            ),
        ],
        environment=environment,
        cwd=cwd,
        timeout=300,
    )
    run(
        [
            str(python),
            "-I",
            "-c",
            "from modelship_worker import WORKER_PROTOCOL_VERSION; assert WORKER_PROTOCOL_VERSION == 2",
        ],
        environment=environment,
        cwd=cwd,
    )


def stop_v1_daemon(home: Path) -> None:
    socket_path = home / "daemon-v1.sock"
    if not socket_path.exists():
        return
    pid = int(v1_daemon_health(home)["daemon_pid"])
    try:
        os.kill(pid, signal.SIGINT)
    except ProcessLookupError:
        pass
    wait_for_process_exit(pid)
    if socket_path.exists():
        raise InstallError("v1 daemon left its socket behind")


def wait_for_completion(
    modelship: Path,
    task_id: str,
    environment: dict[str, str],
    cwd: Path,
) -> dict[str, Any]:
    deadline = time.monotonic() + 20
    latest: dict[str, Any] = {}
    while time.monotonic() < deadline:
        result = cli(modelship, ["task", "info", task_id, "--json"], environment, cwd)
        latest = dict(json.loads(result.stdout)["task"])
        if latest["status"] in {"completed", "failed", "canceled"}:
            break
        time.sleep(0.05)
    if latest.get("status") != "completed":
        raise InstallError(f"installed pull did not complete: {latest}")
    return latest


def wait_for_status(
    modelship: Path,
    task_id: str,
    expected: set[str],
    environment: dict[str, str],
    cwd: Path,
) -> dict[str, Any]:
    deadline = time.monotonic() + 20
    latest: dict[str, Any] = {}
    while time.monotonic() < deadline:
        result = cli(modelship, ["task", "info", task_id, "--json"], environment, cwd)
        latest = dict(json.loads(result.stdout)["task"])
        if latest["status"] in expected:
            return latest
        time.sleep(0.05)
    raise InstallError(
        f"task {task_id} did not reach {sorted(expected)} during install E2E: {latest}"
    )


def main() -> int:
    arguments = parse_arguments()
    archive = arguments.archive.resolve()
    with tempfile.TemporaryDirectory(prefix="modelship-install-e2e-") as directory:
        root = Path(directory)
        bundle = safe_extract(archive, root / "bundle")
        prefix = root / "prefix"
        home = root / "home"
        shell_home = root / "shell-home"
        shell_home.mkdir()
        storage = root / "storage"
        fixture = root / "fixture.json"
        fixture.write_text(
            json.dumps(
                {
                    "huggingface": {
                        "revision": "install-e2e-commit",
                        "files": [
                            {"relative_path": "config.json", "content": "{}"},
                            {
                                "relative_path": "weights/model.bin",
                                "content": "installed",
                            },
                        ],
                    }
                }
            )
        )
        environment = os.environ.copy()
        for name in (
            "MODELSHIP_DAEMON_PATH",
            "MODELSHIP_WORKER_PYTHON",
            "MODELSHIP_USE_FAKE_WORKER",
        ):
            environment.pop(name, None)
        environment.update(
            {
                "ALL_PROXY": "http://127.0.0.1:9",
                "HTTP_PROXY": "http://127.0.0.1:9",
                "HTTPS_PROXY": "http://127.0.0.1:9",
                "HOME": str(shell_home),
                "MODELSHIP_HOME": str(home),
                "MODELSHIP_ADAPTER_FIXTURE": str(fixture),
                "MODELSHIP_RETRY_DELAYS_MS": "1,1,1",
                "NO_PROXY": "",
                "PATH": str(installer_path(root)),
                "PIP_DEFAULT_TIMEOUT": "1",
                "PIP_EXTRA_INDEX_URL": "http://127.0.0.1:9/extra",
                "PIP_INDEX_URL": "http://127.0.0.1:9/simple",
                "SHELL": "/bin/bash",
                "MODELSHIP_LEGACY_CLI": "1",
            }
        )

        prepared_runtime = root / "prepared-runtime"
        prepare_runtime_template(bundle, prepared_runtime, environment, root)
        environment["MODELSHIP_INSTALL_RUNTIME_TEMPLATE"] = str(prepared_runtime)

        run(
            [str(bundle / "install.sh"), "--prefix", str(prefix)],
            environment=environment,
            cwd=bundle,
            timeout=300,
        )
        modelship = prefix / "bin/modelship"
        modelshipd = prefix / "bin/modelshipd"
        worker_python = prefix / "lib/modelship/venv/bin/python3"
        for executable in (modelship, modelshipd, worker_python):
            if not executable.is_file() or not os.access(executable, os.X_OK):
                raise InstallError(f"installed executable is missing: {executable}")
        if stat.S_IMODE(modelship.stat().st_mode) != 0o755:
            raise InstallError("installed modelship mode is not 0755")
        shell_profile = shell_home / ".bashrc"
        expected_path_line = (
            f'export PATH="{prefix}/bin:$PATH" # Added by ModelShip installer'
        )
        if expected_path_line not in shell_profile.read_text().splitlines():
            raise InstallError("installer did not configure the detected shell PATH")
        runtime_version = run(
            [
                str(worker_python),
                "-I",
                "-c",
                "import platform; print(platform.python_version())",
            ],
            environment=environment,
            cwd=root,
        ).stdout.strip()
        if runtime_version != "3.10.20":
            raise InstallError(f"unexpected bundled Python version: {runtime_version}")

        version = cli(modelship, ["--version"], environment, root).stdout.strip()
        expected_version = f"modelship {workspace_version()}"
        if version != expected_version:
            raise InstallError(f"unexpected installed version: {version}")

        v1_home = root / "v1-home"
        v1_storage = root / "v1-storage"
        v1_home.mkdir()
        current_config = f"storage: {v1_storage}\nsources:\n  - huggingface\n"
        (v1_home / "config.yaml").write_text(current_config)
        v1_environment = environment.copy()
        v1_environment.pop("MODELSHIP_LEGACY_CLI", None)
        v1_environment.pop("MODELSHIP_WORKER_PYTHON", None)
        v1_environment["MODELSHIP_HOME"] = str(v1_home)
        try:
            v1_config = json.loads(
                cli(modelship, ["config", "--json"], v1_environment, root).stdout
            )
            if (
                v1_config.get("schema_version") != "3"
                or v1_config.get("type") != "config"
                or v1_config.get("data")
                != {
                    "storage": str(v1_storage),
                    "sources": ["huggingface"],
                    "pull_concurrency": 5,
                }
            ):
                raise InstallError(
                    f"installed v1 did not load current flat config: {v1_config}"
                )
            if (v1_home / "config.yaml").read_text() != current_config:
                raise InstallError(
                    "installed v1 rewrote config during a read-only command"
                )
            pulled = cli(
                modelship,
                [
                    "pull",
                    "huggingface:owner/repo",
                    "--json",
                ],
                v1_environment,
                root,
            )
            documents = [
                json.loads(line) for line in pulled.stdout.splitlines() if line.strip()
            ]
            if not documents or documents[0].get("type") != "task_submitted":
                raise InstallError(
                    f"installed v1 pull did not submit a task: {documents}"
                )
            if documents[-1].get("type") != "task_completed":
                raise InstallError(
                    f"installed v1 pull did not complete its task: {documents}"
                )
            task = documents[-1]["data"]["task"]
            v1_target = Path(task["target_path"])
            if not v1_target.is_relative_to(v1_storage):
                raise InstallError(
                    f"installed v1 pull ignored current flat configured storage: {v1_target}"
                )
            v1_payload = v1_target / "weights/model.bin"
            if v1_payload.read_text() != "installed":
                raise InstallError(
                    f"installed v1 pull produced invalid payload: {v1_payload}"
                )
            first_v1_daemon_pid = int(v1_daemon_health(v1_home)["daemon_pid"])
            upgraded_v1 = run(
                [str(bundle / "install.sh"), "--prefix", str(prefix)],
                environment=v1_environment,
                cwd=bundle,
                timeout=300,
            )
            if "Stopped running ModelShip daemon." not in upgraded_v1.stdout:
                raise InstallError("v1 upgrade did not report stopping the old daemon")
            wait_for_process_exit(first_v1_daemon_pid)
            if (v1_home / "daemon-v1.sock").exists():
                raise InstallError("v1 upgrade left the old daemon socket behind")

            cli(modelship, ["list", "--json"], v1_environment, root)
            second_v1_daemon_pid = int(v1_daemon_health(v1_home)["daemon_pid"])
            if second_v1_daemon_pid == first_v1_daemon_pid:
                raise InstallError("v1 upgrade reused the old daemon process")
        finally:
            stop_v1_daemon(v1_home)

        cli(
            modelship,
            ["config", "set", "storage.path", str(storage)],
            environment,
            root,
        )
        submitted = cli(
            modelship,
            ["pull", "owner/repo", "--source", "huggingface", "--detach", "--json"],
            environment,
            root,
        )
        response = json.loads(submitted.stdout)
        task_id = str(response["task_id"])
        model_id = str(response["model_id"])
        wait_for_completion(modelship, task_id, environment, root)
        model = json.loads(
            cli(modelship, ["info", model_id, "--json"], environment, root).stdout
        )["model"]
        payload = Path(model["final_path"]) / "weights/model.bin"
        if payload.read_text() != "installed":
            raise InstallError(
                f"installed command loop produced invalid payload: {payload}"
            )
        listed = json.loads(
            cli(
                modelship,
                ["list", "--status", "completed", "--json"],
                environment,
                root,
            ).stdout
        )
        if [item["model_id"] for item in listed["models"]] != [model_id]:
            raise InstallError(f"installed list output did not contain {model_id}")

        idle_daemon_pid = int(daemon_health(home)["daemon_pid"])
        run(
            [
                str(bundle / "bin/modelshipd"),
                "--home",
                str(home),
                "__shutdown-existing",
            ],
            environment=environment,
            cwd=root,
        )
        wait_for_process_exit(idle_daemon_pid)

        legacy_home = root / "legacy-home"
        legacy_environment = environment.copy()
        legacy_environment["MODELSHIP_HOME"] = str(legacy_home)
        legacy = LegacyDaemon(legacy_home)
        legacy.start()
        upgraded_legacy = run(
            [str(bundle / "install.sh"), "--prefix", str(prefix)],
            environment=legacy_environment,
            cwd=bundle,
            timeout=300,
        )
        legacy.wait()
        if "Stopped running ModelShip daemon." not in upgraded_legacy.stdout:
            raise InstallError("legacy upgrade did not report stopping the old daemon")
        if legacy.requests != [
            (IPC_PROTOCOL_VERSION, "models.list"),
            (1, "models.list"),
            (1, "daemon.shutdown"),
        ]:
            raise InstallError(
                f"legacy upgrade used an unexpected IPC sequence: {legacy.requests}"
            )

        active_environment = environment.copy()
        active_environment.update(
            {
                "MODELSHIP_FAKE_INTERVAL_MS": "100",
                "MODELSHIP_FAKE_STEP_BYTES": str(64 * 1024),
                "MODELSHIP_FAKE_TOTAL_BYTES": str(64 * 1024 * 1024),
                "MODELSHIP_USE_FAKE_WORKER": "1",
            }
        )
        active_submission = cli(
            modelship,
            ["pull", "active/repo", "--detach", "--json"],
            active_environment,
            root,
        )
        active_task_id = str(json.loads(active_submission.stdout)["task_id"])
        wait_for_status(
            modelship,
            active_task_id,
            {"downloading"},
            active_environment,
            root,
        )
        first_daemon_pid = int(daemon_health(home)["daemon_pid"])
        refused_upgrade = run(
            [str(bundle / "install.sh"), "--prefix", str(prefix)],
            environment=environment,
            cwd=bundle,
            expected=3,
            timeout=300,
        )
        if "active tasks are still running" not in refused_upgrade.stderr:
            raise InstallError("upgrade did not explain its active-task refusal")
        if not Path(f"/proc/{first_daemon_pid}").exists():
            raise InstallError("refused upgrade stopped the active daemon")
        if int(daemon_health(home)["daemon_pid"]) != first_daemon_pid:
            raise InstallError("refused upgrade replaced the active daemon")
        cli(
            modelship,
            ["task", "cancel", active_task_id, "--json"],
            active_environment,
            root,
        )
        wait_for_status(
            modelship,
            active_task_id,
            {"canceled"},
            active_environment,
            root,
        )

        reinstalled = run(
            [str(bundle / "install.sh"), "--prefix", str(prefix)],
            environment=environment,
            cwd=bundle,
            timeout=300,
        )
        if "Stopped running ModelShip daemon." not in reinstalled.stdout:
            raise InstallError("upgrade did not report stopping the old daemon")
        wait_for_process_exit(first_daemon_pid)
        if (home / "daemon.sock").exists():
            raise InstallError("upgrade left the old daemon socket behind")

        cli(modelship, ["list", "--json"], environment, root)
        second_daemon_pid = int(daemon_health(home)["daemon_pid"])
        if second_daemon_pid == first_daemon_pid:
            raise InstallError("upgrade reused the old daemon process")
        uninstall_environment = environment.copy()
        uninstall_environment.pop("MODELSHIP_HOME")
        uninstalled = run(
            [str(bundle / "uninstall.sh"), "--prefix", str(prefix)],
            environment=uninstall_environment,
            cwd=bundle,
        )
        if "Stopped running ModelShip daemon." not in uninstalled.stdout:
            raise InstallError("uninstall did not report stopping the daemon")
        wait_for_process_exit(second_daemon_pid)
        if (home / "daemon.sock").exists():
            raise InstallError("uninstall left the daemon socket behind")
        if (
            modelship.exists()
            or modelshipd.exists()
            or (prefix / "lib/modelship").exists()
        ):
            raise InstallError("uninstall left executable or runtime files behind")
        if not home.exists() or not payload.exists():
            raise InstallError("uninstall removed ModelShip home or model data")
        if expected_path_line in shell_profile.read_text().splitlines():
            raise InstallError("uninstall left the managed shell PATH entry behind")

        run(
            [str(bundle / "install.sh"), "--prefix", str(prefix)],
            environment=environment,
            cwd=bundle,
            timeout=300,
        )
        cli(modelship, ["list", "--json"], environment, root)
        final_daemon_pid = int(daemon_health(home)["daemon_pid"])
        run(
            [str(bundle / "uninstall.sh"), "--prefix", str(prefix)],
            environment=uninstall_environment,
            cwd=bundle,
        )
        wait_for_process_exit(final_daemon_pid)
        if (
            modelship.exists()
            or modelshipd.exists()
            or (prefix / "lib/modelship").exists()
            or (home / "daemon.sock").exists()
        ):
            raise InstallError(
                "final uninstall left daemon or installation files behind"
            )
        if expected_path_line in shell_profile.read_text().splitlines():
            raise InstallError(
                "final uninstall left the managed shell PATH entry behind"
            )

    print(
        "PASS  clean-prefix install, current flat config, v1 bundled-worker pull, "
        "protocol v1 and current v1 upgrade restart, legacy upgrade and worker discovery, "
        "uninstall shutdown, reinstall, and command loop"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

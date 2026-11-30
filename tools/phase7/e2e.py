#!/usr/bin/env python3
"""Exercise CLI v1 help examples and installed-user workflows offline."""

from __future__ import annotations

import argparse
import errno
import fcntl
import json
import os
import pty
import re
import select
import shlex
import shutil
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import termios
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from jsonschema import Draft202012Validator
from referencing import Registry as SchemaRegistry
from referencing import Resource

MODEL = "Qwen/Qwen3.6-27B"
RESOLVED_REVISION = "a17c9d1e"
REQUEST_ID = "req_01ARZ3NDEKTSV4RRFFQ69G5FAV"
IPC_PROTOCOL_VERSION = 8
MODEL_COLLISION_IDS = (
    "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
    "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW",
)
TASK_COLLISION_IDS = (
    "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
    "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW",
)
HELP_EXAMPLES = (
    f"modelship pull {MODEL}",
    f"modelship pull {MODEL} --background",
    "modelship list",
    f"modelship task {MODEL} --watch",
    "modelship import ./Qwen3.6-27B",
    "modelship show qwen3.6-27b",
    "modelship import ./Qwen3.6-27B --copy",
    "modelship task",
    f"modelship show {MODEL}",
    f"modelship task {MODEL} --retry",
    f"modelship task {MODEL} --retry --fresh",
    "modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV --delete --yes",
    f"modelship remove modelscope:{MODEL}@{RESOLVED_REVISION}",
)
MATRIX_COMMANDS = {"pull", "import", "list", "show", "remove", "task", "config"}
MATRIX_MODES = {"tty", "plain", "json"}
CONTRACT_ROOT = Path(__file__).resolve().parents[2] / "docs/contracts"
OUTPUT_V2_SCHEMA = json.loads((CONTRACT_ROOT / "cli-output-v2.schema.json").read_text())
REMOTE_CONFIG_V1_SCHEMA = json.loads(
    (CONTRACT_ROOT / "cli-remote-config-v1.schema.json").read_text()
)
SCHEMA_REGISTRY = SchemaRegistry().with_resources(
    (schema["$id"], Resource.from_contents(schema))
    for schema in (REMOTE_CONFIG_V1_SCHEMA,)
)
SCHEMAS = {
    "output": Draft202012Validator(
        OUTPUT_V2_SCHEMA,
        registry=SCHEMA_REGISTRY,
    ),
    "model_list": Draft202012Validator(
        json.loads((CONTRACT_ROOT / "cli-model-list-v3.schema.json").read_text())
    ),
    "config": Draft202012Validator(
        json.loads((CONTRACT_ROOT / "cli-config-v3.schema.json").read_text())
    ),
}
ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")


class AcceptanceError(RuntimeError):
    """Raised when a P7 user workflow violates its documented contract."""


class Result:
    def __init__(self, returncode: int, stdout: str, stderr: str = "") -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class Scenario:
    def __init__(
        self, root: Path, modelship: Path, modelshipd: Path, worker: Path
    ) -> None:
        self.root = root
        self.home = root / "home"
        self.cwd = root / "work"
        self.fixture = root / "fixture.json"
        self.call_log = root / "fixture-calls.jsonl"
        self.modelship = modelship
        self.modelshipd = modelshipd
        self.worker = worker
        self.timezone: str | None = None
        self.cwd.mkdir(parents=True)
        self.write_fixture()

    def environment(self) -> dict[str, str]:
        environment = os.environ.copy()
        for key in (
            "MODELSHIP_LEGACY_CLI",
            "MODELSHIP_USE_FAKE_WORKER",
            "NO_COLOR",
            "CI",
            "HF_TOKEN",
            "HUGGING_FACE_HUB_TOKEN",
            "MODELSCOPE_API_TOKEN",
        ):
            environment.pop(key, None)
        environment.update(
            {
                "HOME": str(self.root / "user-home"),
                "MODELSHIP_HOME": str(self.home),
                "MODELSHIP_DAEMON_PATH": str(self.modelshipd),
                "MODELSHIP_WORKER_PYTHON": str(self.worker),
                "MODELSHIP_ADAPTER_FIXTURE": str(self.fixture),
                "MODELSHIP_ADAPTER_FIXTURE_LOG": str(self.call_log),
                "MODELSHIP_RETRY_DELAYS_MS": "1,1,1",
                "RUST_BACKTRACE": "1",
                "TERM": "xterm-256color",
            }
        )
        if self.timezone is not None:
            environment["TZ"] = self.timezone
        return environment

    def write_fixture(
        self,
        *,
        download_error: dict[str, object] | None = None,
        delay: float | None = None,
        finalize_delay: float | None = None,
    ) -> None:
        source: dict[str, object] = {
            "revision": RESOLVED_REVISION,
            "files": [
                {"relative_path": "config.json", "content": "{}"},
                {"relative_path": "weights/model.bin", "content": "fixture-weights"},
            ],
        }
        if download_error is not None:
            source["download_error"] = download_error
        if delay is not None:
            source["download_delay_seconds"] = delay
        if finalize_delay is not None:
            source["download_file_delay_seconds"] = finalize_delay
        self.fixture.write_text(
            json.dumps({"modelscope": source, "huggingface": source})
        )

    def create_local_model(self) -> Path:
        model = self.cwd / "Qwen3.6-27B"
        model.mkdir(exist_ok=True)
        (model / "config.json").write_text("{}")
        (model / "model.safetensors").write_bytes(b"local-fixture-weights")
        return model

    def run(
        self,
        command: str,
        *,
        expected: int = 0,
        timeout: float = 30,
    ) -> Result:
        arguments = help_command_arguments(command)
        completed = subprocess.run(
            [str(self.modelship), *arguments],
            cwd=self.cwd,
            env=self.environment(),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        result = Result(completed.returncode, completed.stdout, completed.stderr)
        self.assert_code(command, result, expected)
        return result

    def run_tty(
        self,
        command: str,
        *,
        input_text: str = "",
        expected: int = 0,
        timeout: float = 30,
        no_color: bool = False,
        ci: bool = False,
    ) -> Result:
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 120, 0, 0))
        environment = self.environment()
        if no_color:
            environment["NO_COLOR"] = "1"
        if ci:
            environment["CI"] = "1"
        process = subprocess.Popen(
            [str(self.modelship), *help_command_arguments(command)],
            cwd=self.cwd,
            env=environment,
            stdin=slave,
            stdout=subprocess.PIPE,
            stderr=slave,
            start_new_session=True,
        )
        os.close(slave)
        if input_text:
            os.write(master, input_text.encode())
        stdout = bytearray()
        stderr = bytearray()
        assert process.stdout is not None
        streams = {master: stderr, process.stdout.fileno(): stdout}
        deadline = time.monotonic() + timeout
        try:
            while streams:
                if time.monotonic() >= deadline:
                    process.kill()
                    raise AcceptanceError(f"TTY command timed out: {command}")
                readable, _, _ = select.select(list(streams), [], [], 0.05)
                if not readable:
                    if process.poll() is not None and process.stdout.closed:
                        break
                    continue
                for descriptor in readable:
                    try:
                        chunk = os.read(descriptor, 65536)
                    except OSError as error:
                        if descriptor == master and error.errno == errno.EIO:
                            streams.pop(descriptor, None)
                            continue
                        raise
                    if chunk:
                        streams[descriptor].extend(chunk)
                    else:
                        streams.pop(descriptor, None)
            returncode = process.wait(timeout=1)
        finally:
            os.close(master)
            process.stdout.close()
        result = Result(
            returncode,
            stdout.decode(errors="replace"),
            stderr.decode(errors="replace"),
        )
        self.assert_code(command, result, expected)
        return result

    def run_stdout_tty(
        self,
        command: str,
        *,
        expected: int = 0,
        timeout: float = 30,
        no_color: bool = False,
    ) -> Result:
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 120, 0, 0))
        environment = self.environment()
        if no_color:
            environment["NO_COLOR"] = "1"
        process = subprocess.Popen(
            [str(self.modelship), *help_command_arguments(command)],
            cwd=self.cwd,
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=slave,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        os.close(slave)
        stdout = bytearray()
        stderr = bytearray()
        assert process.stderr is not None
        streams = {master: stdout, process.stderr.fileno(): stderr}
        deadline = time.monotonic() + timeout
        try:
            while streams:
                if time.monotonic() >= deadline:
                    process.kill()
                    raise AcceptanceError(f"stdout-TTY command timed out: {command}")
                readable, _, _ = select.select(list(streams), [], [], 0.05)
                if not readable:
                    continue
                for descriptor in readable:
                    try:
                        chunk = os.read(descriptor, 65536)
                    except OSError as error:
                        if descriptor == master and error.errno == errno.EIO:
                            streams.pop(descriptor, None)
                            continue
                        raise
                    if chunk:
                        streams[descriptor].extend(chunk)
                    else:
                        streams.pop(descriptor, None)
            returncode = process.wait(timeout=1)
        finally:
            os.close(master)
            process.stderr.close()
        result = Result(
            returncode,
            stdout.decode(errors="replace"),
            stderr.decode(errors="replace"),
        )
        self.assert_code(command, result, expected)
        return result

    def interrupt_tty(
        self,
        command: str,
        *,
        wait_for: bytes,
        timeout: float = 10,
    ) -> Result:
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 120, 0, 0))
        process = subprocess.Popen(
            [str(self.modelship), *help_command_arguments(command)],
            cwd=self.cwd,
            env=self.environment(),
            stdin=slave,
            stdout=subprocess.PIPE,
            stderr=slave,
            start_new_session=True,
        )
        os.close(slave)
        stderr = bytearray()
        assert process.stdout is not None
        deadline = time.monotonic() + timeout
        try:
            while wait_for not in stderr and time.monotonic() < deadline:
                readable, _, _ = select.select([master], [], [], 0.05)
                if not readable:
                    continue
                stderr.extend(os.read(master, 65536))
            if wait_for not in stderr:
                raise AcceptanceError(
                    f"TTY command did not reach {wait_for!r}: {command}"
                )

            process.send_signal(signal.SIGINT)
            exit_deadline = time.monotonic() + 3
            while time.monotonic() < exit_deadline:
                readable, _, _ = select.select([master], [], [], 0.05)
                if readable:
                    try:
                        chunk = os.read(master, 65536)
                    except OSError as error:
                        if error.errno == errno.EIO:
                            break
                        raise
                    if chunk:
                        stderr.extend(chunk)
                if process.poll() is not None and not readable:
                    break
            returncode = process.wait(
                timeout=max(0.1, exit_deadline - time.monotonic())
            )
            stdout = process.stdout.read()
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=1)
            os.close(master)
            process.stdout.close()

        result = Result(
            returncode,
            stdout.decode(errors="replace"),
            stderr.decode(errors="replace"),
        )
        self.assert_code(command, result, 130)
        return result

    def assert_code(self, command: str, result: Result, expected: int) -> None:
        if result.returncode != expected:
            daemon_log = self.home / "logs" / "modelshipd-v1.log"
            log = daemon_log.read_text() if daemon_log.exists() else "<missing>"
            raise AcceptanceError(
                f"command returned {result.returncode}, expected {expected}: {command}\n"
                f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}\n"
                f"daemon log:\n{log[-4000:]}"
            )

    def stop_daemon(self) -> None:
        daemon_pid = self.daemon_pid()
        if daemon_pid is None:
            return
        try:
            os.kill(daemon_pid, signal.SIGINT)
        except ProcessLookupError:
            return
        deadline = time.monotonic() + 5
        while process_exists(daemon_pid) and time.monotonic() < deadline:
            time.sleep(0.02)
        if process_exists(daemon_pid):
            os.kill(daemon_pid, signal.SIGKILL)

    def daemon_pid(self) -> int | None:
        path = self.home / "daemon-v1.sock"
        if not path.exists():
            return None
        request = {
            "protocol_version": IPC_PROTOCOL_VERSION,
            "request_id": REQUEST_ID,
            "method": "daemon.health",
            "params": {},
        }
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
                stream.settimeout(1)
                stream.connect(str(path))
                stream.sendall(
                    json.dumps(request, separators=(",", ":")).encode() + b"\n"
                )
                response = json.loads(receive_line(stream))
            return int(response["result"]["data"]["daemon_pid"])
        except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError):
            return None


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    parser.add_argument(
        "--worker-python",
        type=Path,
        default=Path(os.environ.get("MODELSHIP_WORKER_PYTHON", sys.executable)),
    )
    return parser.parse_args()


@contextmanager
def scenario(harness: tuple[Path, Path, Path]) -> Iterator[Scenario]:
    with tempfile.TemporaryDirectory(prefix="modelship-p7-") as directory:
        current = Scenario(Path(directory), *harness)
        try:
            yield current
        finally:
            current.stop_daemon()


def help_command_arguments(command: str) -> list[str]:
    arguments = shlex.split(command)
    if not arguments or arguments[0] != "modelship":
        raise AcceptanceError(f"not a modelship help example: {command}")
    return arguments[1:]


def receive_line(stream: socket.socket) -> str:
    content = bytearray()
    while not content.endswith(b"\n"):
        chunk = stream.recv(4096)
        if not chunk:
            break
        content.extend(chunk)
    return content.decode()


def process_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def json_documents(result: Result) -> list[dict[str, object]]:
    if result.stderr:
        raise AcceptanceError(f"JSON success wrote stderr: {result.stderr}")
    documents = [json.loads(line) for line in result.stdout.splitlines() if line]
    if not documents:
        raise AcceptanceError("JSON command returned no documents")
    for document in documents:
        version = document.get("schema_version")
        output_type = document.get("type")
        if output_type is None:
            raise AcceptanceError(f"invalid versioned document: {document}")
        expected_version = {
            "model_list": "3",
            "config": "3",
        }.get(output_type, "2")
        if version != expected_version:
            raise AcceptanceError(
                f"{output_type} used schema_version={version}, expected {expected_version}"
            )
        schema_key = (
            output_type if output_type in {"model_list", "config"} else "output"
        )
        errors = sorted(
            SCHEMAS[schema_key].iter_errors(document),
            key=lambda error: list(error.path),
        )
        if errors:
            raise AcceptanceError(f"document failed CLI schema: {errors[0].message}")
    return documents


def json_error(result: Result, code: str) -> dict[str, object]:
    if result.stdout:
        raise AcceptanceError(f"JSON error wrote stdout: {result.stdout}")
    lines = [line for line in result.stderr.splitlines() if line]
    if len(lines) != 1:
        raise AcceptanceError(
            f"JSON error was not one stderr document: {result.stderr}"
        )
    document = json.loads(lines[0])
    errors = sorted(
        SCHEMAS["output"].iter_errors(document), key=lambda error: list(error.path)
    )
    if errors:
        raise AcceptanceError(f"error failed CLI schema: {errors[0].message}")
    if document.get("type") != "error" or document.get("error", {}).get("code") != code:
        raise AcceptanceError(f"unexpected JSON error: {document}")
    return document


def assert_plain(result: Result) -> None:
    if not (result.stdout.strip() or result.stderr.strip()):
        raise AcceptanceError("text command returned no output")
    if any(control in result.stdout + result.stderr for control in ("\x1b", "\r")):
        raise AcceptanceError("non-TTY text contains terminal control characters")


def strip_ansi(text: str) -> str:
    return ANSI_ESCAPE.sub("", text)


def assert_progress_identity(result: Result, operation: str, model: str) -> str:
    stderr = result.stderr.replace("\r\n", "\n")
    expected = (
        "Task:",
        f"Operation:   {operation}",
        f"Model:       {model}",
    )
    for marker in expected:
        if stderr.count(marker) != 1:
            raise AcceptanceError(
                f"progress identity did not contain exactly one {marker!r}:\n{stderr}"
            )
    task_ids = re.findall(r"^Task:\s+(tsk_[0-9A-Z]+)$", stderr, re.MULTILINE)
    if len(task_ids) != 1 or stderr.count(task_ids[0]) != 1:
        raise AcceptanceError(
            f"standalone watch did not emit its task ID exactly once:\n{stderr}"
        )
    return task_ids[0]


def assert_attached_progress(result: Result) -> str:
    task_ids = re.findall(
        r"^✓ Success: Task (tsk_[0-9A-Z]+) created(?:; retry of tsk_[0-9A-Z]+)?$",
        result.stdout,
        re.MULTILINE,
    )
    if len(task_ids) != 1:
        raise AcceptanceError(
            f"foreground submission did not emit one task receipt:\n{result.stdout}"
        )
    task_id = task_ids[0]
    if result.stdout.count(task_id) != 1:
        raise AcceptanceError(
            f"foreground submission repeated its task ID:\n{result.stdout}"
        )
    for marker in ("Watch:", "Cancel:"):
        if marker in result.stdout:
            raise AcceptanceError(
                f"foreground submission emitted background handoff {marker!r}:\n"
                f"{result.stdout}"
            )
    for marker in ("Task:", "Operation:", "Model:"):
        if marker in result.stderr:
            raise AcceptanceError(
                f"attached progress replayed identity {marker!r}:\n{result.stderr}"
            )
    if task_id in result.stderr:
        raise AcceptanceError(
            f"attached progress repeated task ID {task_id}:\n{result.stderr}"
        )
    return task_id


def assert_background_handoff(result: Result) -> str:
    task_ids = re.findall(
        r"^✓ Success: Task (tsk_[0-9A-Z]+) created(?:; retry of tsk_[0-9A-Z]+)?$",
        result.stdout,
        re.MULTILINE,
    )
    if len(task_ids) != 1:
        raise AcceptanceError(
            f"background submission did not emit one task receipt:\n{result.stdout}"
        )
    display_task_id = task_ids[0]
    watch_ids = re.findall(
        r"^Watch:  modelship task --task-id (tsk_[0-9A-Z]{26}) --watch$",
        result.stdout,
        re.MULTILINE,
    )
    cancel_ids = re.findall(
        r"^Cancel: modelship task --task-id (tsk_[0-9A-Z]{26}) --cancel$",
        result.stdout,
        re.MULTILINE,
    )
    if len(watch_ids) != 1 or watch_ids != cancel_ids:
        raise AcceptanceError(
            f"background submission did not emit full-ID handoff commands:\n{result.stdout}"
        )
    task_id = watch_ids[0]
    if not task_id.startswith(display_task_id):
        raise AcceptanceError(
            f"background receipt and handoff IDs disagree:\n{result.stdout}"
        )
    for command in (
        f"Watch:  modelship task --task-id {task_id} --watch",
        f"Cancel: modelship task --task-id {task_id} --cancel",
    ):
        if result.stdout.count(command) != 1:
            raise AcceptanceError(
                f"background submission omitted handoff {command!r}:\n{result.stdout}"
            )
    return task_id


def extract_help_examples(modelship: Path, cwd: Path) -> tuple[str, ...]:
    result = subprocess.run(
        [str(modelship), "--help"],
        cwd=cwd,
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    if result.returncode != 0 or result.stderr:
        raise AcceptanceError(f"root help failed: {result.stderr}")
    examples = tuple(
        line.strip()
        for line in result.stdout.splitlines()
        if line.strip() == "modelship" or line.strip().startswith("modelship ")
    )
    if examples != HELP_EXAMPLES:
        raise AcceptanceError(
            f"help examples differ from P7 flows:\nexpected={HELP_EXAMPLES!r}\nactual={examples!r}"
        )
    return examples


def run_from_deleted_cwd(
    modelship: Path, directory: Path, arguments: list[str]
) -> subprocess.CompletedProcess[str]:
    directory.mkdir()
    script = (
        'deleted_cwd="$1"; shift; binary="$1"; shift; '
        'cd "$deleted_cwd" && rmdir "$deleted_cwd" && exec "$binary" "$@"'
    )
    return subprocess.run(
        [
            "/bin/sh",
            "-c",
            script,
            "modelship-deleted-cwd",
            str(directory),
            str(modelship),
            *arguments,
        ],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )


def run_with_closed_pipe(
    current: Scenario, arguments: list[str], *, close_stdout: bool
) -> tuple[int, str]:
    read_fd, write_fd = os.pipe()
    os.close(read_fd)
    try:
        process = subprocess.Popen(
            [str(current.modelship), *arguments],
            cwd=current.cwd,
            env=current.environment(),
            stdout=write_fd if close_stdout else subprocess.PIPE,
            stderr=subprocess.PIPE if close_stdout else write_fd,
            text=True,
        )
    finally:
        os.close(write_fd)
    stdout, stderr = process.communicate(timeout=10)
    visible = stderr if close_stdout else stdout
    return process.returncode, visible or ""


def test_cwd_and_broken_pipe_contracts(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        help_result = run_from_deleted_cwd(
            current.modelship, current.root / "deleted-help", ["--help"]
        )
        if help_result.returncode != 0 or "Usage: modelship" not in help_result.stdout:
            raise AcceptanceError(
                f"help required a valid cwd: {help_result.returncode} {help_result.stderr}"
            )

        version_result = run_from_deleted_cwd(
            current.modelship, current.root / "deleted-version", ["--version"]
        )
        if version_result.returncode != 0 or not version_result.stdout.startswith(
            "modelship "
        ):
            raise AcceptanceError(
                f"version required a valid cwd: {version_result.returncode} {version_result.stderr}"
            )

        json_result = run_from_deleted_cwd(
            current.modelship, current.root / "deleted-json", ["list", "--json"]
        )
        json_error(
            Result(json_result.returncode, json_result.stdout, json_result.stderr),
            "INVALID_ARGUMENT",
        )

        for arguments in (["--help"], ["list"], ["list", "--json"]):
            returncode, stderr = run_with_closed_pipe(
                current, list(arguments), close_stdout=True
            )
            if returncode != 0 or "panicked" in stderr:
                raise AcceptanceError(
                    f"closed stdout was not clean for {arguments}: {returncode} {stderr}"
                )

        returncode, stdout = run_with_closed_pipe(
            current, ["list", "--limit", "0"], close_stdout=False
        )
        if returncode != 2 or "panicked" in stdout:
            raise AcceptanceError(
                f"closed stderr changed stable failure: {returncode} {stdout}"
            )
    print("PASS  P7 deleted cwd and closed-pipe contracts")


def prepare_failed_pull(current: Scenario) -> None:
    current.write_fixture(
        download_error={
            "code": "NETWORK_ERROR",
            "message": "offline fixture failure",
            "retryable": True,
            "action": f"modelship task {MODEL} --retry",
        }
    )
    json_documents(current.run(f"modelship pull {MODEL} --background --json"))
    failed = current.run(f"modelship task {MODEL} --watch --json", expected=1)
    documents = json_documents(failed)
    if documents[-1].get("type") != "task_failed":
        raise AcceptanceError("failure setup did not produce task_failed")
    current.write_fixture()


def failed_task_id(current: Scenario) -> str:
    items = json_documents(current.run("modelship task --state failed --json"))[0][
        "data"
    ]["items"]
    if len(items) != 1:
        raise AcceptanceError(f"expected one failed task, found: {items}")
    return str(items[0]["task_id"])


def test_task_delete_workflows(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        prepare_failed_pull(current)
        task_id = failed_task_id(current)
        preview = json_documents(
            current.run(
                f"modelship task --task-id {task_id} --delete --dry-run --yes --json"
            )
        )[0]
        plan = preview["data"]
        if (
            preview["type"] != "task_delete_plan"
            or plan["task_id"] != task_id
            or plan["current_state"] != "failed"
            or plan["blocking_reasons"]
            or plan["changed"] is not False
            or plan["model_registration"] != "removed"
        ):
            raise AcceptanceError(f"failed task deletion preview is invalid: {preview}")
        staging_path = Path(str(plan["staging_path"]))
        if plan["staging_existed"] != staging_path.exists():
            raise AcceptanceError(
                f"deletion preview staging existence is stale: {preview}"
            )

        deleted = json_documents(
            current.run(f"modelship task --task-id {task_id} --delete --yes --json")
        )[0]
        result = deleted["data"]
        if (
            deleted["type"] != "task_deleted"
            or result["task_id"] != task_id
            or result["previous_state"] != "failed"
            or result["changed"] is not True
            or result["staging_path"] != plan["staging_path"]
            or result["model_registration"] != "removed"
            or staging_path.exists()
        ):
            raise AcceptanceError(f"failed task deletion result is invalid: {deleted}")

        replay = json_documents(
            current.run(f"modelship task --task-id {task_id} --delete --yes --json")
        )[0]
        if replay["type"] != "task_deleted" or replay["data"] != {
            **result,
            "changed": False,
        }:
            raise AcceptanceError(f"task deletion replay is not idempotent: {replay}")
        positional_replay = json_documents(
            current.run(f"modelship task {task_id} --delete --yes --json")
        )[0]
        if positional_replay["type"] != "task_deleted" or positional_replay["data"] != {
            **result,
            "changed": False,
        }:
            raise AcceptanceError(
                "positional task deletion replay is not idempotent: "
                f"{positional_replay}"
            )
        remaining = json_documents(current.run("modelship task --state all --json"))[0][
            "data"
        ]["items"]
        if remaining:
            raise AcceptanceError(f"deleted task remains queryable: {remaining}")

    with scenario(harness) as current:
        completed = json_documents(current.run(f"modelship pull {MODEL} --json"))[-1]
        if completed["type"] != "task_completed":
            raise AcceptanceError(f"completed fixture did not finish: {completed}")
        task_id = str(completed["data"]["task"]["task_id"])
        target_path = Path(str(completed["data"]["task"]["target_path"]))
        preview = json_documents(
            current.run(
                f"modelship task --task-id {task_id} --delete --dry-run --yes --json"
            )
        )[0]
        if (
            preview["type"] != "task_delete_plan"
            or preview["data"]["current_state"] != "completed"
            or preview["data"]["blocking_reasons"] != ["state_not_terminal"]
        ):
            raise AcceptanceError(
                f"completed task deletion preview is invalid: {preview}"
            )
        json_error(
            current.run(
                f"modelship task --task-id {task_id} --delete --yes --json",
                expected=1,
            ),
            "TASK_NOT_DELETABLE",
        )
        expected_failure = (
            f"✗ Failed: Task {task_id} could not be deleted: "
            "task state is not failed or canceled"
        )
        blocked = current.run(
            f"modelship task --task-id {task_id} --delete --yes",
            expected=1,
        )
        if expected_failure not in blocked.stderr or "ERROR [" in blocked.stderr:
            raise AcceptanceError(
                f"plain task deletion blocker is not actionable: {blocked.stderr!r}"
            )
        colored = current.run_tty(
            f"modelship task --task-id {task_id} --delete --yes",
            expected=1,
        )
        if (
            f"\x1b[31m✗ Failed:\x1b[0m Task {task_id} could not be deleted: "
            "task state is not failed or canceled" not in colored.stderr
        ):
            raise AcceptanceError(
                f"TTY task deletion blocker is not red or actionable: {colored.stderr!r}"
            )
        if not target_path.exists():
            raise AcceptanceError("blocked task deletion changed completed model files")

    with scenario(harness) as current:
        prepare_failed_pull(current)
        task_id = failed_task_id(current)
        short_task_id = task_id[:16]
        deleted = current.run_tty(
            f"modelship task --task-id {short_task_id} --delete",
            input_text="yes\n",
        )
        if (
            deleted.stdout != f"✓ Success: Task {task_id} deleted\n"
            or field_value(deleted.stderr, "Task ID") != task_id
            or 'Type "yes" to delete this task, or anything else to cancel:'
            not in deleted.stderr
        ):
            raise AcceptanceError(
                "TTY short-ID deletion omitted its full-ID plan, confirmation, or result:\n"
                f"stdout:\n{deleted.stdout}\nstderr:\n{deleted.stderr}"
            )
        replay = json_documents(
            current.run(f"modelship task --task-id {task_id} --delete --yes --json")
        )[0]
        if replay["type"] != "task_deleted" or replay["data"]["changed"] is not False:
            raise AcceptanceError(f"TTY task deletion did not commit: {replay}")

        human_replay = current.run(f"modelship task --task-id {task_id} --delete --yes")
        if human_replay.stdout != f"✓ Success: Task {task_id} already deleted\n":
            raise AcceptanceError(
                f"task deletion replay text is not compact: {human_replay.stdout!r}"
            )

    print("PASS  P18 task delete preview, commit, replay, blocking, and TTY short ID")


def test_help_examples(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        examples = extract_help_examples(current.modelship, current.cwd)
    executed: set[str] = set()

    with scenario(harness) as current:
        result = current.run(examples[0])
        assert_plain(result)
        assert_attached_progress(result)
        executed.add(examples[0])

    with scenario(harness) as current:
        current.write_fixture(delay=0.2)
        for command in examples[1:4]:
            result = current.run(command)
            assert_plain(result)
            if command == examples[1]:
                assert_background_handoff(result)
            elif command == examples[3]:
                assert_progress_identity(result, "pull", MODEL)
            executed.add(command)

    with scenario(harness) as current:
        current.create_local_model()
        for command in examples[4:7]:
            result = current.run(command)
            if result.stdout:
                assert_plain(result)
            if command.startswith("modelship import"):
                assert_attached_progress(result)
            executed.add(command)

    with scenario(harness) as current:
        prepare_failed_pull(current)
        for command in examples[7:10]:
            result = current.run(command)
            assert_plain(result)
            if " --retry" in command:
                assert_attached_progress(result)
            executed.add(command)

    with scenario(harness) as current:
        prepare_failed_pull(current)
        result = current.run(examples[10])
        assert_plain(result)
        assert_attached_progress(result)
        executed.add(examples[10])

    with scenario(harness) as current:
        prepare_failed_pull(current)
        task_id = failed_task_id(current)
        command = re.sub(r"tsk_[0-9A-Z]{26}", task_id, examples[11])
        result = current.run(command)
        assert_plain(result)
        if result.stdout != f"✓ Success: Task {task_id} deleted\n":
            raise AcceptanceError(
                f"task delete help flow omitted its full task ID: {result.stdout}"
            )
        executed.add(examples[11])

    with scenario(harness) as current:
        json_documents(current.run(f"modelship pull {MODEL} --json"))
        result = current.run_tty(examples[12], input_text="yes\n")
        if "; files kept at " not in result.stdout:
            raise AcceptanceError("remove help flow did not report retained files")
        executed.add(examples[12])

    if executed != set(examples):
        raise AcceptanceError(
            f"not every help example executed: {set(examples) - executed}"
        )
    print(f"PASS  P7 help examples ({len(examples)} commands)")


def test_configured_storage_applies_to_new_submissions(
    harness: tuple[Path, Path, Path],
) -> None:
    with scenario(harness) as current:
        configured_pull = current.root / "configured-pull"
        configured_import = current.root / "configured-import"
        explicit = current.root / "explicit"

        config = json_documents(
            current.run(
                "modelship config --storage "
                f"{shlex.quote(str(configured_pull))} --pull-concurrency 3 --json"
            )
        )[0]
        if config["data"] != {
            "storage": str(configured_pull),
            "sources": ["modelscope", "huggingface"],
            "pull_concurrency": 3,
        }:
            raise AcceptanceError(f"config did not save pull settings: {config}")
        pull = json_documents(current.run(f"modelship pull {MODEL} --json"))
        pull_target = Path(pull[-1]["data"]["task"]["target_path"])
        if not pull_target.is_relative_to(configured_pull):
            raise AcceptanceError(
                f"default pull ignored configured storage: {pull_target}"
            )

        config = json_documents(
            current.run(
                "modelship config --storage "
                f"{shlex.quote(str(configured_import))} --json"
            )
        )[0]
        if (
            config["data"]["storage"] != str(configured_import)
            or config["data"].get("pull_concurrency") != 3
        ):
            raise AcceptanceError(f"config did not preserve pull settings: {config}")
        current.create_local_model()
        imported = json_documents(
            current.run("modelship import ./Qwen3.6-27B --copy --json")
        )
        import_target = Path(imported[-1]["data"]["task"]["target_path"])
        if not import_target.is_relative_to(configured_import):
            raise AcceptanceError(
                f"managed import ignored reloaded storage: {import_target}"
            )

        explicit_pull = json_documents(
            current.run(
                "modelship pull Qwen/ExplicitStorage --to "
                f"{shlex.quote(str(explicit))} --json"
            )
        )
        explicit_target = Path(explicit_pull[-1]["data"]["task"]["target_path"])
        if not explicit_target.is_relative_to(explicit):
            raise AcceptanceError(
                f"explicit pull --to did not override config: {explicit_target}"
            )

    print("PASS  P7 configured storage reload and explicit override")


def run_mode(
    current: Scenario, command: str, mode: str, *, input_text: str = ""
) -> Result:
    if mode == "tty":
        result = current.run_tty(command, input_text=input_text)
        if not result.stdout.strip():
            raise AcceptanceError(f"TTY command returned no output: {command}")
        if command.startswith(("modelship pull", "modelship import")):
            stdout = strip_ansi(result.stdout)
            stderr = strip_ansi(result.stderr)
            if (
                "✓ Success: Task completed:" in stdout
                or "✓ Success: Task completed:" not in stderr
            ):
                raise AcceptanceError(f"TTY progress did not stay on stderr: {command}")
            if "\x1b[2K" not in result.stderr:
                raise AcceptanceError(
                    f"TTY progress was not refreshed in place: {command}"
                )
            assert_attached_progress(result)
        return result
    if mode == "json":
        result = current.run(f"{command} --json")
        json_documents(result)
        return result
    result = current.run(command)
    assert_plain(result)
    if command.startswith(("modelship pull", "modelship import")) and (
        "✓ Success: Task completed:" in result.stdout
        or "✓ Success: Task completed:" not in result.stderr
    ):
        raise AcceptanceError(f"plain progress did not stay on stderr: {command}")
    if command.startswith(("modelship pull", "modelship import")):
        assert_attached_progress(result)
    return result


def test_output_mode_matrix(harness: tuple[Path, Path, Path]) -> None:
    covered = {command: set() for command in MATRIX_COMMANDS}
    for mode in sorted(MATRIX_MODES):
        with scenario(harness) as current:
            (current.cwd / "models").mkdir()
            run_mode(current, "modelship config --storage ./models", mode)
            covered["config"].add(mode)

        with scenario(harness) as current:
            run_mode(current, f"modelship pull {MODEL}", mode)
            covered["pull"].add(mode)

        with scenario(harness) as current:
            current.create_local_model()
            run_mode(current, "modelship import ./Qwen3.6-27B", mode)
            covered["import"].add(mode)

        with scenario(harness) as current:
            json_documents(current.run(f"modelship pull {MODEL} --json"))
            for name, command in (
                ("list", "modelship list"),
                ("show", f"modelship show modelscope:{MODEL}@{RESOLVED_REVISION}"),
                ("task", "modelship task"),
            ):
                run_mode(current, command, mode)
                covered[name].add(mode)

        with scenario(harness) as current:
            json_documents(current.run(f"modelship pull {MODEL} --json"))
            command = f"modelship remove modelscope:{MODEL}@{RESOLVED_REVISION}"
            if mode == "tty":
                result = run_mode(current, command, mode, input_text="yes\n")
                if "; files kept at " not in result.stdout:
                    raise AcceptanceError("TTY remove omitted retained path")
            else:
                run_mode(current, f"{command} --yes", mode)
            covered["remove"].add(mode)

    expected = {command: MATRIX_MODES for command in MATRIX_COMMANDS}
    if covered != expected:
        raise AcceptanceError(f"output mode matrix incomplete: {covered}")
    print("PASS  P7 pull/import/list/show/remove/task/config TTY/plain/JSON matrix")


def test_result_prefix_stream_styles(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        stdout_tty = current.run_stdout_tty(f"modelship pull {MODEL} --background")
        if "\x1b[32m✓ Success:\x1b[0m Task " not in stdout_tty.stdout:
            raise AcceptanceError(
                f"stdout TTY success prefix is not green: {stdout_tty.stdout!r}"
            )
        if "\x1b" in stdout_tty.stderr:
            raise AcceptanceError(
                f"redirected stderr contains ANSI: {stdout_tty.stderr!r}"
            )
        task_id = assert_background_handoff(
            Result(
                stdout_tty.returncode,
                strip_ansi(stdout_tty.stdout).replace("\r\n", "\n"),
                stdout_tty.stderr,
            )
        )
        current.run(f"modelship task --task-id {task_id} --watch")

    with scenario(harness) as current:
        stderr_tty = current.run_tty("modelship list --limit 0", expected=2)
        if "\x1b[31m✗ Failed:\x1b[0m " not in stderr_tty.stderr:
            raise AcceptanceError(
                f"stderr TTY failure prefix is not red: {stderr_tty.stderr!r}"
            )
        if stderr_tty.stdout:
            raise AcceptanceError(
                f"parser failure unexpectedly wrote stdout: {stderr_tty.stdout!r}"
            )

        no_color = current.run_tty(
            "modelship list --limit 0", expected=2, no_color=True
        )
        if "✗ Failed: " not in no_color.stderr or "\x1b" in no_color.stderr:
            raise AcceptanceError(
                f"NO_COLOR did not retain an unstyled failure symbol: {no_color.stderr!r}"
            )

        plain = current.run("modelship list --limit 0", expected=2)
        if "✗ Failed: " not in plain.stderr or "\x1b" in plain.stderr:
            raise AcceptanceError(
                f"redirected failure prefix is unstable: {plain.stderr!r}"
            )

    with scenario(harness) as current:
        no_color = current.run_stdout_tty(
            f"modelship pull {MODEL} --background", no_color=True
        )
        if "✓ Success: Task " not in no_color.stdout or "\x1b" in no_color.stdout:
            raise AcceptanceError(
                f"NO_COLOR did not retain an unstyled success symbol: {no_color.stdout!r}"
            )
        task_id = assert_background_handoff(
            Result(
                no_color.returncode,
                no_color.stdout.replace("\r\n", "\n"),
                no_color.stderr,
            )
        )
        current.run(f"modelship task --task-id {task_id} --watch")

        redirected_error = current.run_stdout_tty(
            "modelship list --limit 0", expected=2
        )
        if (
            "✗ Failed: " not in redirected_error.stderr
            or "\x1b" in redirected_error.stderr
        ):
            raise AcceptanceError(
                "redirected stderr was styled from stdout TTY state: "
                f"{redirected_error.stderr!r}"
            )

    print("PASS  P19 Success/Failed stream-aware TTY and NO_COLOR styles")


def test_submission_display_contexts(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        current.create_local_model()
        background = current.run("modelship import ./Qwen3.6-27B --background")
        assert_plain(background)
        task_id = assert_background_handoff(background)
        if "Model import plan:" not in background.stderr:
            raise AcceptanceError(
                f"background import omitted its plan:\n{background.stderr}"
            )
        current.run(f"modelship task --task-id {task_id} --watch")

    with scenario(harness) as current:
        recursive_root = current.cwd / "recursive"
        for name in ("Qwen-Text", "Qwen-Vision"):
            model = recursive_root / name
            model.mkdir(parents=True)
            (model / "config.json").write_text("{}")
            (model / "model.safetensors").write_bytes(name.encode())
        recursive = current.run(
            f"modelship import {shlex.quote(str(recursive_root))} --recursive"
        )
        assert_plain(recursive)
        if not recursive.stdout.startswith("✓ Success: 2 tasks created\n"):
            raise AcceptanceError(
                f"recursive import omitted compact task mapping:\n{recursive.stdout}"
            )
        mappings = re.findall(
            r"^  (tsk_[0-9A-Z]+) {2,}(Qwen-(?:Text|Vision))$",
            recursive.stdout,
            re.MULTILINE,
        )
        if len(mappings) != 2 or {name for _, name in mappings} != {
            "Qwen-Text",
            "Qwen-Vision",
        }:
            raise AcceptanceError(
                f"recursive import task mapping is incomplete:\n{recursive.stdout}"
            )
        if "Watch:" in recursive.stdout or "Cancel:" in recursive.stdout:
            raise AcceptanceError(
                f"foreground recursive import emitted handoff commands:\n{recursive.stdout}"
            )
        for task_id, _ in mappings:
            if recursive.stdout.count(task_id) != 1 or task_id in recursive.stderr:
                raise AcceptanceError(
                    f"recursive import repeated task ID {task_id}:\n"
                    f"stdout:\n{recursive.stdout}\nstderr:\n{recursive.stderr}"
                )
        for marker in ("Model 1:", "Model 2:"):
            if recursive.stderr.count(marker) != 1:
                raise AcceptanceError(
                    f"recursive import plan omitted {marker!r}:\n{recursive.stderr}"
                )
        for marker in ("Task:", "Operation:", "Model:"):
            if marker in recursive.stderr:
                raise AcceptanceError(
                    f"recursive attached progress replayed {marker!r}:\n"
                    f"{recursive.stderr}"
                )

    with scenario(harness) as current:
        prepare_failed_pull(current)
        failed = json_documents(current.run("modelship task --state failed --json"))
        parent = failed[0]["data"]["items"][0]["task_id"]
        retried = current.run(f"modelship task --task-id {parent} --retry")
        assert_plain(retried)
        assert_attached_progress(retried)
        if retried.stdout.count("; retry of ") != 1:
            raise AcceptanceError(
                f"foreground retry omitted its parent receipt:\n{retried.stdout}"
            )

    print("PASS  P9 attached, background, recursive import, and retry display contexts")


def test_tty_detach_handoff(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        current.write_fixture(delay=2)
        detached = current.interrupt_tty(f"modelship pull {MODEL}", wait_for=b"pending")
        task_ids = re.findall(
            r"^✓ Success: Task (tsk_[0-9A-Z]+) created$",
            detached.stdout,
            re.MULTILINE,
        )
        if len(task_ids) != 1 or detached.stdout.count(task_ids[0]) != 1:
            raise AcceptanceError(
                f"interrupted foreground pull repeated its receipt:\n{detached.stdout}"
            )
        task_id = task_ids[0]
        detached_at = detached.stderr.find("Detached; task continues.")
        if detached_at < 0:
            raise AcceptanceError(
                f"interrupted foreground pull omitted detach guidance:\n{detached.stderr}"
            )
        if "\r\x1b[2K" not in detached.stderr[:detached_at]:
            raise AcceptanceError(
                f"TTY progress was not cleared before detach guidance:\n{detached.stderr}"
            )
        for marker in ("Task:", "Operation:", "Model:"):
            if marker in detached.stderr[:detached_at]:
                raise AcceptanceError(
                    f"attached progress replayed identity {marker!r}:\n{detached.stderr}"
                )
        normalized_stderr = detached.stderr.replace("\r\n", "\n")
        watch_ids = re.findall(
            r"^Watch:  modelship task --task-id (tsk_[0-9A-Z]{26}) --watch$",
            normalized_stderr,
            re.MULTILINE,
        )
        cancel_ids = re.findall(
            r"^Cancel: modelship task --task-id (tsk_[0-9A-Z]{26}) --cancel$",
            normalized_stderr,
            re.MULTILINE,
        )
        if len(watch_ids) != 1 or watch_ids != cancel_ids:
            raise AcceptanceError(
                f"detach guidance omitted full-ID commands:\n{detached.stderr}"
            )
        full_task_id = watch_ids[0]
        if not full_task_id.startswith(task_id):
            raise AcceptanceError(
                f"detached receipt and handoff IDs disagree:\n{detached.stderr}"
            )
        for command in (
            f"Watch:  modelship task --task-id {full_task_id} --watch",
            f"Cancel: modelship task --task-id {full_task_id} --cancel",
        ):
            if detached.stderr.count(command) != 1:
                raise AcceptanceError(
                    f"detach guidance omitted {command!r}:\n{detached.stderr}"
                )
        task_id = full_task_id

        completed = json_documents(
            current.run(
                f"modelship task --task-id {task_id} --watch --json", timeout=30
            )
        )
        if completed[-1]["type"] != "task_completed":
            raise AcceptanceError(
                f"detached task did not continue to completion: {completed[-1]}"
            )

    with scenario(harness) as current:
        current.write_fixture(delay=2)
        background = current.run(f"modelship pull {MODEL} --background")
        task_id = assert_background_handoff(background)
        detached = current.interrupt_tty(
            f"modelship task --task-id {task_id} --watch", wait_for=b"Task:"
        )
        detached_at = detached.stderr.find("Detached; task continues.")
        if detached_at < 0 or "\r\x1b[2K" not in detached.stderr[:detached_at]:
            raise AcceptanceError(
                f"standalone TTY watch did not clear before detaching:\n{detached.stderr}"
            )
        identity = Result(130, "", detached.stderr[:detached_at])
        display_task_id = assert_progress_identity(identity, "pull", MODEL)
        if display_task_id != task_id:
            raise AcceptanceError(
                f"standalone watch identity did not use the full task ID:\n{detached.stderr}"
            )
        for command in (
            f"Watch:  modelship task --task-id {task_id} --watch",
            f"Cancel: modelship task --task-id {task_id} --cancel",
        ):
            if detached.stderr.count(command) != 1:
                raise AcceptanceError(
                    f"standalone detach omitted {command!r}:\n{detached.stderr}"
                )
        if detached.stderr.count(task_id) != 3:
            raise AcceptanceError(
                f"full task ID was not limited to identity and handoff commands:\n"
                f"{detached.stderr}"
            )
        completed = json_documents(
            current.run(
                f"modelship task --task-id {task_id} --watch --json", timeout=30
            )
        )
        if completed[-1]["type"] != "task_completed":
            raise AcceptanceError(
                f"standalone-detached task did not continue: {completed[-1]}"
            )

    print("PASS  P9 attached and standalone TTY detach cleanup and handoff")


def test_tty_storing_spinner(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        current.write_fixture(finalize_delay=1.2)
        result = current.run_tty(f"modelship pull {MODEL}")
        assert_attached_progress(result)

        frames = re.findall(r"([⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏]) storing", result.stderr)
        distinct_frames = list(dict.fromkeys(frames))
        if distinct_frames[:3] != ["⠋", "⠙", "⠹"]:
            raise AcceptanceError(
                f"TTY storing spinner did not advance in order: {frames!r}\n{result.stderr}"
            )

        tick_frames = re.findall(r"\r\x1b\[2K([⠙⠹⠸⠼⠴⠦⠧⠇⠏⠋]) storing", result.stderr)
        if len(tick_frames) < 2:
            raise AcceptanceError(
                f"TTY storing spinner did not rewrite its last line: {result.stderr}"
            )

        verifying_at = result.stderr.find("verifying")
        if verifying_at < 0:
            raise AcceptanceError(
                "TTY storing spinner was not replaced by verification"
            )
        last_spinner_at = max(
            result.stderr.rfind(f"{frame} storing") for frame in set(frames)
        )
        if last_spinner_at > verifying_at:
            raise AcceptanceError(
                "TTY storing spinner remained after verification started"
            )

    with scenario(harness) as current:
        current.write_fixture(finalize_delay=5)
        detached = current.interrupt_tty(
            f"modelship pull {MODEL}", wait_for="⠙ storing".encode()
        )
        detached_at = detached.stderr.find("Detached; task continues.")
        if detached_at < 0 or "\r\x1b[2K" not in detached.stderr[:detached_at]:
            raise AcceptanceError(
                f"active spinner was not cleared before detach:\n{detached.stderr}"
            )
        if re.search(r"[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏] storing", detached.stderr[detached_at:]):
            raise AcceptanceError(
                f"spinner remained after detach guidance:\n{detached.stderr}"
            )

    with scenario(harness) as current:
        current.write_fixture(finalize_delay=1.2)
        plain = current.run(f"modelship pull {MODEL}")
        if plain.stderr.count("storing") != 1 or re.search(
            r"[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏]", plain.stderr
        ):
            raise AcceptanceError(
                f"plain storing output gained TTY animation:\n{plain.stderr}"
            )

    with scenario(harness) as current:
        current.write_fixture(finalize_delay=1.2)
        json_result = current.run(f"modelship pull {MODEL} --json")
        json_documents(json_result)
        if "storing" in json_result.stdout + json_result.stderr or re.search(
            r"[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏]", json_result.stdout + json_result.stderr
        ):
            raise AcceptanceError("JSONL output contains storing presentation data")

    print("PASS  P11 TTY storing spinner frames and cleanup")


def assert_field_order(text: str, labels: tuple[str, ...]) -> None:
    positions = []
    for label in labels:
        marker = f"{label}:"
        position = text.find(marker)
        if position < 0:
            raise AcceptanceError(f"missing text field {marker}\n{text}")
        positions.append(position)
    if positions != sorted(positions):
        raise AcceptanceError(
            f"text fields are out of contract order: {labels}\n{text}"
        )


def test_frozen_text_and_error_contracts(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        json_error(
            current.run("modelship list --limit 0 --json", expected=2),
            "INVALID_ARGUMENT",
        )
        delete_without_confirmation = json_error(
            current.run(
                "modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV --delete --json",
                expected=2,
            ),
            "CONFIRMATION_REQUIRED",
        )
        if (
            delete_without_confirmation["error"]["action"]
            != "modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV "
            "--delete --yes --json"
        ):
            raise AcceptanceError(
                "task delete confirmation error omitted the executable JSON action: "
                f"{delete_without_confirmation}"
            )
        config = current.run("modelship config")
        if "Sources: modelscope,huggingface" not in config.stdout:
            raise AcceptanceError(
                f"config text has unstable source formatting: {config.stdout}"
            )

        pull = json_documents(
            current.run(f"modelship pull modelscope:{MODEL}@main --json")
        )
        submitted = next(
            document for document in pull if document["type"] == "task_submitted"
        )
        task_id = submitted["data"]["task"]["task_id"]
        completed = pull[-1]["data"]["task"]
        model_id = completed["model_id"]
        target_path = Path(completed["target_path"])

        available = current.run(f"modelship pull modelscope:{MODEL}@main")
        expected_available = (
            f"✓ Success: Model {MODEL} already available\n"
            f"Revision: {RESOLVED_REVISION}\n"
            f"Path: {target_path}\n"
        )
        if available.stdout != expected_available:
            raise AcceptanceError(
                f"idempotent pull text differs:\nexpected={expected_available!r}\n"
                f"actual={available.stdout!r}"
            )

        model_list = current.run(f"modelship list modelscope:{MODEL}@main")
        header = model_list.stdout.splitlines()[0]
        for column in (
            "MODEL ID",
            "TASK ID",
            "MODEL",
            "SOURCE",
            "REVISION",
            "STATE",
            "PROGRESS",
            "SIZE",
            "CREATED",
        ):
            if column not in header:
                raise AcceptanceError(f"model list omitted {column}: {header}")
        data_rows = model_list.stdout.splitlines()[1:]
        if not data_rows or not any("ready" in row for row in data_rows):
            raise AcceptanceError(
                f"ready model did not use availability state: {model_list.stdout}"
            )
        for task_state in (
            "resolving",
            "downloading",
            "copying",
            "verifying",
            "failed",
        ):
            if any(task_state in row for row in data_rows):
                raise AcceptanceError(
                    f"model list leaked task state {task_state}: {model_list.stdout}"
                )
        exact_search = current.run(f"modelship list {MODEL}")
        if MODEL not in exact_search.stdout:
            raise AcceptanceError(
                f"universal list query did not match the exact remote name: "
                f"{exact_search.stdout}"
            )
        for query in ("ｑＷｅＮ", "qWeN3.6"):
            searched = current.run(f"modelship list {query}")
            if MODEL not in searched.stdout:
                raise AcceptanceError(
                    f"P16 universal discovery did not use normalized containment for "
                    f"{query}: {searched.stdout}"
                )
            exact = current.run(f"modelship list --name {query}")
            if exact.stdout != "No models.\n":
                raise AcceptanceError(
                    f"P16 exact name filter unexpectedly used containment for "
                    f"{query}: {exact.stdout}"
                )

        model_info = current.run(f"modelship show modelscope:{MODEL}@main")
        assert_field_order(
            model_info.stdout,
            (
                "Model ID",
                "Name",
                "Source",
                "Label",
                "Requested revision",
                "Resolved revision",
                "State",
                "Created",
                "Updated",
                "Path",
                "Size",
                "Files",
                "Digest algorithm",
                "Content digest",
                "Latest task ID",
                "Latest task kind",
                "Latest task state",
                "Ownership",
            ),
        )
        if "Requested revision: main" not in model_info.stdout:
            raise AcceptanceError(
                f"model detail lost requested revision: {model_info.stdout}"
            )

        task_info = current.run(f"modelship show {task_id}")
        assert_field_order(
            task_info.stdout,
            (
                "Task ID",
                "Kind",
                "Model ID",
                "State",
                "Created",
                "Started",
                "Finished",
                "Source",
                "Import path",
                "Target path",
                "Files",
                "Bytes",
                "Speed",
                "ETA",
                "Current file",
                "Error code",
                "Error",
                "Retryable",
            ),
        )
        if "\nFILES\nSTATE" not in task_info.stdout:
            raise AcceptanceError(f"task detail omitted file table: {task_info.stdout}")

        tasks = current.run("modelship task --state all")
        task_header = tasks.stdout.splitlines()[0]
        for column in ("TASK", "KIND", "MODEL", "STATE", "PROGRESS", "UPDATED"):
            if column not in task_header:
                raise AcceptanceError(f"task list omitted {column}: {task_header}")

        canceled = current.run(f"modelship task --task-id {task_id} --cancel")
        if (
            not canceled.stdout.startswith("✓ Success: Task ")
            or " already completed\n" not in canceled.stdout
            or "Retry:" in canceled.stdout
        ):
            raise AcceptanceError(
                f"completed cancel text is not idempotent: {canceled.stdout}"
            )

        shutil.rmtree(target_path)
        removed = current.run(f"modelship remove modelscope:{MODEL}@main --yes")
        if (
            f"✓ Success: Model {str(model_id)[:16]} unregistered;" not in removed.stdout
            or "retained path already absent:" not in removed.stdout
            or "Changed:" in removed.stdout
        ):
            raise AcceptanceError(
                f"remove text omitted contract fields: {removed.stdout}"
            )

    with scenario(harness) as current:
        prepare_failed_pull(current)
        missing = json_documents(current.run("modelship list --state missing --json"))[
            0
        ]["data"]["items"]
        if len(missing) != 1 or missing[0]["state"] != "missing":
            raise AcceptanceError(
                f"failed first acquisition was not missing: {missing}"
            )
        failed = json_documents(current.run("modelship task --state failed --json"))
        parent = failed[0]["data"]["items"][0]["task_id"]
        retried = current.run(f"modelship task --task-id {parent} --retry --background")
        retry_lines = re.findall(
            r"^✓ Success: Task tsk_[0-9A-Z]+ created; retry of (tsk_[0-9A-Z]+)$",
            retried.stdout,
            re.MULTILINE,
        )
        if (
            len(retry_lines) != 1
            or len(retry_lines[0]) < 16
            or not str(parent).startswith(retry_lines[0])
        ):
            raise AcceptanceError(f"retry text omitted parent task: {retried.stdout}")
        retry_task_id = assert_background_handoff(retried)
        current.run(f"modelship task --task-id {retry_task_id} --watch")

    print("PASS  P7 frozen text templates and early JSON errors")


def local_timestamp(value: str, timezone: str) -> str:
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    localized = timestamp.astimezone(ZoneInfo(timezone))
    return localized.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def field_value(text: str, label: str) -> str:
    prefix = f"{label}:"
    for line in text.splitlines():
        if line.startswith(prefix):
            return line.removeprefix(prefix).strip()
    raise AcceptanceError(f"missing {label} field:\n{text}")


def test_p13_disambiguation_and_local_time(
    harness: tuple[Path, Path, Path],
) -> None:
    with scenario(harness) as current:
        first = current.root / "first" / "Shared-Model"
        second = current.root / "second" / "Shared-Model"
        for path, content in ((first, b"first"), (second, b"second")):
            path.mkdir(parents=True)
            (path / "config.json").write_text("{}")
            (path / "model.safetensors").write_bytes(content)
            current.run(f"modelship import {shlex.quote(str(path))}")

        ambiguous = current.run("modelship show Shared-Model", expected=2)
        plain_ambiguous = strip_ansi(ambiguous.stderr)
        if (
            not plain_ambiguous.startswith("✗ Failed: ")
            or "ERROR [" in ambiguous.stderr
            or ambiguous.stderr.count("Try: modelship show --model-id mdl_") != 2
        ):
            raise AcceptanceError(
                f"plain show ambiguity omitted candidates/actions:\n{ambiguous.stderr}"
            )
        json_ambiguous = json_error(
            current.run("modelship show Shared-Model --json", expected=2),
            "TARGET_AMBIGUOUS",
        )
        ambiguity_details = json_ambiguous["error"]["details"]
        candidate_revisions = [
            candidate["resolved_revision"]
            for candidate in ambiguity_details["candidates"]
        ]
        if (
            ambiguity_details["candidate_count"] != 2
            or len(ambiguity_details["alternative_actions"]) != 2
        ):
            raise AcceptanceError(
                f"JSON show ambiguity is incomplete: {json_ambiguous}"
            )

        selected = current.run_tty("modelship show Shared-Model", input_text="2\n")
        if (
            'Multiple targets match "Shared-Model" for show:' not in selected.stderr
            or "#  MODEL ID" not in selected.stderr
            or "SOURCE" not in selected.stderr
            or "REVISION" not in selected.stderr
            or "CREATED" not in selected.stderr
            or any(revision not in selected.stderr for revision in candidate_revisions)
            or "Storage root:" in selected.stderr
            or "Path:" in selected.stderr
            or "Select [1-2] or q to cancel:" not in selected.stderr
            or "Model ID:" not in selected.stdout
        ):
            raise AcceptanceError(
                f"TTY show did not select one exact registration:\n{selected.stderr}\n{selected.stdout}"
            )

        before = json_documents(current.run("modelship list Shared-Model --json"))[0][
            "data"
        ]["items"]
        canceled = current.run_tty("modelship remove Shared-Model", input_text="q\n")
        if "Canceled." not in canceled.stderr or canceled.stdout:
            raise AcceptanceError(f"remove q did not cancel cleanly: {canceled.stderr}")
        after_q = json_documents(current.run("modelship list Shared-Model --json"))[0][
            "data"
        ]["items"]
        if len(before) != 2 or len(after_q) != 2:
            raise AcceptanceError("remove q changed the registration set")

        interrupted = current.interrupt_tty(
            "modelship remove Shared-Model", wait_for=b"Select ["
        )
        if interrupted.returncode != 130:
            raise AcceptanceError(
                f"remove selection Ctrl+C returned {interrupted.returncode}"
            )
        after_interrupt = json_documents(
            current.run("modelship list Shared-Model --json")
        )[0]["data"]["items"]
        if len(after_interrupt) != 2:
            raise AcceptanceError(
                "remove selection Ctrl+C changed the registration set"
            )

        removed = current.run_tty(
            "modelship remove Shared-Model --yes", input_text="1\n"
        )
        if (
            "Select [1-2] or q to cancel:" not in removed.stderr
            or "Registration to remove:" not in removed.stderr
            or 'Type "yes"' in removed.stderr
            or "✓ Success: Model " not in removed.stdout
            or " unregistered; files kept at " not in removed.stdout
        ):
            raise AcceptanceError(
                f"remove --yes did not preserve selection/preview semantics:\n{removed.stderr}\n{removed.stdout}"
            )
        remaining = json_documents(current.run("modelship list Shared-Model --json"))[
            0
        ]["data"]["items"]
        if len(remaining) != 1:
            raise AcceptanceError(
                "single-item remove changed the wrong registration count"
            )
        model_id = remaining[0]["model_id"]

        current.timezone = "Asia/Shanghai"
        shanghai_json = current.run(f"modelship show {model_id} --json")
        model = json_documents(shanghai_json)[0]["data"]["model"]
        created_utc = model["created_at"]
        shanghai = current.run(f"modelship show {model_id}")
        if field_value(shanghai.stdout, "Created") != local_timestamp(
            created_utc, "Asia/Shanghai"
        ):
            raise AcceptanceError(f"Shanghai local time is wrong:\n{shanghai.stdout}")

        current.timezone = "America/New_York"
        new_york_json = current.run(f"modelship show {model_id} --json")
        new_york = current.run(f"modelship show {model_id}")
        if field_value(new_york.stdout, "Created") != local_timestamp(
            created_utc, "America/New_York"
        ):
            raise AcceptanceError(f"New York local time is wrong:\n{new_york.stdout}")
        if shanghai_json.stdout != new_york_json.stdout or not created_utc.endswith(
            "Z"
        ):
            raise AcceptanceError(
                "JSON model timestamps changed with the client timezone"
            )
        if any(
            suffix in field_value(new_york.stdout, "Created")
            for suffix in ("Z", "EST", "EDT", "+", "-04:00", "-05:00")
        ):
            raise AcceptanceError(
                f"human timestamp leaked a timezone suffix: {new_york.stdout}"
            )

    with scenario(harness) as current:
        current.run(f"modelship pull modelscope:{MODEL}@main")
        current.run(f"modelship pull huggingface:{MODEL}@main")
        cross_source = json_error(
            current.run(
                f"modelship remove {MODEL} --all-revisions --yes --json",
                expected=2,
            ),
            "TARGET_AMBIGUOUS",
        )
        cross_source_details = cross_source["error"]["details"]
        alternatives = cross_source_details["alternative_actions"]
        if (
            cross_source_details["candidate_count"] != 2
            or len(alternatives) != 2
            or not all("--all-revisions --yes --json" in item for item in alternatives)
            or not all("--name 'Qwen/Qwen3.6-27B'" in item for item in alternatives)
            or not any("--source modelscope" in item for item in alternatives)
            or not any("--source huggingface" in item for item in alternatives)
        ):
            raise AcceptanceError(
                f"cross-source bulk remove ambiguity is incomplete: {cross_source}"
            )

    for action in ("watch", "cancel"):
        with scenario(harness) as current:
            current.write_fixture(delay=0.8)
            task_ids = [
                assert_background_handoff(
                    current.run(f"modelship pull {source}:{MODEL}@main --background")
                )
                for source in ("modelscope", "huggingface")
            ]
            result = current.run_tty(
                f"modelship task {MODEL} --{action}", input_text="1\n", timeout=30
            )
            if (
                f"for task_{action}:" not in result.stderr
                or "#  TASK ID" not in result.stderr
                or "ORIGIN" not in result.stderr
                or "PROGRESS" not in result.stderr
                or "UPDATED" not in result.stderr
                or "Select [1-2] or q to cancel:" not in result.stderr
            ):
                raise AcceptanceError(
                    f"TTY task {action} did not disambiguate active tasks:\n{result.stderr}"
                )
            for task_id in task_ids:
                current.run(f"modelship task --task-id {task_id} --cancel")

    with scenario(harness) as current:
        current.write_fixture(
            download_error={
                "code": "NETWORK_ERROR",
                "message": "offline retry fixture",
                "retryable": True,
                "action": f"modelship task {MODEL} --retry",
            }
        )
        current.run(f"modelship pull modelscope:{MODEL}@main", expected=1)
        current.run(f"modelship pull huggingface:{MODEL}@main", expected=1)
        current.write_fixture()
        retried = current.run_tty(f"modelship task {MODEL} --retry", input_text="1\n")
        if (
            "for task_retry:" not in retried.stderr
            or "#  TASK ID" not in retried.stderr
            or "ORIGIN" not in retried.stderr
            or "ERROR CODE" not in retried.stderr
            or "ERROR" not in retried.stderr
            or "FINISHED" not in retried.stderr
            or "Select [1-2] or q to cancel:" not in retried.stderr
            or "; retry of " not in retried.stdout
        ):
            raise AcceptanceError(
                f"TTY retry did not select one current leaf:\n{retried.stderr}\n{retried.stdout}"
            )

    print("PASS  P13/P14 disambiguation tables, exact mutations, and client local time")


def assert_full_machine_ids(value: object) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            if key in {"model_id", "task_id", "parent_task_id"} and item is not None:
                prefix = "mdl_" if key == "model_id" else "tsk_"
                if (
                    re.fullmatch(
                        rf"{prefix}[0-7][0-9A-HJKMNPQRSTVWXYZ]{{25}}", str(item)
                    )
                    is None
                ):
                    raise AcceptanceError(
                        f"machine output contains a non-full {key}: {item}"
                    )
            assert_full_machine_ids(item)
    elif isinstance(value, list):
        for item in value:
            assert_full_machine_ids(item)


def seed_short_id_collisions(current: Scenario) -> None:
    current.run("modelship list --json")
    current.stop_daemon()
    registry_path = current.home / "registry-v2.db"
    timestamp = "2026-09-03T00:00:00.000Z"
    with sqlite3.connect(registry_path) as registry:
        registry.execute("PRAGMA foreign_keys = ON")
        for index, model_id in enumerate(MODEL_COLLISION_IDS):
            registry.execute(
                """
                INSERT INTO models (
                    model_id, source, ownership, namespace, repository, display_name,
                    normalized_name, resolved_revision, content_digest,
                    canonical_storage_root, canonical_source_path, final_path, label,
                    state, state_version, latest_task_id, file_count, size_bytes,
                    created_at, updated_at, ready_at, removed_at, superseded_at
                ) VALUES (
                    ?, 'huggingface', 'managed', 'Acme', ?, ?, NULL, ?, NULL,
                    ?, NULL, ?, NULL, 'ready', 0, NULL, 0, 0, ?, ?, ?, NULL, NULL
                )
                """,
                (
                    model_id,
                    f"Collision-{index}",
                    f"Acme/Collision-{index}",
                    f"revision-{index}",
                    str(current.root / "models"),
                    str(current.root / "models" / f"collision-{index}"),
                    timestamp,
                    timestamp,
                    timestamp,
                ),
            )
        for index, task_id in enumerate(TASK_COLLISION_IDS):
            registry.execute(
                """
                INSERT INTO tasks (
                    task_id, kind, model_id, parent_task_id, import_ownership, status,
                    state_version, bytes_total, bytes_completed, files_total,
                    files_completed, current_file, speed_bytes_per_second, eta_seconds,
                    error_code, error_message, error_retryable, error_action,
                    created_at, updated_at, started_at, heartbeat_at, finished_at
                ) VALUES (
                    ?, 'import', NULL, NULL, 'external', 'canceled', 0, NULL, 0,
                    NULL, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                    ?, ?, NULL, NULL, ?
                )
                """,
                (task_id, timestamp, timestamp, timestamp),
            )
            request = {
                "kind": "import",
                "source_path": str(current.root / f"source-{index}"),
                "name": {
                    "display": f"Collision-{index}",
                    "normalized": f"collision-{index}",
                },
                "label": None,
                "ownership": "external",
                "storage_root": str(current.root / f"source-{index}"),
                "replace": False,
            }
            registry.execute(
                "INSERT INTO task_requests (task_id, request_json, created_at) VALUES (?, ?, ?)",
                (task_id, json.dumps(request, separators=(",", ":")), timestamp),
            )
        if registry.execute("PRAGMA foreign_key_check").fetchall():
            raise AcceptanceError(
                "short-ID collision fixture violates Registry foreign keys"
            )


def test_p20_short_id_entrypoints(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        completed = json_documents(
            current.run(f"modelship pull modelscope:{MODEL}@main --json")
        )[-1]
        task = completed["data"]["task"]
        model_id = str(task["model_id"])
        task_id = str(task["task_id"])
        short_model_id = model_id[:16].lower()
        short_task_id = task_id[:16].lower()

        commands = (
            f"modelship show --model-id {short_model_id} --json",
            f"modelship show --task-id {short_task_id} --json",
            f"modelship task --model-id {short_model_id} --state all --json",
            f"modelship task --task-id {short_task_id} --state all --json",
            f"modelship task --task-id {short_task_id} --watch --json",
            f"modelship task --task-id {short_task_id} --cancel --json",
        )
        for command in commands:
            documents = json_documents(current.run(command))
            assert_full_machine_ids(documents)
            encoded = json.dumps(documents)
            if model_id not in encoded and task_id not in encoded:
                raise AcceptanceError(
                    f"short-ID command omitted its full identity: {command}"
                )

        no_color = current.run_tty(
            f"modelship show --model-id {short_model_id}", no_color=True
        )
        if (
            "\x1b[" in no_color.stdout + no_color.stderr
            or field_value(no_color.stdout, "Model ID") != model_id[:16]
        ):
            raise AcceptanceError(
                "NO_COLOR short-ID show lost its canonical display ID or leaked ANSI"
            )

        removed = json_documents(
            current.run(f"modelship remove --model-id {short_model_id} --yes --json")
        )[0]
        assert_full_machine_ids(removed)
        if (
            removed["type"] != "models_removed"
            or removed["data"]["items"][0]["model_id"] != model_id
        ):
            raise AcceptanceError(f"short-ID remove changed identity: {removed}")

    with scenario(harness) as current:
        prepare_failed_pull(current)
        task_id = failed_task_id(current)
        short_task_id = task_id[:16].lower()
        confirmation = json_error(
            current.run(
                f"modelship task --task-id {short_task_id} --delete --json",
                expected=2,
            ),
            "CONFIRMATION_REQUIRED",
        )
        if confirmation["error"]["details"].get(
            "task_id"
        ) != task_id or task_id not in str(confirmation["error"].get("action")):
            raise AcceptanceError(
                f"short-ID delete confirmation did not use the full task ID: {confirmation}"
            )
        preview = json_documents(
            current.run(
                f"modelship task --task-id {short_task_id} --delete --dry-run --yes --json"
            )
        )[0]
        if (
            preview["type"] != "task_delete_plan"
            or preview["data"]["task_id"] != task_id
        ):
            raise AcceptanceError(
                f"short-ID delete preview changed identity: {preview}"
            )
        deleted = json_documents(
            current.run(f"modelship task {short_task_id} --delete --yes --json")
        )[0]
        if deleted["type"] != "task_deleted" or deleted["data"]["task_id"] != task_id:
            raise AcceptanceError(
                f"positional short-ID delete changed identity: {deleted}"
            )

    with scenario(harness) as current:
        prepare_failed_pull(current)
        parent = failed_task_id(current)
        short_parent = parent[:16].lower()
        retried = json_documents(
            current.run(
                f"modelship task --task-id {short_parent} --retry --background --json"
            )
        )[0]
        assert_full_machine_ids(retried)
        if retried["type"] != "task_submitted":
            raise AcceptanceError(f"short-ID retry changed parent identity: {retried}")
        child = str(retried["data"]["task"]["task_id"])
        retried_detail = json_documents(
            current.run(f"modelship show --task-id {child} --json")
        )[0]
        assert_full_machine_ids(retried_detail)
        if retried_detail["data"]["task"].get("parent_task_id") != parent:
            raise AcceptanceError(
                f"short-ID retry changed parent identity: {retried_detail}"
            )

    with scenario(harness) as current:
        seed_short_id_collisions(current)
        model_short = MODEL_COLLISION_IDS[0][:16].lower()
        task_short = TASK_COLLISION_IDS[0][:16].lower()
        task_list = json_documents(
            current.run(f"modelship task --task-id {task_short} --state all --json")
        )[0]
        if [item["task_id"] for item in task_list["data"]["items"]] != list(
            reversed(TASK_COLLISION_IDS)
        ):
            raise AcceptanceError(
                f"short task list did not return both full IDs: {task_list}"
            )

        ambiguous_commands = (
            f"modelship show --model-id {model_short} --json",
            f"modelship remove --model-id {model_short} --yes --json",
            f"modelship show --task-id {task_short} --json",
            f"modelship task --task-id {task_short} --watch --json",
            f"modelship task --task-id {task_short} --cancel --json",
            f"modelship task --task-id {task_short} --retry --background --json",
            f"modelship task --task-id {task_short} --delete --yes --json",
        )
        for command in ambiguous_commands:
            error = json_error(current.run(command, expected=2), "TARGET_AMBIGUOUS")
            details = error["error"]["details"]
            if details["candidate_count"] != 2:
                raise AcceptanceError(f"short-ID ambiguity lost candidates: {error}")
            assert_full_machine_ids(details["candidates"])
            for alternative in details["alternative_actions"]:
                if (
                    re.search(
                        r"(?:mdl|tsk)_[0-7][0-9A-HJKMNPQRSTVWXYZ]{25}",
                        alternative,
                    )
                    is None
                ):
                    raise AcceptanceError(
                        f"short alternative is not exact: {alternative}"
                    )

        selected = current.run_tty(
            f"modelship show --task-id {task_short}", input_text="2\n"
        )
        if (
            "Select [1-2] or q to cancel:" not in selected.stderr
            or TASK_COLLISION_IDS[0] not in selected.stdout
        ):
            raise AcceptanceError(
                "TTY short-ID selection did not resolve the selected full ID"
            )
        ci = current.run_tty(
            f"modelship show --task-id {task_short}", expected=2, ci=True
        )
        plain_ci = strip_ansi(ci.stderr)
        if (
            "Select [" in plain_ci
            or not plain_ci.startswith("✗ Failed: ")
            or not all(task_id in plain_ci for task_id in TASK_COLLISION_IDS)
        ):
            raise AcceptanceError("CI TTY attempted interactive short-ID selection")
        tty_json = current.run_tty(
            f"modelship show --task-id {task_short} --json", expected=2
        )
        json_error(tty_json, "TARGET_AMBIGUOUS")
        if "Select [" in tty_json.stderr:
            raise AcceptanceError("TTY JSON attempted interactive short-ID selection")

        for selector, code in (
            ("mdl_7ZZZZZZZZZZZ", "MODEL_NOT_FOUND"),
            ("tsk_7ZZZZZZZZZZZ", "TASK_NOT_FOUND"),
        ):
            option = "--model-id" if selector.startswith("mdl_") else "--task-id"
            json_error(
                current.run(f"modelship show {option} {selector} --json", expected=1),
                code,
            )

    print("PASS  P20 full/short ID entrypoints, ambiguity, JSON, TTY, CI, and NO_COLOR")


def start_foreground_server(
    current: Scenario,
) -> tuple[subprocess.Popen[str], dict[str, object]]:
    process = subprocess.Popen(
        [
            str(current.modelship),
            "server",
            "start",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--foreground",
            "--json",
        ],
        cwd=current.cwd,
        env=current.environment(),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert process.stdout is not None
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            _, stderr = process.communicate(timeout=1)
            raise AcceptanceError(
                f"foreground server exited before its receipt: {process.returncode}\n{stderr}"
            )
        readable, _, _ = select.select([process.stdout], [], [], 0.05)
        if readable:
            line = process.stdout.readline()
            if line:
                document = json_documents(Result(0, line))[0]
                if document.get("type") != "server_action":
                    raise AcceptanceError(
                        f"foreground server returned an unexpected receipt: {document}"
                    )
                return process, document
    process.kill()
    process.communicate(timeout=1)
    raise AcceptanceError("foreground server did not emit its start receipt")


def wait_for_server_stopped(current: Scenario) -> dict[str, object]:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        document = json_documents(current.run("modelship server status --json"))[0]
        if document["data"]["runtime_state"] == "stopped":
            return document
        time.sleep(0.02)
    raise AcceptanceError("foreground server lease did not stop its listener")


def test_p24_foreground_cli_lifecycle(harness: tuple[Path, Path, Path]) -> None:
    with scenario(harness) as current:
        process, started = start_foreground_server(current)
        try:
            server = started["data"]["server"]
            if not server["foreground"] or server["runtime_state"] != "running":
                raise AcceptanceError(f"foreground listener is not running: {started}")
            port = server["port"]
            for command in (
                f"modelship server start --host 127.0.0.1 --port {port} --foreground --json",
                f"modelship server start --host 127.0.0.1 --port {port} --json",
            ):
                json_error(current.run(command, expected=1), "SERVER_ALREADY_RUNNING")

            local = json_documents(current.run("modelship list --json"))[0]
            if (
                local["type"] != "model_list"
                or local["data"]["scope"] != "local"
                or local["data"]["remote_peer_id"] is not None
            ):
                raise AcceptanceError(
                    f"foreground listener changed local list semantics: {local}"
                )

            process.send_signal(signal.SIGINT)
            remaining, stderr = process.communicate(timeout=10)
            if process.returncode != 0 or remaining or stderr:
                raise AcceptanceError(
                    "SIGINT foreground shutdown was not clean: "
                    f"code={process.returncode} stdout={remaining!r} stderr={stderr!r}"
                )
            stopped = wait_for_server_stopped(current)
            if stopped["data"]["desired_running"] or stopped["data"]["foreground"]:
                raise AcceptanceError(
                    f"SIGINT left a persisted foreground lease: {stopped}"
                )
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=1)

        process, _started = start_foreground_server(current)
        try:
            process.send_signal(signal.SIGTERM)
            process.communicate(timeout=10)
            if process.returncode != -signal.SIGTERM:
                raise AcceptanceError(
                    f"SIGTERM foreground process returned {process.returncode}"
                )
            stopped = wait_for_server_stopped(current)
            if stopped["data"]["desired_running"] or stopped["data"]["foreground"]:
                raise AcceptanceError(
                    f"SIGTERM left a persisted foreground lease: {stopped}"
                )
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=1)

    print(
        "PASS  P24 foreground CLI ownership, conflicts, SIGINT/SIGTERM, and local IPC"
    )


def fixture_calls(current: Scenario) -> list[dict[str, object]]:
    return [json.loads(line) for line in current.call_log.read_text().splitlines()]


def test_p31_explicit_hub_pull(harness: tuple[Path, Path, Path]) -> None:
    for source in ("modelscope", "huggingface"):
        with scenario(harness) as current:
            storage = current.root / "hub-storage"
            submitted = json_documents(
                current.run(
                    f"modelship --json pull --remote {source} {MODEL}@refs/main "
                    f"--to {storage} --replace -b"
                )
            )[0]
            if submitted.get("type") != "task_submitted":
                raise AcceptanceError(f"P31 Hub submission changed: {submitted}")
            task_id = submitted["data"]["task"]["task_id"]
            watched = json_documents(
                current.run(f"modelship task --task-id {task_id} --watch --json")
            )
            task = watched[-1]["data"]["task"]
            if (
                watched[-1].get("type") != "task_completed"
                or task["source"] != source
                or task["requested_revision"] != "refs/main"
                or task["resolved_revision"] != RESOLVED_REVISION
            ):
                raise AcceptanceError(f"P31 Hub source/revision changed: {watched}")
            path = Path(str(task["target_path"]))
            if (
                not path.is_relative_to(storage)
                or (path / "config.json").read_bytes() != b"{}"
                or (path / "weights/model.bin").read_bytes() != b"fixture-weights"
            ):
                raise AcceptanceError(f"P31 Hub bytes/path changed: {path}")
            before = json_documents(current.run("modelship task --json"))[0]
            for arguments in (
                f"{MODEL}@refs/main --remote {source}",
                f"{source}:{MODEL}@main",
            ):
                reused = json_documents(
                    current.run(f"modelship pull {arguments} --to {storage} --json")
                )[0]
                if (
                    reused.get("type") != "model_available"
                    or reused["data"]["already_available"] is not True
                    or reused["data"]["model"]["source"] != source
                    or reused["data"]["model"]["model_id"] != task["model_id"]
                ):
                    raise AcceptanceError(f"P31 Hub pull did not reuse: {reused}")
            after = json_documents(current.run("modelship task --json"))[0]
            peers = json_documents(current.run("modelship remote list --json"))[0]
            calls = fixture_calls(current)
            if (
                len(after["data"]["items"]) != len(before["data"]["items"])
                or peers["data"]["items"]
                or {call["source"] for call in calls} != {source}
                or calls[0]["revision"] != "refs/main"
                or sum(call["operation"] == "download" for call in calls) != 1
            ):
                raise AcceptanceError(
                    f"P31 reuse/login/source routing changed: {calls}"
                )
    print("PASS  P31 explicit Hub revision, storage, background, bytes and reuse")


def test_p31_explicit_hub_failures(harness: tuple[Path, Path, Path]) -> None:
    for source in ("modelscope", "huggingface"):
        for code, cli_code in (
            ("MODEL_NOT_FOUND", "REMOTE_REPOSITORY_NOT_FOUND"),
            ("AUTH_REQUIRED", "AUTH_REQUIRED"),
        ):
            with scenario(harness) as current:
                fixture = json.loads(current.fixture.read_text())
                fixture[source]["resolve_error"] = {
                    "code": code,
                    "message": "P31 explicit-source failure",
                    "retryable": False,
                }
                current.fixture.write_text(json.dumps(fixture))
                json_error(
                    current.run(
                        f"modelship pull {MODEL} --remote {source} --json", expected=1
                    ),
                    cli_code,
                )
                tasks = json_documents(current.run("modelship task --json"))[0]
                calls = fixture_calls(current)
                if (
                    tasks["data"]["items"]
                    or not calls
                    or {call["source"] for call in calls} != {source}
                ):
                    raise AcceptanceError(
                        f"P31 resolve failure routing changed: {calls}"
                    )
        with scenario(harness) as current:
            fixture = json.loads(current.fixture.read_text())
            fixture[source]["download_error_after_files"] = 1
            fixture[source]["download_error_after_files_detail"] = {
                "code": "NETWORK_ERROR",
                "message": "P31 retryable failure after one file",
                "retryable": True,
            }
            current.fixture.write_text(json.dumps(fixture))
            failed = json_documents(
                current.run(
                    f"modelship pull {MODEL} --remote {source} --json", expected=1
                )
            )
            if failed[-1].get("type") != "task_failed":
                raise AcceptanceError(f"P31 download did not fail the task: {failed}")
            task_id = failed[-1]["data"]["task"]["task_id"]
            failed_call_count = len(fixture_calls(current))
            current.write_fixture()
            retried = json_documents(
                current.run(f"modelship task --task-id {task_id} --retry --json")
            )
            calls = fixture_calls(current)
            if (
                retried[-1].get("type") != "task_completed"
                or retried[-1]["data"]["task"]["source"] != source
                or {call["source"] for call in calls} != {source}
                or not any(
                    call["operation"] == "file_reused"
                    for call in calls[failed_call_count:]
                )
            ):
                raise AcceptanceError(f"P31 retry source/staging changed: {retried}")
    print(
        "PASS  P31 explicit Hub resolve/auth/download failures and source-bound retry"
    )


def test_p31_rejected_services_have_no_side_effects(
    harness: tuple[Path, Path, Path],
) -> None:
    with scenario(harness) as current:
        for source in ("modelscope", "huggingface"):
            for arguments in (
                f"push {MODEL} {source}",
                f"push {MODEL} --remote {source}",
                f"push --model-id mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV {source}",
                f"push --model-id mdl_01ARZ3NDEKTS --remote {source}",
                f"pull modelscope:{MODEL} --remote {source}",
                f"pull huggingface:{MODEL} --remote {source}",
            ):
                json_error(
                    current.run(f"modelship {arguments} --json", expected=2),
                    "INVALID_ARGUMENT",
                )
        current.run("modelship pull --help")
        current.run("modelship push --help")
        for target in (
            "gpu-b:",
            "gpu-b:bad name",
            "gpu-b:bad\u200dname",
            "host.example:Fun-ASR-Nano-2512",
            "localhost:42137/Qwen/Qwen3",
            "gpu-b/Qwen/Qwen3",
        ):
            json_error(
                current.run(f"modelship pull {shlex.quote(target)} --json", expected=2),
                "INVALID_MODEL_REF",
            )
        json_error(
            current.run(
                "modelship pull gpu-b:Fun-ASR-Nano-2512 --remote gpu-b --json",
                expected=2,
            ),
            "INVALID_ARGUMENT",
        )
        if current.home.exists() or current.call_log.exists():
            raise AcceptanceError(
                "P31 invalid services/help created daemon or auth state"
            )
        for remote in ("gpu-missing", "https://modelscope"):
            json_error(
                current.run(
                    f"modelship pull {MODEL} --remote {remote} --json", expected=1
                ),
                "REMOTE_NOT_FOUND",
            )
        json_error(
            current.run(
                "modelship pull gpu-missing:Fun-ASR-Nano-2512 --json", expected=2
            ),
            "INVALID_MODEL_REF",
        )
        tasks = json_documents(current.run("modelship task --json"))[0]
        if tasks["data"]["items"] or current.call_log.exists():
            raise AcceptanceError("P31 missing peer fell back to Hub or created a task")
    print("PASS  P31 invalid Hub push/sources and missing peers have no side effects")


def assert_p34_peer_targets(
    server: Scenario,
    client: Scenario,
    peer_id: str,
    filtered_models: dict[str, str],
    source: Path,
) -> None:
    receive_root = client.root / "p34-received"
    for name in ("Fun-ASR-Nano-2512", "语音模型-v1"):
        remote_id = filtered_models[name]
        detail = json_documents(
            server.run(f"modelship show --model-id {remote_id} --json")
        )[0]["data"]["model"]
        digest = detail["content_digest"]["value"]
        received = json_documents(
            client.run(
                f"modelship pull {shlex.quote(f'gpu-b:{name}')} "
                f"--to {shlex.quote(str(receive_root))} --json"
            )
        )
        if received[-1].get("type") != "task_completed":
            raise AcceptanceError(f"P34 single-name pull did not complete: {received}")
        task = received[-1]["data"]["task"]
        target = Path(str(task["target_path"]))
        if (
            task["model_name"] != name
            or task["source"] != "modelship"
            or task["remote_peer_id"] != peer_id
            or task["remote_model_id"] != remote_id
            or not target.is_relative_to(receive_root)
        ):
            raise AcceptanceError(f"P34 pull selected a different peer/model: {task}")
        published_inodes = {}
        for original in source.rglob("*"):
            if original.is_file():
                copied = target / original.relative_to(source)
                if not copied.is_file() or copied.read_bytes() != original.read_bytes():
                    raise AcceptanceError(f"P34 pull did not verify/copy {copied}")
                published_inodes[copied] = copied.stat().st_ino
        for arguments in (
            f"{shlex.quote(name)} --remote gpu-b",
            shlex.quote(f"{peer_id}:{name}"),
            shlex.quote(f"gpu-b:{remote_id}"),
            shlex.quote(f"gpu-b:{name}@{digest}"),
        ):
            reused = json_documents(
                client.run(
                    f"modelship pull {arguments} "
                    f"--to {shlex.quote(str(receive_root))} --json"
                )
            )
            if reused[-1].get("type") != "task_completed":
                raise AcceptanceError(f"P34 peer target did not complete: {reused}")
            repeated = reused[-1]["data"]["task"]
            if (
                repeated["model_id"] != task["model_id"]
                or repeated["remote_peer_id"] != peer_id
                or repeated["remote_model_id"] != remote_id
                or Path(repeated["target_path"]) != target
                or any(
                    path.stat().st_ino != inode
                    for path, inode in published_inodes.items()
                )
                or client.call_log.exists()
            ):
                raise AcceptanceError(
                    f"P34 target form changed identity/reuse: {reused}"
                )
    print("PASS  P34 peer single names, node/model IDs, digests, file bytes, and reuse")


def test_p25_p27_remote_auth_pull_and_push_workflow(
    harness: tuple[Path, Path, Path],
) -> None:
    with scenario(harness) as server, scenario(harness) as client:
        pulled = json_documents(server.run(f"modelship pull {MODEL} --json"))
        if pulled[-1].get("type") != "task_completed":
            raise AcceptanceError(
                f"P25 catalog fixture pull did not complete: {pulled}"
            )

        key_file = server.root / "bootstrap-key"
        key_file.write_text(f"msk_{'A' * 43}\n")
        key_file.chmod(0o600)
        started = json_documents(
            server.run(
                "modelship server start --host 127.0.0.1 --port 0 "
                f"--key-file {shlex.quote(str(key_file))} --json"
            )
        )[0]
        if started.get("type") != "server_action":
            raise AcceptanceError(f"P25 server start returned {started}")
        server_status = started["data"]["server"]
        endpoint = str(server_status["connect_endpoints"][0])
        fingerprint = str(server_status["tls_spki_sha256"])

        missing_key = client.run(
            f"modelship login {endpoint} --fingerprint {fingerprint} --json",
            expected=2,
        )
        json_error(missing_key, "INVALID_ARGUMENT")
        logged_in = json_documents(
            client.run(
                f"modelship login {endpoint} --alias gpu-b "
                f"--key-file {shlex.quote(str(key_file))} "
                f"--fingerprint {fingerprint} --json"
            )
        )[0]
        if (
            logged_in.get("type") != "login_result"
            or logged_in["data"]["peer"]["alias"] != "gpu-b"
            or logged_in["data"]["created"] is not True
        ):
            raise AcceptanceError(f"P25 login returned {logged_in}")

        peer_id = logged_in["data"]["peer"]["node_id"]
        config = json_documents(client.run("modelship config --json"))[0]
        if config["data"]["sources"] != ["modelscope", "huggingface", peer_id]:
            raise AcceptanceError(
                f"P32 login did not append a stable peer source: {config}"
            )
        if (
            "Sources: modelscope,huggingface,gpu-b"
            not in client.run("modelship config").stdout
        ):
            raise AcceptanceError("P32 config text did not show the current peer alias")

        peers = json_documents(client.run("modelship remote list --json"))[0]
        if peers.get("type") != "remote_list" or len(peers["data"]["items"]) != 1:
            raise AcceptanceError(f"P25 remote list returned {peers}")
        shown_peer = json_documents(client.run("modelship remote show gpu-b --json"))[0]
        if shown_peer.get("type") != "remote_info":
            raise AcceptanceError(f"P25 remote show returned {shown_peer}")

        catalog = json_documents(client.run("modelship list --remote gpu-b --json"))[0]
        if (
            catalog.get("type") != "model_list"
            or catalog["data"]["scope"] != "remote"
            or len(catalog["data"]["items"]) != 1
        ):
            raise AcceptanceError(f"P25 remote catalog returned {catalog}")
        model_id = str(catalog["data"]["items"][0]["model_id"])
        short_id = model_id[:16]
        shown_model = json_documents(
            client.run(f"modelship show --remote gpu-b --model-id {short_id} --json")
        )[0]
        if (
            shown_model.get("type") != "model_info"
            or shown_model["data"]["scope"] != "remote"
            or shown_model["data"]["model"]["model_id"] != model_id
        ):
            raise AcceptanceError(f"P25 remote short ID show returned {shown_model}")

        filter_source = server.create_local_model()
        filtered_models = {}
        for name in (
            short_id,
            "Remote-Exact",
            "Remote-Exact-extra",
            "mdl_7ZZZZZZZZZZZ",
            "modelscope:Qwen/Literal",
            "Fun-ASR-Nano-2512",
            "语音模型-v1",
        ):
            imported = json_documents(
                server.run(
                    f"modelship import {shlex.quote(str(filter_source))} "
                    f"--name {shlex.quote(name)} --json"
                )
            )
            filtered_models[name] = imported[-1]["data"]["task"]["model_id"]
        for selector, expected_model in (
            (f"--model-id {short_id.lower()}", model_id),
            ("--name remote-exact", filtered_models["Remote-Exact"]),
            (f"--name {short_id}", filtered_models[short_id]),
        ):
            shown = json_documents(
                client.run(f"modelship show --remote gpu-b {selector} --json")
            )[0]
            if shown["data"]["model"]["model_id"] != expected_model:
                raise AcceptanceError(
                    f"remote explicit selector changed meaning: {shown}"
                )
        for query in (short_id, "remote-exact"):
            json_error(
                client.run(f"modelship show {query} --remote gpu-b --json", expected=2),
                "TARGET_AMBIGUOUS",
            )
        for selector in ("--name exact", "--model-id mdl_7ZZZZZZZZZZZ"):
            json_error(
                client.run(
                    f"modelship show --remote gpu-b {selector} --json", expected=1
                ),
                "MODEL_NOT_FOUND",
            )

        receive_root = client.root / "remote-received"
        received = json_documents(
            client.run(
                f"modelship pull {MODEL} --remote gpu-b "
                f"--to {shlex.quote(str(receive_root))} --json",
                timeout=60,
            )
        )
        if received[-1].get("type") != "task_completed":
            raise AcceptanceError(
                f"P26 installed remote pull did not complete: {received}"
            )
        received_task = received[-1]["data"]["task"]
        target_path = Path(str(received_task["target_path"]))
        if not target_path.is_relative_to(receive_root):
            raise AcceptanceError(
                f"P26 remote pull escaped the requested storage root: {target_path}"
            )
        expected_files = {
            "config.json": b"{}",
            "weights/model.bin": b"fixture-weights",
        }
        for relative_path, expected_content in expected_files.items():
            path = target_path / relative_path
            if not path.is_file() or path.read_bytes() != expected_content:
                raise AcceptanceError(
                    f"P26 remote pull did not publish verified {relative_path}: {path}"
                )

        local_sources = json_documents(
            client.run("modelship list --from gpu-b --json")
        )[0]
        items = local_sources["data"]["items"]
        if (
            local_sources.get("type") != "model_list"
            or local_sources["data"]["scope"] != "local"
            or len(items) != 1
            or items[0]["source"] != "modelship"
            or items[0]["source_display"] != "gpu-b"
            or Path(str(items[0]["final_path"])) != target_path
            or items[0]["remote_origin"]["source"] != "modelscope"
        ):
            raise AcceptanceError(
                f"P26 installed local provenance is incorrect: {local_sources}"
            )

        local_model_id = str(items[0]["model_id"])
        local_digest = str(items[0]["content_digest"])
        local_latest_task_id = str(items[0]["latest_task_id"])
        for push_arguments in (
            f"{shlex.quote(MODEL)} gpu-b",
            f"--model-id {local_model_id} gpu-b",
            f"{shlex.quote(MODEL)} --remote gpu-b",
            f"--model-id {local_model_id} --remote gpu-b",
        ):
            pushed = json_documents(
                client.run(
                    f"modelship push {push_arguments} --json",
                    timeout=60,
                )
            )
            receipts = [
                document
                for document in pushed
                if document.get("type") == "transfer_receipt"
            ]
            if pushed[-1].get("type") != "task_completed" or len(receipts) != 1:
                raise AcceptanceError(
                    f"P27 installed push did not return one receipt and complete: {pushed}"
                )
            receipt = receipts[0]["data"]
            push_task = pushed[-1]["data"]["task"]
            if (
                receipt["local_task_id"] != push_task["task_id"]
                or receipt["content_digest"] != local_digest
            ):
                raise AcceptanceError(
                    f"P27 installed push returned an inconsistent receipt: {pushed}"
                )
            remote_model_id = str(receipt["remote_model_id"])
            remote_model = json_documents(
                server.run(f"modelship show --model-id {remote_model_id} --json")
            )[0]
            remote_detail = remote_model["data"]["model"]
            remote_digest = remote_detail.get("content_digest")
            if (
                remote_model.get("type") != "model_info"
                or remote_detail["model_id"] != remote_model_id
                or remote_detail["source"] != "modelship"
                or not isinstance(remote_digest, dict)
                or remote_digest.get("algorithm") != "sha256"
                or remote_digest.get("value") != local_digest
                or remote_detail["latest_task"]["kind"] != "receive"
                or remote_detail["latest_task"]["task_id"] != receipt["remote_task_id"]
            ):
                raise AcceptanceError(
                    f"P27 installed receive registration is inconsistent: {remote_model}"
                )
            remote_target = Path(str(remote_detail["final_path"]))
            for relative_path, expected_content in expected_files.items():
                path = remote_target / relative_path
                if not path.is_file() or path.read_bytes() != expected_content:
                    raise AcceptanceError(
                        f"P27 installed receive did not publish {relative_path}: {path}"
                    )
        for mode, run in (("plain", client.run), ("TTY", client.run_tty)):
            for command in (
                f"modelship push --model-id {local_model_id} gpu-b",
                f"modelship task --task-id {push_task['task_id']} --watch",
            ):
                observed = run(command, timeout=60)
                if (
                    observed.stdout.count("Transfer committed") != 1
                    or f"Digest: {local_digest}" not in observed.stdout
                    or observed.stderr.count("Task completed:") != 1
                    or "Failed:" in observed.stderr
                ):
                    raise AcceptanceError(
                        f"P27 {mode} push/watch omitted its receipt or completion: "
                        f"{observed.stdout!r} {observed.stderr!r}"
                    )

        for instance, kind, task_id in (
            (client, "push", push_task["task_id"]),
            (server, "receive", receipt["remote_task_id"]),
        ):
            listed = json_documents(
                instance.run(f"modelship task --kind {kind} --state all --json")
            )[0]
            matching = [
                item for item in listed["data"]["items"] if item["task_id"] == task_id
            ]
            if len(matching) != 1 or matching[0]["model_name"] != MODEL:
                raise AcceptanceError(
                    f"P27 {kind} task list omitted the persisted model name: {listed}"
                )
        local_after_push = json_documents(
            client.run("modelship list --from gpu-b --json")
        )[0]
        if (
            len(local_after_push["data"]["items"]) != 1
            or local_after_push["data"]["items"][0]["latest_task_id"]
            != local_latest_task_id
        ):
            raise AcceptanceError(
                "P27 installed push changed the source model latest acquisition"
            )

        literal = json_documents(
            client.run("modelship pull modelscope:Qwen/Literal --remote gpu-b --json")
        )
        if (
            literal[-1].get("type") != "task_completed"
            or literal[-1]["data"]["task"]["source"] != "modelship"
            or literal[-1]["data"]["task"]["model_name"] != "modelscope:Qwen/Literal"
            or client.call_log.exists()
        ):
            raise AcceptanceError(f"P31 peer literal name switched to a Hub: {literal}")

        assert_p34_peer_targets(server, client, peer_id, filtered_models, filter_source)

        aliased = json_documents(
            client.run("modelship remote alias gpu-b archive-b --json")
        )[0]
        if (
            aliased.get("type") != "remote_action"
            or aliased["data"]["peer"]["alias"] != "archive-b"
        ):
            raise AcceptanceError(f"P25 remote alias returned {aliased}")
        if (
            "Sources: modelscope,huggingface,archive-b"
            not in client.run("modelship config").stdout
        ):
            raise AcceptanceError("P32 config did not track the renamed alias")
        if (
            json_documents(client.run("modelship config --json"))[0]["data"]["sources"][
                -1
            ]
            != peer_id
        ):
            raise AcceptanceError(
                "P32 alias rename changed the configured node identity"
            )
        port = int(server_status["port"])
        updated = json_documents(
            client.run(
                "modelship remote set-url archive-b "
                f"https://localhost:{port} --fingerprint {fingerprint} --json"
            )
        )[0]
        if updated.get("type") != "remote_action":
            raise AcceptanceError(f"P25 remote set-url returned {updated}")

        logged_out = json_documents(client.run("modelship logout archive-b --json"))[0]
        if logged_out["data"]["items"][0]["result"] != "revoked":
            raise AcceptanceError(f"P25 online logout returned {logged_out}")
        if json_documents(client.run("modelship config --json"))[0]["data"][
            "sources"
        ] != ["modelscope", "huggingface"]:
            raise AcceptanceError("P32 logout did not remove the peer default source")
        repeated = json_documents(client.run("modelship logout archive-b --json"))[0]
        if repeated["data"]["items"][0]["result"] != "already_logged_out":
            raise AcceptanceError(f"P25 repeated logout returned {repeated}")

    print(
        "PASS  P25/P26/P27 installed login, catalog, verified pull, push/receive, "
        "receipt, provenance, endpoint/alias, and logout"
    )


def test_release_documents(workspace: Path) -> None:
    version_patterns = {
        "Cargo.toml": r'^version = "([0-9]+\.[0-9]+\.[0-9]+)"$',
        "python/modelship-worker/pyproject.toml": (
            r'^version = "([0-9]+\.[0-9]+\.[0-9]+)"$'
        ),
        "packaging/install.sh": r'^VERSION="([0-9]+\.[0-9]+\.[0-9]+)"$',
    }
    versions = {}
    for name, pattern in version_patterns.items():
        match = re.search(pattern, (workspace / name).read_text(), re.MULTILINE)
        if match is None:
            raise AcceptanceError(f"cannot read release version from {name}")
        versions[name] = match.group(1)
    if set(versions.values()) != {"0.4.7"}:
        raise AcceptanceError(f"P29 release versions are inconsistent: {versions}")
    for name in ("README.md", "README.en.md"):
        content = (workspace / name).read_text()
        if (
            "0.4.7" not in content
            or "--remote gpu-b" not in content
            or "modelship push" not in content
            or "TCP/TLS" not in content
            or "Docker/Compose" not in content
        ):
            raise AcceptanceError(
                f"{name} is missing V0.4.7 remote operations guidance"
            )

    documents = {
        "installation.md": (
            "0.4.7",
            "同版本重装",
            "modelship config",
            "registry-v2.db",
            "registry-v1.db",
            "--fingerprint",
            "--ca-file",
            "<storage-root>/local/<64位内容摘要>/",
            "modelship push",
            "compose.yaml",
            "MODELSHIP_HOME_DIR",
        ),
        "commands.md": (
            "--name",
            "--model-id",
            "--task-id",
            "--watch",
            "--cancel",
            "--retry",
            "--delete",
            "modelship login",
            "modelship logout",
            "modelship remote list",
            "--key-stdin",
            "list --remote",
            "list --from",
            "modelship pull NAMESPACE/REPOSITORY --remote REMOTE",
            "modelship pull REMOTE:MODEL_TARGET",
            "modelship pull gpu-19:Fun-ASR-Nano-2512",
            "modelship push MODEL_TARGET REMOTE",
            "transfer_receipt",
            "Range",
            "SHA-256",
            'schema_version == "3"',
            "REMOTE_COMMIT_UNKNOWN",
        ),
        "credentials-and-security.md": (
            "MODELSCOPE_API_TOKEN",
            "daemon-v1.sock",
            "registry-v2.db",
            "revoke-only",
            "--fingerprint",
            "--ca-file",
            "强 ETag",
            "连续 60 秒无进展",
            "export release/expiry",
            "upload",
            "commit receipt",
            "server key rotate",
            "TLS SPKI",
            "pending logout",
        ),
        "recovery.md": (
            "--retry",
            "--fresh",
            "task_recovered",
            "registry-v2.db",
            "pending logout",
            "revoke token",
            "ModelShip 远程 pull",
            "ModelShip push",
            "REMOTE_COMMIT_UNKNOWN",
            "Content-Range",
            "静止备份",
            "__shutdown-existing",
            "sqlite3",
            "sha256sum -c",
            "干净目录",
            "远程 staging",
            "TCP/TLS 透传",
        ),
        "known-limitations.md": (
            "V0.4.7",
            "Registry v2",
            "modelship remove",
            "远程 pull",
            "自动 endpoint failover",
            "100,000",
            "8 MiB",
            "receive",
            "4 TiB",
            "不提供回执压缩或清理命令",
        ),
        "release-notes-v0.4.7.md": (
            "V0.4.7",
            "modelship pull gpu-19:Fun-ASR-Nano-2512",
            "modelship push",
            "ETA",
            "--retry",
            "durable offset",
            "manifest",
            "IPC v8",
            "remote API v1",
            "output v2",
            "model_list v3",
        ),
    }
    forbidden_fragments = (
        "modelship info",
        "modelship retry",
        "modelship task info",
        "config set",
        "--detach",
        "--restart",
        "--no-input",
        "SELECTION_REQUIRED",
    )
    forbidden_patterns = (r"pull_(?!concurrency\b)", r"imp_")
    for name, required in documents.items():
        path = workspace / "docs" / name
        content = path.read_text()
        for fragment in required:
            if fragment not in content:
                raise AcceptanceError(f"{name} is missing v1 guidance: {fragment}")
        for fragment in forbidden_fragments:
            if fragment in content:
                raise AcceptanceError(f"{name} still documents legacy CLI: {fragment}")
        for pattern in forbidden_patterns:
            if re.search(pattern, content):
                raise AcceptanceError(f"{name} still documents legacy CLI: {pattern}")
    print(
        f"PASS  P7/P29 V0.4.7 version consistency and installed-user documentation "
        f"({len(documents)} files)"
    )


def main() -> int:
    arguments = parse_arguments()
    workspace = Path(__file__).resolve().parents[2]
    bin_dir = arguments.bin_dir.resolve()
    modelship = bin_dir / "modelship"
    modelshipd = bin_dir / "modelshipd"
    worker_executable = shutil.which(str(arguments.worker_python)) or str(
        arguments.worker_python
    )
    worker = Path(worker_executable).absolute()
    for executable in (modelship, modelshipd, worker):
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise AcceptanceError(f"missing executable: {executable}")
    harness = (modelship, modelshipd, worker)

    test_help_examples(harness)
    test_cwd_and_broken_pipe_contracts(harness)
    test_configured_storage_applies_to_new_submissions(harness)
    test_output_mode_matrix(harness)
    test_result_prefix_stream_styles(harness)
    test_submission_display_contexts(harness)
    test_tty_detach_handoff(harness)
    test_tty_storing_spinner(harness)
    from progress_e2e import test_p21_progress

    test_p21_progress(harness, scenario)
    from upload_progress_e2e import test_p35_upload_progress, test_p36_hub_push_cancel

    test_p35_upload_progress(harness, scenario)
    test_p36_hub_push_cancel(harness, scenario)
    test_frozen_text_and_error_contracts(harness)
    test_p13_disambiguation_and_local_time(harness)
    test_task_delete_workflows(harness)
    test_p20_short_id_entrypoints(harness)
    test_p24_foreground_cli_lifecycle(harness)
    test_p31_explicit_hub_pull(harness)
    test_p31_explicit_hub_failures(harness)
    test_p31_rejected_services_have_no_side_effects(harness)
    test_p25_p27_remote_auth_pull_and_push_workflow(harness)
    test_release_documents(workspace)
    print("PASS  P7 installed-user end-to-end gate")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

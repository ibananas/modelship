"""P35 actual push ACK progress, paged detail, wait frames, and retry through TLS."""

from __future__ import annotations

import json
import re
import shlex
import signal
import socket
import socketserver
import subprocess
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from progress_e2e import Screen, live, task_id


class SlowTunnel(socketserver.ThreadingTCPServer):
    """Opaque TLS forwarding; only test upload bytes are paced, without production flags."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, upstream: tuple[str, int]) -> None:
        self.upstream = upstream
        super().__init__(("127.0.0.1", 0), TunnelConnection)


class TunnelConnection(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        with socket.create_connection(self.server.upstream, timeout=5) as remote:
            remote.settimeout(None)

            def forward(
                source: socket.socket, target: socket.socket, slow: bool
            ) -> None:
                try:
                    while chunk := source.recv(64 * 1024):
                        if slow:
                            time.sleep(len(chunk) / (4 * 1024 * 1024))
                        target.sendall(chunk)
                except OSError:
                    pass  # A canceled upload may close either half of this test tunnel.
                finally:
                    try:
                        target.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass

            reader = threading.Thread(
                target=forward, args=(remote, self.request, False), daemon=True
            )
            reader.start()
            forward(self.request, remote, True)
            reader.join(timeout=5)


@contextmanager
def connected_pair(
    harness: tuple[Path, Path, Path],
    scenario: Any,
    *,
    paged: bool,
    hub_source: str | None = None,
):
    with scenario(harness) as client, scenario(harness) as server:
        gates = server.root / "commit-gates"
        gates.mkdir()
        server_environment = server.environment
        server.environment = lambda: {
            **server_environment(),
            "MODELSHIP_V1_TEST_TRANSFER_COMMIT_GATE": "after-decision",
            "MODELSHIP_V1_TEST_TRANSFER_FAULT_DIR": str(gates),
        }
        client_environment = client.environment
        client.environment = lambda: {
            **client_environment(),
            "MODELSHIP_V1_TEST_EXPORT_CHUNK_DELAY_MS": "20",
        }
        key = server.root / "key"
        key.write_text(f"msk_{'A' * 43}\n")
        key.chmod(0o600)
        action = json.loads(
            server.run(
                "modelship server start --host 127.0.0.1 --port 0 "
                f"--key-file {shlex.quote(str(key))} --json"
            ).stdout
        )
        info = action["data"]["server"]
        url = urlsplit(info["connect_endpoints"][0])
        with SlowTunnel((url.hostname, url.port)) as tunnel:
            thread = threading.Thread(target=tunnel.serve_forever, daemon=True)
            thread.start()
            try:
                client.run(
                    f"modelship login https://127.0.0.1:{tunnel.server_address[1]} "
                    f"--alias gpu-b --fingerprint {info['tls_spki_sha256']} "
                    f"--key-file {shlex.quote(str(key))} --json"
                )
                if hub_source is not None:
                    source = {
                        "revision": f"p36-{hub_source}",
                        "files": [
                            {
                                "relative_path": "z-upload.bin",
                                "content": "p" * (24 * 1024 * 1024),
                            }
                        ],
                    }
                    client.fixture.write_text(json.dumps({hub_source: source}))
                    acquisition = client.run(
                        f"modelship pull {hub_source}:fixture/Push@main --json"
                    )
                else:
                    model = client.create_local_model()
                    (model / "model.safetensors").unlink()
                    # Three real 8 MiB chunks. The last file is outside watch's first page.
                    with (model / "z-upload.bin").open("wb") as stream:
                        for _ in range(24):
                            stream.write(b"p" * (1024 * 1024))
                    if paged:
                        for index in range(300):
                            (model / f"a-{index:04d}.bin").write_bytes(b"")
                    acquisition = client.run(
                        f"modelship import {shlex.quote(str(model))} --name fixture/Push --json"
                    )
                detail = json.loads(acquisition.stdout.splitlines()[-1])["data"]["task"]
                yield client, server, detail["model_id"], gates
            finally:
                for gate in gates.glob("*.entered"):
                    gate.with_suffix(".release").touch()
                tunnel.shutdown()
                thread.join(timeout=5)


@contextmanager
def release_later_gates(gates: Path):
    """Later reuse commands keep their normal commit flow without holding a test gate."""
    stopped = threading.Event()

    def release() -> None:
        while not stopped.wait(0.05):
            for gate in gates.glob("*.entered"):
                gate.with_suffix(".release").touch()

    thread = threading.Thread(target=release, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stopped.set()
        thread.join(timeout=2)


class UploadObserver:
    def __init__(self, gates: Path, *, detach_at: float | None = None) -> None:
        self.gates = gates
        self.detach_at = detach_at
        self.detached = False
        self.uploads: set[str] = set()
        self.percents: list[float] = []
        self.wait_frames: set[str] = set()
        self.prepare_frames: set[str] = set()
        self.entered_at: dict[Path, float] = {}
        self.outside_page = False
        self.speed_seen = False

    def __call__(
        self,
        screen: Screen,
        stdout: bytearray,
        stderr: bytearray,
        process: subprocess.Popen,
    ) -> None:
        rows = [row.rstrip() for row in screen.rows]
        for row in rows:
            if re.match(r"uploading\s+.*\d+\.\d+%", row):
                self.uploads.add(row)
                self.percents.append(float(re.search(r"(\d+\.\d+)%", row)[1]))
                self.speed_seen |= "/s" in row and "ETA 00:" in row
            if "preparing export" in row:
                self.prepare_frames.add(row)
            if "waiting for receiver verification and commit" in row:
                self.wait_frames.add(row)
                if "%" in row or "/s" in row or "ETA" in row:
                    raise RuntimeError(f"P35 commit kept upload metrics: {row}")
            if "uploading" in row and "z-upload.bin" in row and "%" not in row:
                self.outside_page = True
        if (
            self.detach_at is not None
            and not self.detached
            and any(self.detach_at <= percent < 100 for percent in self.percents)
        ):
            process.send_signal(signal.SIGINT)
            self.detached = True
        for gate in self.gates.glob("*.entered"):
            release = gate.with_suffix(".release")
            if release.exists():
                continue
            entered = self.entered_at.setdefault(gate, time.monotonic())
            if b"Transfer committed" in stdout or b"Task completed:" in stderr:
                raise RuntimeError("P35 reported success before commit response")
            if time.monotonic() - entered >= 1.3:
                if self.detach_at is None and (
                    len(self.wait_frames) < 3
                    or not any("00:00:01" in frame for frame in self.wait_frames)
                ):
                    raise RuntimeError(
                        "P35 commit wait did not animate and time locally"
                    )
                release.touch()


def test_p35_upload_progress(harness: tuple[Path, Path, Path], scenario: Any) -> None:
    with connected_pair(harness, scenario, paged=True) as (
        client,
        server,
        model_id,
        gates,
    ):
        observer = UploadObserver(gates)
        stdout, stderr, screen = live(
            client,
            ["push", "--model-id", model_id, "--remote", "gpu-b"],
            observer=observer,
            no_color=True,
        )
        if (
            len(set(observer.percents)) < 2
            or not observer.speed_seen
            or len(observer.prepare_frames) < 3
            or not observer.outside_page
            or stdout.count("Transfer committed") != 1
            or screen.erased_sentinel
        ):
            raise RuntimeError(
                f"P35 missing actual ACK/prepare/page progress: {observer.__dict__}; {stderr}"
            )
        # Show retains its existing bounded file page and global confirmed metrics.
        selected = task_id(stderr)
        detail = json.loads(
            client.run(f"modelship show --task-id {selected} --json").stdout
        )["data"]["task"]
        if (
            len(detail["files"]) != 64
            or detail["files_page_complete"]
            or not detail["files_next_cursor"]
            or detail["progress"]["files_completed"] != 302
        ):
            raise RuntimeError("P35 lost page metadata or global confirmed counts")
        received = json.loads(server.run("modelship list --json").stdout)["data"][
            "items"
        ]
        remote = json.loads(
            server.run(
                f"modelship show --model-id {received[0]['model_id']} --json"
            ).stdout
        )["data"]["model"]
        if (Path(remote["final_path"]) / "z-upload.bin").read_bytes() != b"p" * (
            24 * 1024 * 1024
        ):
            raise RuntimeError("P35 real upload changed the payload")

        with release_later_gates(gates):
            # Fast reuse is allowed to skip intermediate frames; all public inputs share the renderer.
            for arguments in (
                ["push", "fixture/Push", "gpu-b"],
                ["push", "fixture/Push", "--remote", "gpu-b"],
                ["push", "--model-id", model_id, "gpu-b"],
                ["task", "--task-id", selected, "--watch"],
            ):
                output, _, _ = live(client, arguments, no_color=True)
                if output.count("Transfer committed") != 1:
                    raise RuntimeError(
                        "P35 reuse/watch did not produce a unique receipt"
                    )
            plain = client.run(f"modelship push --model-id {model_id} --remote gpu-b")
            if "\x1b" in plain.stderr or plain.stdout.count("Transfer committed") != 1:
                raise RuntimeError("P35 Plain reuse emitted ANSI or duplicate receipt")
            structured = client.run_tty(
                f"modelship push --model-id {model_id} --remote gpu-b --json"
            )
            documents = [json.loads(row) for row in structured.stdout.splitlines()]
            if (
                structured.stderr
                or "\x1b" in structured.stdout
                or sum(d["type"] == "transfer_receipt" for d in documents) != 1
                or documents[-1]["type"] != "task_completed"
            ):
                raise RuntimeError(
                    "P35 JSON+TTY mixed human rendering or lost terminal events"
                )

    with connected_pair(harness, scenario, paged=False) as (client, _, model_id, gates):
        background = client.run(
            f"modelship push --model-id {model_id} gpu-b --background"
        )
        selected = task_id(background.stdout)
        observer = UploadObserver(gates, detach_at=33)
        _, detached, _ = live(
            client,
            ["task", "--task-id", selected, "--watch"],
            observer=observer,
            expected_exit=130,
        )
        if "Detached; task continues." not in detached or detached.count("Task:") != 1:
            raise RuntimeError("P35 standalone watch did not detach with one identity")
        client.run(f"modelship task --task-id {selected} --cancel")
        # Normal retry keeps ACK offsets. Detach at its initial restored progress.
        retry = UploadObserver(gates, detach_at=33)
        retry_stdout, retried, _ = live(
            client,
            ["task", "--task-id", selected, "--retry"],
            observer=retry,
            expected_exit=130,
        )
        child = task_id(retried)
        if (
            not any(33 <= p < 100 for p in retry.percents)
            or "retry of" not in retry_stdout
        ):
            raise RuntimeError(
                f"P35 retry lost restored offsets or identity: {retried}"
            )
        client.run(f"modelship task --task-id {child} --cancel")
        # Fresh sends real chunks again and resets the displayed baseline.
        fresh = UploadObserver(gates)
        _, fresh_output, _ = live(
            client,
            ["task", "--task-id", child, "--retry", "--fresh"],
            observer=fresh,
        )
        if not fresh.percents or fresh.percents[0] != 0 or max(fresh.percents) < 66:
            raise RuntimeError(f"P35 fresh did not reset/upload: {fresh_output}")

    print(
        "PASS  P35 real TLS ACK progress, prepare/commit PTY frames, pagination, "
        "four push inputs, watch/detach, retry/fresh, Plain and JSON"
    )


def current_push(client: Any, selected: str) -> dict[str, Any]:
    return json.loads(client.run(f"modelship show --task-id {selected} --json").stdout)[
        "data"
    ]["task"]


def wait_push(client: Any, selected: str, predicate: Any) -> dict[str, Any]:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        task = current_push(client, selected)
        if predicate(task):
            return task
        if task["status"] in {"failed", "canceled", "completed"}:
            raise RuntimeError(
                f"P36 Hub push ended before its cancellation window: {task}"
            )
        time.sleep(0.01)
    raise RuntimeError("P36 Hub push did not reach its cancellation window")


def test_p36_hub_push_cancel(harness: tuple[Path, Path, Path], scenario: Any) -> None:
    for source in ("huggingface", "modelscope"):
        for phase in ("preparing", "uploading", "commit-pending"):
            with connected_pair(harness, scenario, paged=False, hub_source=source) as (
                client,
                server,
                model_id,
                gates,
            ):
                available = json.loads(
                    client.run(f"modelship show --model-id {model_id} --json").stdout
                )
                assert available["data"]["model"]["content_digest"] is None
                background = client.run(
                    f"modelship push --model-id {model_id} gpu-b --background"
                )
                selected = task_id(background.stdout)
                if phase == "preparing":
                    before = wait_push(
                        client, selected, lambda task: task["status"] == "resolving"
                    )
                elif phase == "uploading":
                    before = wait_push(
                        client,
                        selected,
                        lambda task: (
                            task["status"] == "uploading"
                            and 0
                            < task["progress"]["bytes_completed"]
                            < 24 * 1024 * 1024
                        ),
                    )
                    observer = UploadObserver(gates, detach_at=33)
                    _, detached, _ = live(
                        client,
                        ["task", "--task-id", selected, "--watch"],
                        observer=observer,
                        expected_exit=130,
                    )
                    assert "Detached; task continues." in detached
                    assert current_push(client, selected)["status"] == "uploading"
                else:
                    before = wait_push(
                        client,
                        selected,
                        lambda task: (
                            bool(list(gates.glob("*.entered")))
                            and task["remote_commit_status"] == "pending"
                        ),
                    )
                canceled = json.loads(
                    client.run(
                        f"modelship task --task-id {selected} --cancel --json"
                    ).stdout
                )["data"]["task"]
                assert canceled["status"] == (
                    "failed" if phase == "commit-pending" else "canceled"
                )
                if phase == "commit-pending":
                    assert canceled["error"]["code"] == "REMOTE_COMMIT_UNKNOWN"
                    for gate in gates.glob("*.entered"):
                        gate.with_suffix(".release").touch()
                    result = client.run(
                        f"modelship task --task-id {selected} --retry --json"
                    )
                    documents = [
                        json.loads(line) for line in result.stdout.splitlines()
                    ]
                    receipts = [
                        document
                        for document in documents
                        if document["type"] == "transfer_receipt"
                    ]
                    assert len(receipts) == 1
                    completed = documents[-1]["data"]["task"]
                    assert completed["status"] == "completed"
                    assert completed["operation_id"] == before["operation_id"]
                    models = json.loads(
                        server.run("modelship list --state ready --json").stdout
                    )["data"]["items"]
                    assert len(models) == 1
                else:
                    repeated = json.loads(
                        client.run(
                            f"modelship task --task-id {selected} --cancel --json"
                        ).stdout
                    )["data"]
                    assert repeated["changed"] is False
                    models = json.loads(
                        server.run("modelship list --state ready --json").stdout
                    )["data"]["items"]
                    assert models == []
                unchanged = json.loads(
                    client.run(f"modelship show --model-id {model_id} --json").stdout
                )
                assert unchanged == available
    print(
        "PASS  P36-C09 HF/MS preparing/upload/unknown-commit cancellation, repeat cancel, PTY detach and original receipt"
    )

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

REVISION = "a" * 40
MIB = 1024 * 1024
DOWNLOAD_SCRIPT = """
import json
import sys
from pathlib import Path
import huggingface_hub
from modelship_worker.adapters.huggingface import HuggingFaceAdapter
from modelship_worker.errors import AdapterError
assert huggingface_hub.__version__ == "0.36.2"
request = json.load(sys.stdin)
adapter = HuggingFaceAdapter()
try:
    resolved = adapter.resolve("Acme/Fixture", "main")
    result = adapter.download(
        "Acme/Fixture", resolved.revision, Path(request["destination"]),
        resolved.files, resume=request["resume"],
    )
except AdapterError as error:
    print(json.dumps({"status": "error", "code": error.code}))
else:
    print(json.dumps({"status": "completed", "destination": str(result)}))
"""


class LocalHub(ThreadingHTTPServer):
    def __init__(self, payloads: dict[str, bytes]) -> None:
        super().__init__(("127.0.0.1", 0), HubHandler)
        self.payloads = payloads
        self.calls: list[tuple[str, str, str | None]] = []
        self.interrupt_download = False


class HubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args: object) -> None:
        pass

    def do_HEAD(self) -> None:
        self.respond(head=True)

    def do_GET(self) -> None:
        self.respond(head=False)

    def respond(self, *, head: bool) -> None:
        server: LocalHub = self.server
        path = unquote(urlsplit(self.path).path)
        requested_range = self.headers.get("Range")
        server.calls.append((self.command, path, requested_range))
        if path.startswith("/api/models/Acme/Fixture/revision/"):
            self.respond_info(server, head=head)
            return
        prefix = f"/Acme/Fixture/resolve/{REVISION}/"
        payload = (
            server.payloads.get(path.removeprefix(prefix)) if path.startswith(prefix) else None
        )
        if payload is None:
            self.send_empty(404)
            return
        if server.interrupt_download and not head and requested_range:
            self.send_empty(403)
            return
        offset = int(requested_range.removeprefix("bytes=").split("-")[0]) if requested_range else 0
        self.send_response(206 if offset else 200)
        self.send_header("Content-Length", str(len(payload) - offset))
        self.send_header("ETag", f'"{hashlib.sha256(payload).hexdigest()}"')
        self.send_header("X-Repo-Commit", REVISION)
        self.send_header("Accept-Ranges", "bytes")
        if offset:
            self.send_header("Content-Range", f"bytes {offset}-{len(payload) - 1}/{len(payload)}")
        self.end_headers()
        if head:
            return
        if server.interrupt_download and len(payload) > 10 * MIB:
            self.wfile.write(payload[: 10 * MIB + 64 * 1024])
            self.wfile.flush()
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            return
        self.wfile.write(payload[offset:])

    def respond_info(self, server: LocalHub, *, head: bool) -> None:
        payload = json.dumps(
            {
                "id": "Acme/Fixture",
                "sha": REVISION,
                "siblings": [
                    {
                        "rfilename": path,
                        "size": len(content),
                        "blobId": hashlib.sha256(content).hexdigest(),
                        "lfs": {
                            "sha256": hashlib.sha256(content).hexdigest(),
                            "size": len(content),
                            "pointerSize": 130,
                        },
                    }
                    for path, content in server.payloads.items()
                ],
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if not head:
            self.wfile.write(payload)

    def send_empty(self, status: int) -> None:
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()


@contextmanager
def local_hub(payloads: dict[str, bytes]):
    server = LocalHub(payloads)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def download(server: LocalHub, destination: Path, *, resume: bool) -> dict:
    environment = os.environ.copy()
    environment.pop("MODELSHIP_ADAPTER_FIXTURE", None)
    environment.update(
        {
            "HF_ENDPOINT": f"http://127.0.0.1:{server.server_port}",
            "HF_HOME": str(destination.parent.parent / "sdk-home"),
            "HF_HUB_OFFLINE": "0",
            "HF_HUB_DISABLE_PROGRESS_BARS": "1",
            "NO_PROXY": "127.0.0.1,localhost",
            "no_proxy": "127.0.0.1,localhost",
        }
    )
    result = subprocess.run(
        [sys.executable, "-c", DOWNLOAD_SCRIPT],
        input=json.dumps({"destination": str(destination), "resume": resume}),
        env=environment,
        text=True,
        capture_output=True,
        timeout=45,
        check=True,
    )
    return json.loads(result.stdout)


def assert_exact_payload(destination: Path, payloads: dict[str, bytes]) -> None:
    actual = {
        path.relative_to(destination).as_posix(): path.read_bytes()
        for path in destination.rglob("*")
        if path.is_file()
    }
    assert actual == payloads
    metadata = destination.parent / ".cache/huggingface/download/weights.bin.metadata"
    assert metadata.read_text().startswith(REVISION + "\n")


def test_real_huggingface_sdk_isolates_metadata_and_preserves_cache_payload(tmp_path: Path) -> None:
    payloads = {
        "weights.bin": b"weights",
        "empty.bin": b"",
        ".cache/huggingface/.gitignore": b"real-repository-gitignore\n",
        ".cache/huggingface/download/weights.bin.metadata": b"real-repository-metadata\n",
        ".cache/unrelated": b"real-repository-cache\n",
    }
    destination = tmp_path / "operation/huggingface/snapshot"
    with local_hub(payloads) as server:
        assert download(server, destination, resume=False)["status"] == "completed"
        assert_exact_payload(destination, payloads)
        assert download(server, destination, resume=True)["status"] == "completed"
        assert_exact_payload(destination, payloads)
        assert any(path.startswith("/api/models/") for _, path, _ in server.calls)


def test_real_huggingface_sdk_failure_resume_and_fresh_keep_strict_payload(tmp_path: Path) -> None:
    payloads = {"weights.bin": bytes(range(256)) * (48 * 1024), "empty.bin": b""}
    destination = tmp_path / "operation/huggingface/snapshot"
    with local_hub(payloads) as server:
        server.interrupt_download = True
        assert download(server, destination, resume=True)["status"] == "error"
        incomplete = list((destination.parent / ".cache").rglob("*.incomplete"))
        assert any(path.stat().st_size >= 10 * MIB for path in incomplete)
        server.interrupt_download = False
        server.calls.clear()
        assert download(server, destination, resume=True)["status"] == "completed"
        assert any(
            requested_range for method, _, requested_range in server.calls if method == "GET"
        )
        assert_exact_payload(destination, payloads)
        shutil.rmtree(destination.parent)
        server.calls.clear()
        assert download(server, destination, resume=False)["status"] == "completed"
        assert not any(requested_range for _, _, requested_range in server.calls)
        assert_exact_payload(destination, payloads)

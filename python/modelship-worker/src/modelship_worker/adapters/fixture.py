from __future__ import annotations

import json
import os
import time
from pathlib import Path, PurePosixPath
from typing import Literal

from ..errors import AdapterError
from ..progress import ProgressTracker
from ..protocol import ManifestFile
from .base import (
    Resolution,
    SourceAdapter,
    invalid_files,
    validate_manifest,
)


class FixtureAdapter(SourceAdapter):
    def __init__(self, source: Literal["huggingface", "modelscope"], fixture: str) -> None:
        self.source = source
        self.fixture = json.loads(Path(fixture).read_text())[source]

    def resolve(self, repository: str, revision: str | None) -> Resolution:
        log_call(self.source, "resolve", repository, revision)
        if error := self.fixture.get("resolve_error"):
            raise fixture_error(error)
        files = []
        for raw in self.fixture.get("files", []):
            content = raw.get("content", "").encode()
            files.append(
                ManifestFile(
                    relative_path=raw["relative_path"],
                    size_bytes=len(content),
                    checksum_kind="sha256",
                    checksum_value=sha256_bytes(content),
                    source_etag=None,
                )
            )
        return Resolution(self.fixture.get("revision", "fixture-commit"), validate_manifest(files))

    def download(
        self,
        repository: str,
        revision: str,
        destination: Path,
        files: list[ManifestFile],
        *,
        resume: bool,
        progress: ProgressTracker | None = None,
    ) -> Path:
        del resume
        log_call(self.source, "download", repository, revision)
        if error := self.fixture.get("download_error"):
            raise fixture_error(error)
        if delay := self.fixture.get("download_delay_seconds"):
            time.sleep(float(delay))
        content_by_path = {
            item["relative_path"]: item.get("download_content", item.get("content", "")).encode()
            for item in self.fixture.get("files", [])
        }
        invalid = {item.relative_path for item in invalid_files(destination, files)}
        fail_after = self.fixture.get("download_error_after_files")
        file_delay = float(self.fixture.get("download_file_delay_seconds", 0))
        for index, item in enumerate(files, start=1):
            path = destination.joinpath(*PurePosixPath(item.relative_path).parts)
            if item.relative_path in invalid:
                if progress is not None:
                    progress.start(item.relative_path, total=item.size_bytes)
                path.parent.mkdir(parents=True, exist_ok=True)
                content = content_by_path[item.relative_path]
                path.write_bytes(content)
                if progress is not None:
                    progress.advance(item.relative_path, len(content))
                    progress.complete(item.relative_path)
                log_call(
                    self.source,
                    "file_written",
                    repository,
                    revision,
                    item.relative_path,
                )
            else:
                if progress is not None:
                    progress.cached(item.relative_path)
                log_call(
                    self.source,
                    "file_reused",
                    repository,
                    revision,
                    item.relative_path,
                )
            if fail_after is not None and index >= int(fail_after):
                raise fixture_error(
                    self.fixture.get(
                        "download_error_after_files_detail",
                        {
                            "code": "SERVER_ERROR",
                            "message": "fixture failed after partial download",
                            "retryable": False,
                        },
                    )
                )
            if index == 1 and (release_file := self.fixture.get("download_release_file")):
                log_call(self.source, "download_waiting", repository, revision)
                deadline = time.monotonic() + 30
                while not Path(release_file).exists():
                    if time.monotonic() >= deadline:
                        raise RuntimeError("fixture download barrier timed out")
                    time.sleep(0.01)
            if file_delay > 0:
                time.sleep(file_delay)
        return destination


def fixture_error(raw: dict[str, object]) -> AdapterError:
    action = raw.get("action")
    return AdapterError(
        code=str(raw["code"]),  # type: ignore[arg-type]
        message=str(raw.get("message", "fixture failure")),
        retryable=bool(raw.get("retryable", False)),
        action=str(action) if action is not None else None,
    )


def sha256_bytes(content: bytes) -> str:
    import hashlib

    return hashlib.sha256(content).hexdigest()


def log_call(
    source: Literal["huggingface", "modelscope"],
    operation: Literal["resolve", "download", "file_written", "file_reused", "download_waiting"],
    repository: str,
    revision: str | None,
    relative_path: str | None = None,
) -> None:
    if log_path := os.environ.get("MODELSHIP_ADAPTER_FIXTURE_LOG"):
        record = {
            "source": source,
            "operation": operation,
            "repository": repository,
            "revision": revision,
        }
        if relative_path is not None:
            record["relative_path"] = relative_path
        with Path(log_path).open("a") as stream:
            stream.write(json.dumps(record, separators=(",", ":")) + "\n")

from __future__ import annotations

import io
import json
import sys
import threading
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any, TextIO

from pydantic import ValidationError

from .adapters import get_adapter
from .errors import AdapterError, map_exception, sanitize_message
from .lifecycle import start_daemon_watchdog
from .progress import FileProgressSnapshot, ProgressSnapshot, ProgressTracker
from .protocol import (
    WORKER_PROTOCOL_VERSION,
    CompletedEvent,
    DownloadRequest,
    ErrorEvent,
    FileProgressEvent,
    ProbeCompletedEvent,
    ProbeRequest,
    ProgressEvent,
    ReadyEvent,
    ResolvedEvent,
    ResolveRequest,
    WorkerEvent,
    worker_request_adapter,
)
from .runtime import inspect_runtime


class EventEmitter:
    def __init__(self, stream: TextIO, request_id: str) -> None:
        self.stream = stream
        self.request_id = request_id
        self.sequence = 0
        self.lock = threading.Lock()

    def emit(self, event_type: type[WorkerEvent], **values: Any) -> None:
        with self.lock:
            event = event_type(
                request_id=self.request_id,
                sequence=self.sequence,
                **values,
            )
            self.stream.write(event.model_dump_json() + "\n")
            self.stream.flush()
            self.sequence += 1

    def progress(self, snapshot: ProgressSnapshot) -> None:
        self.emit(
            ProgressEvent,
            bytes_downloaded=snapshot.bytes_downloaded,
            bytes_total=snapshot.bytes_total,
            files_downloaded=snapshot.files_downloaded,
            files_total=snapshot.files_total,
            current_file=snapshot.current_file,
            speed_bytes_per_second=snapshot.speed_bytes_per_second,
            eta_seconds=snapshot.eta_seconds,
        )

    def file_progress(self, snapshot: FileProgressSnapshot) -> None:
        self.emit(
            FileProgressEvent,
            relative_path=snapshot.relative_path,
            bytes_downloaded=snapshot.bytes_downloaded,
            bytes_total=snapshot.bytes_total,
            status=snapshot.status,
            speed_bytes_per_second=snapshot.speed_bytes_per_second,
            eta_seconds=snapshot.eta_seconds,
        )


def run(stdin: TextIO, stdout: TextIO) -> int:
    request_id = "unknown"
    emitter = EventEmitter(stdout, request_id)
    try:
        line = stdin.readline()
        if not line:
            raise ValueError("worker request is empty")
        raw = json.loads(line)
        request_id = str(raw.get("request_id", "unknown"))
        emitter = EventEmitter(stdout, request_id)
        request = worker_request_adapter.validate_python(raw)
        if request.protocol_version != WORKER_PROTOCOL_VERSION:
            emitter.emit(
                ErrorEvent,
                code="PROTOCOL_VERSION_MISMATCH",
                message="unsupported worker protocol version",
                retryable=False,
            )
            return 2

        start_daemon_watchdog()
        source = getattr(request, "source", None)
        runtime = inspect_runtime(source)
        emitter.emit(ReadyEvent, runtime=runtime)
        if isinstance(request, ProbeRequest):
            emitter.emit(ProbeCompletedEvent, nonce=request.nonce)
            return 0
        if isinstance(request, ResolveRequest):
            return run_resolve(request, emitter)
        if isinstance(request, DownloadRequest):
            return run_download(request, emitter)
        raise ValueError("unsupported worker request")
    except (ValueError, json.JSONDecodeError, ValidationError) as error:
        emitter.emit(
            ErrorEvent,
            code="WORKER_PROTOCOL_ERROR",
            message=sanitize_message(str(error)),
            retryable=False,
        )
        return 2
    except Exception as error:
        mapped = map_exception(error, operation="worker")
        emit_error(emitter, mapped)
        return 4


def run_resolve(request: ResolveRequest, emitter: EventEmitter) -> int:
    try:
        adapter = get_adapter(request.source)
        repository = f"{request.namespace}/{request.repository}"
        with silence_sdk_output():
            resolution = adapter.resolve(repository, request.revision)
        emitter.emit(
            ResolvedEvent,
            revision=resolution.revision,
            files=resolution.files,
            total_bytes=resolution.total_bytes,
        )
        return 0
    except Exception as error:
        emit_error(emitter, map_exception(error, operation="resolve"))
        return 4


def run_download(request: DownloadRequest, emitter: EventEmitter) -> int:
    destination = Path(request.destination)
    tracker = ProgressTracker(destination, request.files)
    stopped = threading.Event()
    last_files: dict[str, FileProgressSnapshot] = {}
    reporter = threading.Thread(
        target=report_progress,
        args=(tracker, emitter, stopped, last_files),
        name="modelship-progress",
        daemon=True,
    )
    reporter.start()
    mapped_error: AdapterError | None = None
    try:
        adapter = get_adapter(request.source)
        repository = f"{request.namespace}/{request.repository}"
        with silence_sdk_output():
            adapter.download(
                repository,
                request.revision,
                destination,
                request.files,
                resume=request.resume,
                progress=tracker,
            )
    except Exception as error:
        tracker.fail_active()
        mapped_error = map_exception(error, operation="download")
    else:
        tracker.finalize_success()
    finally:
        stopped.set()
        reporter.join(timeout=2)

    snapshot = tracker.scan()
    emit_progress_update(emitter, snapshot, last_files)
    if mapped_error is not None:
        emit_error(emitter, mapped_error)
        return 4
    emitter.emit(
        CompletedEvent,
        destination=str(destination),
        bytes_downloaded=snapshot.bytes_downloaded,
        files_downloaded=snapshot.files_downloaded,
    )
    return 0


def report_progress(
    tracker: ProgressTracker,
    emitter: EventEmitter,
    stopped: threading.Event,
    last_files: dict[str, FileProgressSnapshot],
) -> None:
    emit_progress_update(emitter, tracker.scan(), last_files)
    while not stopped.wait(0.2):
        emit_progress_update(emitter, tracker.scan(), last_files)


def emit_progress_update(
    emitter: EventEmitter,
    snapshot: ProgressSnapshot,
    last_files: dict[str, FileProgressSnapshot],
) -> None:
    emitter.progress(snapshot)
    for file_snapshot in snapshot.changed_files:
        if last_files.get(file_snapshot.relative_path) == file_snapshot:
            continue
        emitter.file_progress(file_snapshot)
        last_files[file_snapshot.relative_path] = file_snapshot


def emit_error(emitter: EventEmitter, error: AdapterError) -> None:
    emitter.emit(
        ErrorEvent,
        code=error.code,
        message=sanitize_message(error.message),
        retryable=error.retryable,
        retry_after_seconds=error.retry_after_seconds,
        action=error.action,
    )


class silence_sdk_output:
    def __enter__(self) -> None:
        self.stdout = redirect_stdout(io.StringIO())
        self.stderr = redirect_stderr(io.StringIO())
        self.stdout.__enter__()
        self.stderr.__enter__()

    def __exit__(self, *exception: object) -> None:
        self.stderr.__exit__(*exception)
        self.stdout.__exit__(*exception)


def main() -> None:
    raise SystemExit(run(sys.stdin, sys.stdout))


if __name__ == "__main__":
    main()

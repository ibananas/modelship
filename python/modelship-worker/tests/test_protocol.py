import io
import json
from http.client import IncompleteRead as HttpIncompleteRead
from pathlib import Path

import pytest
import requests
from modelscope_hub.errors import NetworkError as ModelScopeNetworkError
from modelscope_hub.errors import RequestTimeoutError
from modelscope_hub.errors import ServerError as ModelScopeServerError
from pydantic import ValidationError
from urllib3.exceptions import IncompleteRead as Urllib3IncompleteRead
from urllib3.exceptions import MaxRetryError, ProtocolError, ResponseError

from modelship_worker.errors import map_exception, sanitize_message
from modelship_worker.main import run
from modelship_worker.protocol import (
    WORKER_PROTOCOL_VERSION,
    ManifestFile,
    worker_event_adapter,
)


def test_probe_round_trip() -> None:
    stdin = io.StringIO(
        json.dumps(
            {
                "protocol_version": WORKER_PROTOCOL_VERSION,
                "request_id": "req_phase0_python",
                "operation": "probe",
                "nonce": "nonce_phase0_python",
            }
        )
        + "\n"
    )
    stdout = io.StringIO()

    assert run(stdin, stdout) == 0
    events = [worker_event_adapter.validate_json(line) for line in stdout.getvalue().splitlines()]
    assert [event.type for event in events] == ["ready", "probe_completed"]
    assert events[0].runtime.python_version
    assert events[1].nonce == "nonce_phase0_python"


def test_unknown_operation_is_protocol_error() -> None:
    stdin = io.StringIO(
        json.dumps(
            {
                "protocol_version": WORKER_PROTOCOL_VERSION,
                "request_id": "req_bad",
                "operation": "unknown",
            }
        )
        + "\n"
    )
    stdout = io.StringIO()

    assert run(stdin, stdout) == 2
    event = worker_event_adapter.validate_json(stdout.getvalue())
    assert event.type == "error"
    assert event.code == "WORKER_PROTOCOL_ERROR"


def test_version_mismatch_is_rejected() -> None:
    stdin = io.StringIO(
        json.dumps(
            {
                "protocol_version": WORKER_PROTOCOL_VERSION - 1,
                "request_id": "req_old",
                "operation": "probe",
                "nonce": "x",
            }
        )
        + "\n"
    )
    stdout = io.StringIO()

    assert run(stdin, stdout) == 2
    event = worker_event_adapter.validate_json(stdout.getvalue())
    assert event.type == "error"
    assert event.code == "PROTOCOL_VERSION_MISMATCH"


@pytest.mark.parametrize("path", ["../secret", "/absolute", "a//b", "a/./b", "a\\b"])
def test_manifest_rejects_unsafe_paths(path: str) -> None:
    with pytest.raises(ValidationError):
        ManifestFile(
            relative_path=path,
            size_bytes=1,
            checksum_kind="none",
            checksum_value=None,
        )


def test_error_mapping_redacts_tokens(monkeypatch) -> None:
    monkeypatch.setenv("HF_TOKEN", "hf_secretcredential")
    assert "hf_secretcredential" not in sanitize_message(
        "request failed with Bearer hf_secretcredential token=hf_secretcredential"
    )
    mapped = map_exception(PermissionError(13, "hf_secretcredential"), operation="download")
    assert mapped.code == "PATH_NOT_WRITABLE"
    assert "hf_secretcredential" not in mapped.message


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.ChunkedEncodingError("chunk interrupted"),
        requests.exceptions.SSLError("TLS interrupted"),
        HttpIncompleteRead(b"partial", 10),
        Urllib3IncompleteRead(7, 10),
        ProtocolError("connection broken"),
        MaxRetryError(None, "/file", ProtocolError("connection broken")),
        requests.exceptions.RetryError(
            MaxRetryError(None, "/file", ProtocolError("connection broken"))
        ),
        ModelScopeNetworkError("connection failed"),
        RequestTimeoutError("request timed out"),
    ],
    ids=lambda error: f"{type(error).__module__}.{type(error).__name__}",
)
def test_interrupted_transfer_errors_are_retryable_network_errors(error: Exception) -> None:
    mapped = map_exception(error, operation="download")

    assert mapped.code == "NETWORK_ERROR"
    assert mapped.retryable


@pytest.mark.parametrize(
    "error",
    [
        MaxRetryError(None, "/file", ResponseError("too many server responses")),
        requests.exceptions.RetryError("retry budget exhausted"),
        ModelScopeServerError("server unavailable"),
    ],
    ids=lambda error: f"{type(error).__module__}.{type(error).__name__}",
)
def test_retry_exhaustion_and_modelscope_server_errors_remain_retryable(
    error: Exception,
) -> None:
    mapped = map_exception(error, operation="download")

    assert mapped.code == "SERVER_ERROR"
    assert mapped.retryable


def test_fixture_worker_resolve_and_download(monkeypatch, tmp_path: Path) -> None:
    fixture = tmp_path / "fixture.json"
    fixture.write_text(
        json.dumps(
            {
                "huggingface": {
                    "revision": "abc123",
                    "files": [
                        {"relative_path": "config.json", "content": "{}"},
                        {"relative_path": "weights/model.bin", "content": "payload"},
                    ],
                },
                "modelscope": {
                    "resolve_error": {
                        "code": "MODEL_NOT_FOUND",
                        "message": "not found",
                    }
                },
            }
        )
    )
    monkeypatch.setenv("MODELSHIP_ADAPTER_FIXTURE", str(fixture))
    resolve_stdout = io.StringIO()
    resolve_request = {
        "protocol_version": WORKER_PROTOCOL_VERSION,
        "request_id": "req_resolve",
        "operation": "resolve",
        "source": "huggingface",
        "namespace": "owner",
        "repository": "repo",
        "revision": None,
    }
    assert run(io.StringIO(json.dumps(resolve_request) + "\n"), resolve_stdout) == 0
    resolve_events = [
        worker_event_adapter.validate_json(line) for line in resolve_stdout.getvalue().splitlines()
    ]
    assert [event.type for event in resolve_events] == ["ready", "resolved"]
    resolved = resolve_events[-1]
    assert resolved.revision == "abc123"
    assert resolved.total_bytes == 9

    destination = tmp_path / "snapshot"
    download_stdout = io.StringIO()
    download_request = {
        "protocol_version": WORKER_PROTOCOL_VERSION,
        "request_id": "req_download",
        "operation": "download",
        "source": "huggingface",
        "namespace": "owner",
        "repository": "repo",
        "revision": resolved.revision,
        "destination": str(destination),
        "resume": True,
        "files": [file.model_dump() for file in resolved.files],
    }
    assert run(io.StringIO(json.dumps(download_request) + "\n"), download_stdout) == 0
    download_events = [
        worker_event_adapter.validate_json(line) for line in download_stdout.getvalue().splitlines()
    ]
    assert download_events[0].type == "ready"
    assert any(event.type == "progress" for event in download_events)
    file_events = [event for event in download_events if event.type == "file_progress"]
    assert {event.relative_path for event in file_events} == {
        "config.json",
        "weights/model.bin",
    }
    assert {event.relative_path: event.status for event in file_events} == {
        "config.json": "completed",
        "weights/model.bin": "completed",
    }
    assert download_events[-1].type == "completed"
    assert download_events[-1].bytes_downloaded == 9
    assert (destination / "weights/model.bin").read_bytes() == b"payload"


def test_fixture_error_is_structured(monkeypatch, tmp_path: Path) -> None:
    fixture = tmp_path / "fixture.json"
    fixture.write_text(
        json.dumps(
            {
                "modelscope": {
                    "resolve_error": {
                        "code": "MODEL_NOT_FOUND",
                        "message": "missing",
                    }
                },
                "huggingface": {},
            }
        )
    )
    monkeypatch.setenv("MODELSHIP_ADAPTER_FIXTURE", str(fixture))
    request = {
        "protocol_version": WORKER_PROTOCOL_VERSION,
        "request_id": "req_missing",
        "operation": "resolve",
        "source": "modelscope",
        "namespace": "owner",
        "repository": "repo",
        "revision": None,
    }
    stdout = io.StringIO()
    assert run(io.StringIO(json.dumps(request) + "\n"), stdout) == 4
    events = [worker_event_adapter.validate_json(line) for line in stdout.getvalue().splitlines()]
    assert [event.type for event in events] == ["ready", "error"]
    assert events[-1].code == "MODEL_NOT_FOUND"
    assert not events[-1].retryable

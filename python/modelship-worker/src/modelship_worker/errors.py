from __future__ import annotations

import errno
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Literal

WorkerErrorCode = Literal[
    "MODEL_NOT_FOUND",
    "REVISION_NOT_FOUND",
    "AUTH_REQUIRED",
    "FORBIDDEN",
    "LICENSE_REQUIRED",
    "RATE_LIMITED",
    "NETWORK_ERROR",
    "SERVER_ERROR",
    "WORKER_START_FAILED",
    "WORKER_PROTOCOL_ERROR",
    "DISK_FULL",
    "PATH_NOT_WRITABLE",
    "INTEGRITY_ERROR",
]


@dataclass(frozen=True)
class AdapterError(Exception):
    code: WorkerErrorCode
    message: str
    retryable: bool = False
    retry_after_seconds: int | None = None
    action: str | None = None

    def __str__(self) -> str:
        return self.message


_NETWORK_EXCEPTION_NAMES = {
    "ConnectError",
    "ConnectionError",
    "ConnectTimeout",
    "ProxyError",
    "ReadTimeout",
    "Timeout",
}

_NETWORK_EXCEPTION_IDENTITIES = {
    ("http.client", "IncompleteRead"),
    ("modelscope_hub.errors", "NetworkError"),
    ("modelscope_hub.errors", "RequestTimeoutError"),
    ("requests.exceptions", "ChunkedEncodingError"),
    ("requests.exceptions", "SSLError"),
    ("urllib3.exceptions", "ConnectTimeoutError"),
    ("urllib3.exceptions", "IncompleteRead"),
    ("urllib3.exceptions", "NameResolutionError"),
    ("urllib3.exceptions", "NewConnectionError"),
    ("urllib3.exceptions", "ProtocolError"),
    ("urllib3.exceptions", "ProxyError"),
    ("urllib3.exceptions", "ReadTimeoutError"),
    ("urllib3.exceptions", "SSLError"),
}

_RETRYABLE_SERVER_EXCEPTION_IDENTITIES = {
    ("modelscope_hub.errors", "ServerError"),
    ("modelscope_hub.errors", "StorageError"),
    ("requests.exceptions", "RetryError"),
    ("urllib3.exceptions", "MaxRetryError"),
    ("urllib3.exceptions", "ResponseError"),
}


def sanitize_message(message: str) -> str:
    sanitized = message
    for name, value in os.environ.items():
        if "TOKEN" in name.upper() and len(value) >= 6:
            sanitized = sanitized.replace(value, "[REDACTED]")
    sanitized = re.sub(r"(?i)bearer\s+[a-z0-9._~+/=-]+", "Bearer [REDACTED]", sanitized)
    sanitized = re.sub(r"hf_[A-Za-z0-9]{8,}", "[REDACTED]", sanitized)
    sanitized = re.sub(
        r"(?i)(access_token|token|authorization)=([^&\s]+)",
        r"\1=[REDACTED]",
        sanitized,
    )
    return " ".join(sanitized.split())[:1000]


def _exception_chain(error: BaseException) -> Iterator[BaseException]:
    pending = [error]
    seen: set[int] = set()
    while pending and len(seen) < 32:
        current = pending.pop()
        identity = id(current)
        if identity in seen:
            continue
        seen.add(identity)
        yield current

        linked: list[BaseException] = []
        if current.__cause__ is not None:
            linked.append(current.__cause__)
        elif not current.__suppress_context__ and current.__context__ is not None:
            linked.append(current.__context__)
        reason = getattr(current, "reason", None)
        if isinstance(reason, BaseException):
            linked.append(reason)
        linked.extend(item for item in current.args if isinstance(item, BaseException))
        pending.extend(reversed(linked))


def _is_network_exception(error: BaseException) -> bool:
    error_type = type(error)
    return (
        error_type.__name__ in _NETWORK_EXCEPTION_NAMES
        or (error_type.__module__, error_type.__name__) in _NETWORK_EXCEPTION_IDENTITIES
    )


def _is_retryable_server_exception(error: BaseException) -> bool:
    error_type = type(error)
    return (
        error_type.__module__,
        error_type.__name__,
    ) in _RETRYABLE_SERVER_EXCEPTION_IDENTITIES


def map_exception(error: Exception, *, operation: str) -> AdapterError:
    if isinstance(error, AdapterError):
        return AdapterError(
            code=error.code,
            message=sanitize_message(error.message),
            retryable=error.retryable,
            retry_after_seconds=error.retry_after_seconds,
            action=error.action,
        )

    if isinstance(error, OSError):
        if error.errno == errno.ENOSPC:
            return AdapterError("DISK_FULL", "download destination has no free space")
        if error.errno in {errno.EACCES, errno.EROFS, errno.EPERM}:
            return AdapterError("PATH_NOT_WRITABLE", "download destination is not writable")

    name = type(error).__name__
    message = sanitize_message(str(error))
    response = getattr(error, "response", None)
    status = getattr(response, "status_code", None)
    headers = getattr(response, "headers", {}) or {}
    retry_after = parse_retry_after(headers.get("Retry-After"))

    if status == 401:
        return AdapterError(
            "AUTH_REQUIRED",
            "source authentication is required",
            action="Set the source SDK token or log in with the official SDK.",
        )
    if name == "GatedRepoError" or "license" in message.lower() or "gated" in message.lower():
        return AdapterError(
            "LICENSE_REQUIRED",
            "source repository requires license acceptance",
            action="Accept the repository license with the source provider and retry.",
        )
    if status == 403:
        return AdapterError("FORBIDDEN", "source repository access was forbidden")
    if name in {"RevisionNotFoundError", "InvalidRevisionError"}:
        return AdapterError("REVISION_NOT_FOUND", "source revision was not found")
    if name in {"RepositoryNotFoundError", "ModelNotExist"}:
        return AdapterError("MODEL_NOT_FOUND", "model was not found in this source")
    if status == 404:
        code: WorkerErrorCode = (
            "REVISION_NOT_FOUND" if operation == "resolve_revision" else "MODEL_NOT_FOUND"
        )
        return AdapterError(code, "requested source object was not found")
    if status == 429:
        return AdapterError(
            "RATE_LIMITED",
            "source rate limit was exceeded",
            retryable=True,
            retry_after_seconds=retry_after,
        )
    if isinstance(status, int) and status >= 500:
        return AdapterError("SERVER_ERROR", "source server returned an error", retryable=True)
    chain = tuple(_exception_chain(error))
    if any(_is_network_exception(item) for item in chain):
        return AdapterError("NETWORK_ERROR", "source network request failed", retryable=True)
    if any(_is_retryable_server_exception(item) for item in chain):
        return AdapterError("SERVER_ERROR", message or name, retryable=True)
    return AdapterError("SERVER_ERROR", message or name, retryable=False)


def parse_retry_after(value: object) -> int | None:
    if value is None:
        return None
    try:
        parsed = int(str(value))
    except ValueError:
        return None
    return parsed if parsed >= 0 else None

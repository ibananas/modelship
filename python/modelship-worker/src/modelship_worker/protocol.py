from pathlib import Path, PurePosixPath
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_validator

WORKER_PROTOCOL_VERSION = 2


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class RequestBase(StrictModel):
    protocol_version: int
    request_id: str


class ProbeRequest(RequestBase):
    operation: Literal["probe"]
    nonce: str


class ResolveRequest(RequestBase):
    operation: Literal["resolve"]
    source: Literal["huggingface", "modelscope"]
    namespace: str
    repository: str
    revision: str | None = None


class DownloadRequest(RequestBase):
    operation: Literal["download"]
    source: Literal["huggingface", "modelscope"]
    namespace: str
    repository: str
    revision: str
    destination: str
    resume: bool
    files: list["ManifestFile"]

    @field_validator("destination")
    @classmethod
    def destination_is_absolute(cls, value: str) -> str:
        if not Path(value).is_absolute():
            raise ValueError("download destination must be absolute")
        return value


ChecksumKind = Literal["sha256", "md5", "none"]


class ManifestFile(StrictModel):
    relative_path: str
    size_bytes: int | None
    checksum_kind: ChecksumKind
    checksum_value: str | None = None
    source_etag: str | None = None

    @field_validator("relative_path")
    @classmethod
    def relative_path_is_safe(cls, value: str) -> str:
        path = PurePosixPath(value)
        if (
            not value
            or value.startswith("/")
            or "\\" in value
            or "//" in value
            or any(part in {"", ".", ".."} for part in path.parts)
            or str(path) != value
        ):
            raise ValueError("manifest path must be a normalized relative POSIX path")
        return value

    @model_validator(mode="after")
    def checksum_is_consistent(self) -> "ManifestFile":
        if self.size_bytes is not None and self.size_bytes < 0:
            raise ValueError("manifest size must be non-negative")
        if (self.checksum_kind == "none") != (self.checksum_value is None):
            raise ValueError("checksum kind and value are inconsistent")
        return self


class RuntimeInfo(StrictModel):
    python_version: str
    dependencies: dict[str, str]


WorkerRequest = Annotated[
    ProbeRequest | ResolveRequest | DownloadRequest,
    Field(discriminator="operation"),
]
worker_request_adapter = TypeAdapter(WorkerRequest)


class EventBase(StrictModel):
    protocol_version: int = WORKER_PROTOCOL_VERSION
    request_id: str
    sequence: int


class ReadyEvent(EventBase):
    type: Literal["ready"] = "ready"
    runtime: RuntimeInfo


class ProbeCompletedEvent(EventBase):
    type: Literal["probe_completed"] = "probe_completed"
    nonce: str


class ResolvedEvent(EventBase):
    type: Literal["resolved"] = "resolved"
    revision: str
    files: list[ManifestFile]
    total_bytes: int | None


class ProgressEvent(EventBase):
    type: Literal["progress"] = "progress"
    bytes_downloaded: int
    bytes_total: int | None
    files_downloaded: int
    files_total: int
    current_file: str | None
    speed_bytes_per_second: int | None
    eta_seconds: int | None


FileProgressStatus = Literal[
    "pending",
    "downloading",
    "cached",
    "completed",
    "retrying",
    "failed",
]


class FileProgressEvent(EventBase):
    type: Literal["file_progress"] = "file_progress"
    relative_path: str
    bytes_downloaded: int
    bytes_total: int | None
    status: FileProgressStatus
    speed_bytes_per_second: int | None
    eta_seconds: int | None

    @field_validator("relative_path")
    @classmethod
    def relative_path_is_safe(cls, value: str) -> str:
        ManifestFile.relative_path_is_safe(value)
        return value


class CompletedEvent(EventBase):
    type: Literal["completed"] = "completed"
    destination: str
    bytes_downloaded: int
    files_downloaded: int


class ErrorEvent(EventBase):
    type: Literal["error"] = "error"
    code: str
    message: str
    retryable: bool
    retry_after_seconds: int | None = None
    action: str | None = None


WorkerEvent = Annotated[
    ReadyEvent
    | ProbeCompletedEvent
    | ResolvedEvent
    | ProgressEvent
    | FileProgressEvent
    | CompletedEvent
    | ErrorEvent,
    Field(discriminator="type"),
]
worker_event_adapter = TypeAdapter(WorkerEvent)

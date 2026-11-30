from __future__ import annotations

import stat
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Literal

from .protocol import ManifestFile

FileProgressStatus = Literal[
    "pending",
    "downloading",
    "cached",
    "completed",
    "retrying",
    "failed",
]


@dataclass(frozen=True)
class FileProgressSnapshot:
    relative_path: str
    bytes_downloaded: int
    bytes_total: int | None
    status: FileProgressStatus
    speed_bytes_per_second: int | None
    eta_seconds: int | None


@dataclass(frozen=True)
class ProgressSnapshot:
    bytes_downloaded: int
    bytes_total: int | None
    files_downloaded: int
    files_total: int
    current_file: str | None
    speed_bytes_per_second: int | None
    eta_seconds: int | None
    files: tuple[FileProgressSnapshot, ...]
    changed_files: tuple[FileProgressSnapshot, ...]


@dataclass
class _FileState:
    relative_path: str
    bytes_total: int | None
    bytes_downloaded: int = 0
    status: FileProgressStatus = "pending"
    samples: deque[tuple[float, int]] = field(default_factory=deque)
    reported_by_sdk: bool = False


class ProgressTracker:
    def __init__(self, destination: Path, files: list[ManifestFile]) -> None:
        self.destination = destination
        self.order = [item.relative_path for item in files]
        self.states = {
            item.relative_path: _FileState(item.relative_path, item.size_bytes) for item in files
        }
        self.samples: deque[tuple[float, int]] = deque()
        self.dirty_files = set(self.order)
        self.last_filesystem_scan = time.monotonic()
        self.lock = threading.RLock()
        with self.lock:
            for state in self.states.values():
                size = self._regular_file_size(self._path(state.relative_path))
                if size is None:
                    continue
                state.bytes_downloaded = self._bounded_size(state, size)
                if state.bytes_total is None or size == state.bytes_total:
                    state.status = "cached"
                elif size > 0:
                    state.status = "downloading"
                self._record_file_sample(state)

    def start(
        self,
        relative_path: str,
        *,
        total: int | None = None,
        initial: int = 0,
    ) -> None:
        with self.lock:
            state = self._state(relative_path)
            if total is not None and state.bytes_total is None:
                state.bytes_total = max(0, total)
            retrying = state.reported_by_sdk and state.status in {
                "downloading",
                "retrying",
                "failed",
            }
            # SDK callbacks may report an initial value of zero even when a
            # resumable partial file was discovered during tracker setup.
            # Keep the observed baseline monotonic until the file is replaced.
            state.bytes_downloaded = self._bounded_size(
                state,
                max(state.bytes_downloaded, max(0, initial)),
            )
            state.status = "retrying" if retrying else "downloading"
            state.reported_by_sdk = True
            if retrying:
                state.samples.clear()
            self._record_file_sample(state)

    def advance(self, relative_path: str, size: int) -> None:
        if size <= 0:
            return
        with self.lock:
            state = self._state(relative_path)
            state.bytes_downloaded = self._bounded_size(
                state,
                state.bytes_downloaded + size,
            )
            if state.status != "retrying":
                state.status = "downloading"
            state.reported_by_sdk = True
            self._record_file_sample(state)

    def cached(self, relative_path: str) -> None:
        with self.lock:
            state = self._state(relative_path)
            if state.bytes_total is not None:
                state.bytes_downloaded = state.bytes_total
            state.status = "cached"
            self._record_file_sample(state)

    def complete(self, relative_path: str) -> None:
        with self.lock:
            state = self._state(relative_path)
            if state.bytes_total is not None:
                state.bytes_downloaded = state.bytes_total
            state.status = "completed"
            state.reported_by_sdk = True
            self._record_file_sample(state)

    def retrying(self, relative_path: str) -> None:
        with self.lock:
            state = self._state(relative_path)
            state.status = "retrying"
            state.reported_by_sdk = True
            self._record_file_sample(state)

    def failed(self, relative_path: str) -> None:
        with self.lock:
            state = self._state(relative_path)
            state.status = "failed"
            self._record_file_sample(state)

    def finalize_success(self) -> None:
        with self.lock:
            for state in self.states.values():
                size = self._regular_file_size(self._path(state.relative_path))
                if size is None:
                    continue
                state.bytes_downloaded = self._bounded_size(state, size)
                state.status = "completed" if state.reported_by_sdk else "cached"
                self._record_file_sample(state)

    def fail_active(self) -> None:
        with self.lock:
            for state in self.states.values():
                if state.status in {"downloading", "retrying"}:
                    state.status = "failed"
                    self._record_file_sample(state)

    def match_file(self, description: str) -> str | None:
        with self.lock:
            if description in self.states:
                return description
            suffix = description.removeprefix("(...)").removeprefix("(…)")
            suffix_matches = [path for path in self.order if path.endswith(suffix)]
            if len(suffix_matches) == 1:
                return suffix_matches[0]
            name_matches = [path for path in self.order if PurePosixPath(path).name == description]
            return name_matches[0] if len(name_matches) == 1 else None

    def scan(self) -> ProgressSnapshot:
        with self.lock:
            now = time.monotonic()
            if now - self.last_filesystem_scan >= 1.0:
                self._reconcile_unreported_files()
                self.last_filesystem_scan = now
            downloaded = sum(state.bytes_downloaded for state in self.states.values())
            self.samples.append((now, downloaded))
            self._trim_samples(self.samples, now)
            speed = self._speed(self.samples)
            known_totals = [
                state.bytes_total for state in self.states.values() if state.bytes_total is not None
            ]
            total = sum(known_totals) if len(known_totals) == len(self.states) else None
            eta = self._eta(downloaded, total, speed)
            file_snapshots = tuple(self._snapshot_file(self.states[path]) for path in self.order)
            changed_paths = self.dirty_files | {
                state.relative_path
                for state in self.states.values()
                if state.status in {"downloading", "retrying"}
            }
            changed_files = tuple(
                snapshot for snapshot in file_snapshots if snapshot.relative_path in changed_paths
            )
            self.dirty_files.clear()
            completed = sum(
                snapshot.status in {"cached", "completed"} for snapshot in file_snapshots
            )
            current = next(
                (
                    snapshot.relative_path
                    for snapshot in file_snapshots
                    if snapshot.status in {"downloading", "retrying", "failed"}
                ),
                None,
            )
            return ProgressSnapshot(
                bytes_downloaded=downloaded,
                bytes_total=total,
                files_downloaded=completed,
                files_total=len(file_snapshots),
                current_file=current,
                speed_bytes_per_second=speed,
                eta_seconds=eta,
                files=file_snapshots,
                changed_files=changed_files,
            )

    def _reconcile_unreported_files(self) -> None:
        for state in self.states.values():
            if state.reported_by_sdk or state.status in {"cached", "completed", "failed"}:
                continue
            size = self._regular_file_size(self._path(state.relative_path))
            if size is None:
                continue
            bounded = self._bounded_size(state, size)
            if bounded > state.bytes_downloaded:
                state.bytes_downloaded = bounded
                if state.status == "pending":
                    state.status = "downloading"
                self._record_file_sample(state)
            if state.bytes_total is None or size == state.bytes_total:
                state.status = "completed"
                self._record_file_sample(state)

    def _snapshot_file(self, state: _FileState) -> FileProgressSnapshot:
        now = time.monotonic()
        self._trim_samples(state.samples, now)
        speed = self._speed(state.samples)
        return FileProgressSnapshot(
            relative_path=state.relative_path,
            bytes_downloaded=state.bytes_downloaded,
            bytes_total=state.bytes_total,
            status=state.status,
            speed_bytes_per_second=speed,
            eta_seconds=self._eta(state.bytes_downloaded, state.bytes_total, speed),
        )

    def _state(self, relative_path: str) -> _FileState:
        try:
            return self.states[relative_path]
        except KeyError as error:
            raise ValueError(f"progress references unknown file: {relative_path}") from error

    def _path(self, relative_path: str) -> Path:
        return self.destination.joinpath(*PurePosixPath(relative_path).parts)

    @staticmethod
    def _regular_file_size(path: Path) -> int | None:
        try:
            metadata = path.stat(follow_symlinks=False)
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(metadata.st_mode):
            return None
        return metadata.st_size

    @staticmethod
    def _bounded_size(state: _FileState, size: int) -> int:
        return size if state.bytes_total is None else min(size, state.bytes_total)

    @staticmethod
    def _trim_samples(samples: deque[tuple[float, int]], now: float) -> None:
        while samples and samples[0][0] < now - 10:
            samples.popleft()

    @staticmethod
    def _speed(samples: deque[tuple[float, int]]) -> int | None:
        if len(samples) < 2:
            return None
        first_time, first_bytes = samples[0]
        last_time, last_bytes = samples[-1]
        elapsed = last_time - first_time
        if elapsed <= 0 or last_bytes <= first_bytes:
            return None
        return int((last_bytes - first_bytes) / elapsed)

    @staticmethod
    def _eta(downloaded: int, total: int | None, speed: int | None) -> int | None:
        if total is None or not speed or downloaded >= total:
            return None
        return max(0, (total - downloaded + speed - 1) // speed)

    def _record_file_sample(self, state: _FileState) -> None:
        now = time.monotonic()
        state.samples.append((now, state.bytes_downloaded))
        self._trim_samples(state.samples, now)
        self.dirty_files.add(state.relative_path)

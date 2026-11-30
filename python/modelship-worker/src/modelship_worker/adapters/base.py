from __future__ import annotations

import hashlib
import stat
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from ..errors import AdapterError
from ..protocol import ManifestFile

if TYPE_CHECKING:
    from ..progress import ProgressTracker


@dataclass(frozen=True)
class Resolution:
    revision: str
    files: list[ManifestFile]

    @property
    def total_bytes(self) -> int | None:
        if any(item.size_bytes is None for item in self.files):
            return None
        return sum(item.size_bytes or 0 for item in self.files)


class SourceAdapter(ABC):
    @abstractmethod
    def resolve(self, repository: str, revision: str | None) -> Resolution:
        """Resolve a mutable source revision and return its normalized manifest."""

    @abstractmethod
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
        """Download one resolved snapshot into destination."""


def validate_manifest(files: list[ManifestFile]) -> list[ManifestFile]:
    paths = [item.relative_path for item in files]
    if len(paths) != len(set(paths)):
        raise AdapterError("INTEGRITY_ERROR", "source manifest contains duplicate paths")
    return files


def invalid_files(destination: Path, files: list[ManifestFile]) -> list[ManifestFile]:
    return [item for item in files if not file_is_valid(destination, item)]


def invalid_complete_files(
    destination: Path,
    files: list[ManifestFile],
) -> list[ManifestFile]:
    """Find corrupt complete files already present before a resumed download."""
    reject_unsafe_entries(destination)
    complete = []
    for item in files:
        path = destination.joinpath(*PurePosixPath(item.relative_path).parts)
        try:
            metadata = path.stat(follow_symlinks=False)
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(metadata.st_mode):
            raise AdapterError(
                "INTEGRITY_ERROR",
                f"download contains an unsupported file: {item.relative_path}",
            )
        if item.size_bytes is None or metadata.st_size == item.size_bytes:
            complete.append(item)
    return invalid_files(destination, complete)


def incomplete_manifest_files(
    destination: Path,
    files: list[ManifestFile],
) -> list[ManifestFile]:
    """Find missing or structurally incomplete manifest files without reading content."""
    reject_unsafe_entries(destination)
    incomplete = []
    for item in files:
        path = destination.joinpath(*PurePosixPath(item.relative_path).parts)
        try:
            metadata = path.stat(follow_symlinks=False)
        except FileNotFoundError:
            incomplete.append(item)
            continue
        if not stat.S_ISREG(metadata.st_mode):
            raise AdapterError(
                "INTEGRITY_ERROR",
                f"download contains an unsupported file: {item.relative_path}",
            )
        if item.size_bytes is not None and metadata.st_size != item.size_bytes:
            incomplete.append(item)
    return incomplete


def file_is_valid(destination: Path, item: ManifestFile) -> bool:
    path = destination.joinpath(*PurePosixPath(item.relative_path).parts)
    if path.is_symlink() or not path.is_file():
        return False
    if item.size_bytes is not None and path.stat().st_size != item.size_bytes:
        return False
    if item.checksum_kind == "sha256" and sha256(path) != item.checksum_value:
        return False
    if item.checksum_kind == "md5" and md5(path) != item.checksum_value:
        return False
    return True


def reject_unsafe_entries(destination: Path) -> None:
    for root, directories, files in __import__("os").walk(destination, followlinks=False):
        root_path = Path(root)
        for name in [*directories, *files]:
            path = root_path / name
            if path.is_symlink():
                raise AdapterError(
                    "INTEGRITY_ERROR", f"download contains a symbolic link: {path.name}"
                )


def sha256(path: Path) -> str:
    return digest(path, "sha256")


def md5(path: Path) -> str:
    return digest(path, "md5")


def digest(path: Path, algorithm: str) -> str:
    checksum = hashlib.new(algorithm, usedforsecurity=False)
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            checksum.update(chunk)
    return checksum.hexdigest()

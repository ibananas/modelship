from __future__ import annotations

import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from ..errors import AdapterError, map_exception
from ..progress import ProgressTracker
from ..protocol import ManifestFile
from .base import (
    Resolution,
    SourceAdapter,
    invalid_complete_files,
    reject_unsafe_entries,
    validate_manifest,
)


class HuggingFaceAdapter(SourceAdapter):
    def resolve(self, repository: str, revision: str | None) -> Resolution:
        configure_transport()
        try:
            from huggingface_hub import HfApi

            info = HfApi().model_info(
                repository,
                revision=revision or "main",
                files_metadata=True,
            )
            files = []
            for sibling in info.siblings or []:
                lfs: Any = getattr(sibling, "lfs", None)
                checksum = lfs.get("sha256") if isinstance(lfs, dict) else None
                if lfs is not None and not isinstance(lfs, dict):
                    checksum = getattr(lfs, "sha256", None)
                files.append(
                    ManifestFile(
                        relative_path=sibling.rfilename,
                        size_bytes=sibling.size,
                        checksum_kind="sha256" if checksum else "none",
                        checksum_value=checksum,
                        source_etag=getattr(sibling, "blob_id", None),
                    )
                )
            return Resolution(info.sha, validate_manifest(files))
        except Exception as error:
            raise map_exception(error, operation="resolve") from error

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
        configure_transport()
        try:
            from huggingface_hub import hf_hub_download, snapshot_download

            destination.mkdir(parents=True, exist_ok=True)
            with isolate_huggingface_metadata(destination), track_huggingface_downloads(progress):
                for item in invalid_complete_files(destination, files):
                    hf_hub_download(
                        repo_id=repository,
                        filename=item.relative_path,
                        revision=revision,
                        local_dir=destination,
                        force_download=True,
                    )
                result = Path(
                    snapshot_download(
                        repo_id=repository,
                        revision=revision,
                        local_dir=destination,
                    )
                )
            return result
        except Exception as error:
            raise map_exception(error, operation="download") from error


def configure_transport() -> None:
    os.environ["HF_HUB_DISABLE_XET"] = "1"


@contextmanager
def isolate_huggingface_metadata(destination: Path) -> Iterator[None]:
    """Keep the pinned SDK's local_dir metadata in the enclosing source staging."""
    import huggingface_hub._local_folder as local_folder

    metadata_parent = destination.parent
    cache = metadata_parent / ".cache"
    for directory in (cache, cache / "huggingface"):
        if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
            raise AdapterError("INTEGRITY_ERROR", "SDK metadata directory is unsafe")
    reject_unsafe_entries(cache)
    original = local_folder._huggingface_dir
    target = destination.absolute()

    def metadata_directory(local_dir: Path) -> Path:
        return original(metadata_parent if local_dir.absolute() == target else local_dir)

    local_folder._huggingface_dir = metadata_directory
    try:
        yield
    finally:
        local_folder._huggingface_dir = original


class _ProgressProxy:
    def __init__(self, tracker: ProgressTracker, relative_path: str) -> None:
        self.tracker = tracker
        self.relative_path = relative_path

    def update(self, size: int | float) -> None:
        self.tracker.advance(self.relative_path, int(size))


@contextmanager
def _tracked_progress_bar(
    tracker: ProgressTracker,
    relative_path: str,
) -> Iterator[_ProgressProxy]:
    yield _ProgressProxy(tracker, relative_path)


@contextmanager
def track_huggingface_downloads(
    tracker: ProgressTracker | None,
) -> Iterator[None]:
    if tracker is None:
        yield
        return

    import huggingface_hub.file_download as file_download

    original_download = file_download._download_to_tmp_and_move
    original_progress_bar = file_download._get_progress_bar_context
    active = threading.local()

    def tracked_download(*args: Any, **kwargs: Any) -> Any:
        filename = kwargs.get("filename", args[6] if len(args) > 6 else "")
        destination = kwargs.get(
            "destination_path",
            args[1] if len(args) > 1 else None,
        )
        relative_path = tracker.match_file(str(filename))
        if relative_path is None and destination is not None:
            try:
                relative_path = Path(destination).relative_to(tracker.destination).as_posix()
            except ValueError:
                relative_path = None
        if relative_path is None:
            return original_download(*args, **kwargs)

        incomplete = Path(kwargs.get("incomplete_path", args[0] if args else destination))
        total = kwargs.get("expected_size", args[5] if len(args) > 5 else None)
        initial = incomplete.stat().st_size if incomplete.is_file() else 0
        tracker.start(relative_path, total=total, initial=initial)
        active.relative_path = relative_path
        active.progress_bars = 0
        try:
            result = original_download(*args, **kwargs)
        except Exception:
            tracker.retrying(relative_path)
            raise
        else:
            tracker.complete(relative_path)
            return result
        finally:
            active.__dict__.clear()

    def tracked_progress_bar(**kwargs: Any) -> Any:
        relative_path = getattr(active, "relative_path", None)
        if relative_path is None:
            return original_progress_bar(**kwargs)
        progress_bars = int(getattr(active, "progress_bars", 0))
        if progress_bars > 0:
            tracker.start(
                relative_path,
                total=kwargs.get("total"),
                initial=int(kwargs.get("initial", 0)),
            )
        active.progress_bars = progress_bars + 1
        return _tracked_progress_bar(tracker, relative_path)

    file_download._download_to_tmp_and_move = tracked_download
    file_download._get_progress_bar_context = tracked_progress_bar
    try:
        yield
    finally:
        file_download._get_progress_bar_context = original_progress_bar
        file_download._download_to_tmp_and_move = original_download

from __future__ import annotations

import stat
from pathlib import Path, PurePosixPath
from typing import Any

from ..errors import AdapterError, map_exception
from ..progress import ProgressTracker
from ..protocol import ManifestFile
from .base import (
    Resolution,
    SourceAdapter,
    incomplete_manifest_files,
    invalid_complete_files,
    validate_manifest,
)


class ModelScopeAdapter(SourceAdapter):
    def resolve(self, repository: str, revision: str | None) -> Resolution:
        try:
            import requests
            from modelscope_hub import HubApi
            from modelscope_hub.config import get_default_config

            config = get_default_config()
            headers = {"Authorization": f"Bearer {config.token}"} if config.token else None
            response = requests.get(
                f"{config.endpoint.rstrip('/')}/api/v1/models/{repository}/commits",
                params={"Ref": revision or "master", "PageNumber": 1, "PageSize": 1},
                headers=headers,
                timeout=30,
            )
            response.raise_for_status()
            payload = response.json()
            commits = payload.get("Data", {}).get("Commit", [])
            if payload.get("Code") != 200 or not commits:
                raise AdapterError(
                    "REVISION_NOT_FOUND" if revision else "MODEL_NOT_FOUND",
                    "ModelScope returned no matching commit",
                )
            resolved = commits[0]["Id"]
            raw_files = HubApi().list_repo_files(
                repository, "model", revision=resolved, recursive=True
            )
            files = [
                ManifestFile(
                    relative_path=item.path,
                    size_bytes=item.size,
                    checksum_kind="sha256" if item.sha256 else "none",
                    checksum_value=item.sha256,
                    source_etag=getattr(item, "blob_id", None),
                )
                for item in raw_files
                if item.type != "tree"
            ]
            return Resolution(resolved, validate_manifest(files))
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
        try:
            from modelscope_hub import HubApi, ProgressCallback

            callbacks: list[type[ProgressCallback]] | None = None
            if progress is not None:
                callbacks = [modelscope_progress_callback(ProgressCallback, progress)]

            destination.mkdir(parents=True, exist_ok=True)
            for item in invalid_complete_files(destination, files):
                destination.joinpath(*PurePosixPath(item.relative_path).parts).unlink()
            api = HubApi()
            result = Path(
                api.download_repo(
                    repository,
                    "model",
                    revision=revision,
                    local_dir=destination,
                    progress_callbacks=callbacks,
                )
            )
            repair_incomplete_downloads(
                api,
                repository,
                revision,
                destination,
                files,
                callbacks,
            )
            discard_stale_incomplete_files(destination, files)
            return result
        except Exception as error:
            raise map_exception(error, operation="download") from error


def repair_incomplete_downloads(
    api: Any,
    repository: str,
    revision: str,
    destination: Path,
    files: list[ManifestFile],
    callbacks: list[type[Any]] | None,
) -> None:
    # ModelScope Hub 0.2.0 logs per-file download errors but still returns the directory.
    for item in incomplete_manifest_files(destination, files):
        api.downloader.download_file(
            repo_id=repository,
            repo_type="model",
            file_path=item.relative_path,
            revision=revision,
            local_dir=destination,
            expected_sha256=(item.checksum_value if item.checksum_kind == "sha256" else None),
            file_size=item.size_bytes,
            progress_callbacks=callbacks,
        )

    incomplete = incomplete_manifest_files(destination, files)
    if incomplete:
        paths = ", ".join(item.relative_path for item in incomplete)
        raise AdapterError(
            "INTEGRITY_ERROR",
            f"ModelScope download did not produce complete manifest files: {paths}",
            retryable=True,
        )


def discard_stale_incomplete_files(
    destination: Path,
    files: list[ManifestFile],
) -> None:
    manifest_paths = {PurePosixPath(item.relative_path).as_posix() for item in files}
    for item in files:
        target = destination.joinpath(*PurePosixPath(item.relative_path).parts)
        incomplete = target.with_suffix(target.suffix + ".incomplete")
        relative = incomplete.relative_to(destination).as_posix()
        if relative in manifest_paths:
            continue
        try:
            metadata = incomplete.stat(follow_symlinks=False)
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(metadata.st_mode):
            raise AdapterError(
                "INTEGRITY_ERROR",
                f"download contains an unsupported file: {relative}",
            )
        incomplete.unlink()


def modelscope_progress_callback(
    base: type[Any],
    tracker: ProgressTracker,
) -> type[Any]:
    class ModelShipProgressCallback(base):
        def __init__(self, filename: str, file_size: int) -> None:
            super().__init__(filename, file_size)
            self.relative_path = tracker.match_file(filename)
            if self.relative_path is not None:
                tracker.start(
                    self.relative_path,
                    total=file_size if file_size > 0 else None,
                )

        def update(self, size: int) -> None:
            if self.relative_path is not None:
                tracker.advance(self.relative_path, size)

        def end(self) -> None:
            if self.relative_path is not None:
                tracker.complete(self.relative_path)

    return ModelShipProgressCallback

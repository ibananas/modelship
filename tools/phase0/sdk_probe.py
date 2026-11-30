import argparse
import hashlib
import json
import os
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class FileMetadata:
    path: str
    size: int | None
    sha256: str | None


@dataclass(frozen=True)
class Resolution:
    revision: str
    files: list[FileMetadata]


def configure_huggingface_transport() -> None:
    os.environ["HF_HUB_DISABLE_XET"] = "1"


def huggingface_resolve(repo: str, revision: str) -> Resolution:
    configure_huggingface_transport()
    from huggingface_hub import HfApi

    info = HfApi().model_info(repo, revision=revision, files_metadata=True)
    files = []
    for sibling in info.siblings or []:
        lfs: Any = getattr(sibling, "lfs", None)
        sha256 = None
        if isinstance(lfs, dict):
            sha256 = lfs.get("sha256")
        elif lfs is not None:
            sha256 = getattr(lfs, "sha256", None)
        files.append(FileMetadata(sibling.rfilename, sibling.size, sha256))
    return Resolution(info.sha, files)


def huggingface_download(repo: str, revision: str, destination: Path) -> Path:
    configure_huggingface_transport()
    from huggingface_hub import snapshot_download

    return Path(
        snapshot_download(repo_id=repo, revision=revision, local_dir=destination)
    )


def huggingface_repair(
    repo: str,
    revision: str,
    destination: Path,
    files: list[FileMetadata],
) -> None:
    configure_huggingface_transport()
    from huggingface_hub import hf_hub_download

    for item in files:
        hf_hub_download(
            repo_id=repo,
            filename=item.path,
            revision=revision,
            local_dir=destination,
            force_download=True,
        )


def modelscope_resolve(repo: str, revision: str) -> Resolution:
    import requests
    from modelscope_hub import HubApi
    from modelscope_hub.config import get_default_config

    api = HubApi()
    endpoint = get_default_config().endpoint.rstrip("/")
    response = requests.get(
        f"{endpoint}/api/v1/models/{repo}/commits",
        params={"Ref": revision, "PageNumber": 1, "PageSize": 1},
        timeout=30,
    )
    response.raise_for_status()
    payload = response.json()
    commits = payload.get("Data", {}).get("Commit", [])
    if payload.get("Code") != 200 or not commits:
        raise RuntimeError(f"ModelScope returned no commit for {repo}@{revision}")
    resolved = commits[0]["Id"]
    raw_files = api.list_repo_files(repo, "model", revision=resolved, recursive=True)
    files = [
        FileMetadata(item.path, item.size, item.sha256)
        for item in raw_files
        if item.type != "tree"
    ]
    return Resolution(resolved, files)


def modelscope_download(repo: str, revision: str, destination: Path) -> Path:
    from modelscope_hub import HubApi

    return Path(
        HubApi().download_repo(repo, "model", revision=revision, local_dir=destination)
    )


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def file_errors(snapshot: Path, item: FileMetadata) -> list[str]:
    errors = []
    path = snapshot.joinpath(*Path(item.path).parts)
    if not path.is_file():
        return [f"missing:{item.path}"]
    if item.size is not None and path.stat().st_size != item.size:
        errors.append(f"size:{item.path}:{path.stat().st_size}!={item.size}")
    if item.sha256 is not None and sha256(path) != item.sha256:
        errors.append(f"sha256:{item.path}")
    return errors


def invalid_files(snapshot: Path, resolution: Resolution) -> list[FileMetadata]:
    return [item for item in resolution.files if file_errors(snapshot, item)]


def verify(snapshot: Path, resolution: Resolution) -> list[str]:
    errors = []
    for item in resolution.files:
        errors.extend(file_errors(snapshot, item))
    return errors


def repair_huggingface_invalid_files(
    source: str,
    repo: str,
    resolution: Resolution,
    snapshot: Path,
) -> list[FileMetadata]:
    damaged = invalid_files(snapshot, resolution)
    if source == "huggingface" and damaged:
        huggingface_repair(repo, resolution.revision, snapshot, damaged)
    return damaged


def download_once(
    source: str, repo: str, revision: str, work_dir: Path
) -> dict[str, Any]:
    snapshot = work_dir / source / "snapshot"
    snapshot.mkdir(parents=True, exist_ok=True)
    if source == "huggingface":
        resolution = huggingface_resolve(repo, revision)
        download = huggingface_download
    else:
        resolution = modelscope_resolve(repo, revision)
        download = modelscope_download

    downloaded_path = download(repo, resolution.revision, snapshot)
    repair_huggingface_invalid_files(source, repo, resolution, snapshot)
    errors = verify(snapshot, resolution)
    if errors:
        raise RuntimeError(f"download verification failed: {errors}")
    return {
        "source": source,
        "repo": repo,
        "requested_revision": revision,
        "resolved_revision": resolution.revision,
        "file_count": len(resolution.files),
        "total_bytes": sum(item.size or 0 for item in resolution.files),
        "downloaded_path": str(downloaded_path),
    }


def run(source: str, repo: str, revision: str, work_dir: Path) -> dict[str, Any]:
    snapshot = work_dir / source / "snapshot"
    snapshot.mkdir(parents=True, exist_ok=True)
    if source == "huggingface":
        resolution = huggingface_resolve(repo, revision)
        download = huggingface_download
    else:
        resolution = modelscope_resolve(repo, revision)
        download = modelscope_download

    downloaded_path = download(repo, resolution.revision, snapshot)
    repair_huggingface_invalid_files(source, repo, resolution, snapshot)
    initial_errors = verify(snapshot, resolution)
    if initial_errors:
        raise RuntimeError(f"initial verification failed: {initial_errors}")

    candidates = [item for item in resolution.files if item.size and item.size > 1]
    if not candidates:
        raise RuntimeError("source returned no file suitable for resume probe")
    damaged = max(candidates, key=lambda item: item.size or 0)
    damaged_path = snapshot.joinpath(*Path(damaged.path).parts)
    original_size = damaged_path.stat().st_size
    unchanged_mtimes = {
        item.path: snapshot.joinpath(*Path(item.path).parts).stat().st_mtime_ns
        for item in resolution.files
        if item.path != damaged.path
        and snapshot.joinpath(*Path(item.path).parts).is_file()
    }
    with damaged_path.open("r+b") as stream:
        stream.truncate(original_size // 2)

    download(repo, resolution.revision, snapshot)
    repaired_files = repair_huggingface_invalid_files(
        source,
        repo,
        resolution,
        snapshot,
    )
    resumed_errors = verify(snapshot, resolution)
    if resumed_errors:
        raise RuntimeError(f"resume verification failed: {resumed_errors}")
    reused_files = sum(
        snapshot.joinpath(*Path(path).parts).stat().st_mtime_ns == before
        for path, before in unchanged_mtimes.items()
    )

    return {
        "source": source,
        "repo": repo,
        "requested_revision": revision,
        "resolved_revision": resolution.revision,
        "file_count": len(resolution.files),
        "total_bytes": sum(item.size or 0 for item in resolution.files),
        "downloaded_path": str(downloaded_path),
        "resume_probe": {
            "damaged_file": damaged.path,
            "original_size": original_size,
            "restored": damaged_path.stat().st_size == original_size,
            "unchanged_files_reused": reused_files,
            "force_repaired_files": [item.path for item in repaired_files]
            if source == "huggingface"
            else [],
        },
        "manifest": [asdict(item) for item in resolution.files],
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--source", choices=("huggingface", "modelscope"), required=True
    )
    parser.add_argument("--repo", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--download-once", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    if args.download_once:
        result = download_once(
            args.source, args.repo, args.revision, args.work_dir.resolve()
        )
    else:
        result = run(args.source, args.repo, args.revision, args.work_dir.resolve())
    print(json.dumps(result, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()

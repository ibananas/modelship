import argparse
import hashlib
import json
import os
from pathlib import Path
from typing import Any


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def copy_prefix(source: Path, destination: Path, size: int) -> None:
    remaining = size
    with source.open("rb") as reader, destination.open("wb") as writer:
        while remaining:
            chunk = reader.read(min(1024 * 1024, remaining))
            if not chunk:
                raise RuntimeError("source file ended before the requested prefix")
            writer.write(chunk)
            remaining -= len(chunk)


def lfs_sha256(sibling: Any) -> str | None:
    lfs = getattr(sibling, "lfs", None)
    if isinstance(lfs, dict):
        return lfs.get("sha256")
    if lfs is not None:
        return getattr(lfs, "sha256", None)
    return None


def run(
    repo: str, revision: str, seed_snapshot: Path, work_dir: Path
) -> dict[str, Any]:
    os.environ["HF_HUB_DISABLE_XET"] = "1"

    from huggingface_hub import HfApi, file_download, hf_hub_download
    from huggingface_hub._local_folder import get_local_download_paths

    info = HfApi().model_info(repo, revision=revision, files_metadata=True)
    candidates = [
        sibling
        for sibling in info.siblings or []
        if sibling.size and sibling.size > 1 and lfs_sha256(sibling)
    ]
    if not candidates:
        raise RuntimeError("repository has no LFS file suitable for the resume probe")
    selected = max(candidates, key=lambda sibling: sibling.size or 0)
    expected_sha256 = lfs_sha256(selected)
    if expected_sha256 is None:
        raise RuntimeError("selected file has no LFS SHA-256")

    seed = seed_snapshot.joinpath(*Path(selected.rfilename).parts)
    if not seed.is_file():
        raise RuntimeError(f"verified seed file is missing: {seed}")
    if seed.stat().st_size != selected.size or sha256(seed) != expected_sha256:
        raise RuntimeError("seed file failed size or SHA-256 verification")

    destination = work_dir / "snapshot"
    paths = get_local_download_paths(destination, selected.rfilename)
    incomplete = paths.incomplete_path(expected_sha256)
    incomplete.parent.mkdir(parents=True, exist_ok=True)
    resume_size = selected.size // 2
    copy_prefix(seed, incomplete, resume_size)

    observed_resume_sizes = []
    original_http_get = file_download.http_get

    def capture_http_get(*args, **kwargs):
        observed_resume_sizes.append(kwargs.get("resume_size", 0))
        return original_http_get(*args, **kwargs)

    file_download.http_get = capture_http_get
    try:
        downloaded = Path(
            hf_hub_download(
                repo_id=repo,
                filename=selected.rfilename,
                revision=info.sha,
                local_dir=destination,
            )
        )
    finally:
        file_download.http_get = original_http_get

    if resume_size not in observed_resume_sizes:
        raise RuntimeError(
            f"SDK did not resume at {resume_size}; observed {observed_resume_sizes}"
        )
    if (
        downloaded.stat().st_size != selected.size
        or sha256(downloaded) != expected_sha256
    ):
        raise RuntimeError("resumed file failed size or SHA-256 verification")

    return {
        "repo": repo,
        "requested_revision": revision,
        "resolved_revision": info.sha,
        "file": selected.rfilename,
        "file_size": selected.size,
        "resume_size": resume_size,
        "observed_resume_sizes": observed_resume_sizes,
        "sha256": expected_sha256,
        "verified": True,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--seed-snapshot", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    result = run(
        args.repo,
        args.revision,
        args.seed_snapshot.resolve(),
        args.work_dir.resolve(),
    )
    print(json.dumps(result, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()

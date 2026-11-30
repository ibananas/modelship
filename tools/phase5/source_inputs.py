#!/usr/bin/env python3
"""Check delivery inputs and export an explicit, independently verifiable candidate."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path, PurePosixPath
from typing import Any

DOCUMENT_INPUTS = "packaging/document-inputs.txt"
CANDIDATE_MANIFEST = "SOURCE_CANDIDATE.json"
PRIVATE_COMPONENTS = {
    ".git",
    ".agents",
    ".codex",
    ".venv",
    "node_modules",
    "target",
    "dist",
}


class InputError(RuntimeError):
    """A candidate lacks a declared input or cannot prove where its bytes came from."""


def relative_input(raw: str) -> str:
    path = PurePosixPath(raw)
    if (
        not raw
        or path.is_absolute()
        or raw != path.as_posix()
        or ".." in path.parts
        or any(character in raw for character in ("\\", "\0", "\r", "\n"))
        or any(
            part in PRIVATE_COMPONENTS or part.startswith(".env") for part in path.parts
        )
    ):
        raise InputError(f"unsafe source input: {raw!r}")
    return raw


def regular_input(root: Path, relative: str) -> Path:
    path = root
    for part in PurePosixPath(relative_input(relative)).parts:
        path = path / part
        if path.is_symlink():
            raise InputError(f"source input contains a symlink: {relative}")
    if not path.is_file():
        raise InputError(
            f"required source input is missing or not a regular file: {relative}"
        )
    return path


def required_documents(root: Path) -> list[str]:
    manifest = regular_input(root, DOCUMENT_INPUTS)
    paths = [
        relative_input(line.strip())
        for line in manifest.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    if not paths or len(paths) != len(set(paths)):
        raise InputError(
            "document-inputs.txt must contain a non-empty unique input list"
        )
    current_contracts: dict[tuple[str, str], str] = {}
    for path in paths:
        if not path.startswith("docs/"):
            raise InputError(f"documentation input must be inside docs/: {path}")
        if path.startswith("docs/contracts/") and (
            versioned := re.fullmatch(
                r"(.+)-v\d+((?:\.[^.]+)+)", PurePosixPath(path).name
            )
        ):
            family = (versioned[1], versioned[2])
            if previous := current_contracts.get(family):
                raise InputError(
                    f"multiple versions of one current contract: {previous}, {path}; "
                    "migrate coverage and retire the replaced input"
                )
            current_contracts[family] = path
    return paths


def git_output(root: Path, *arguments: str) -> bytes:
    result = subprocess.run(
        ["git", "-C", str(root), *arguments], check=False, capture_output=True
    )
    if result.returncode:
        raise InputError(
            f"cannot read candidate Git inputs: {result.stderr.decode().strip()}"
        )
    return result.stdout


def git_inputs(root: Path) -> set[str]:
    top_level = Path(git_output(root, "rev-parse", "--show-toplevel").decode().strip())
    if top_level.resolve() != root:
        raise InputError("source directory must be the Git worktree root")
    return {
        relative_input(path)
        for path in git_output(root, "ls-files", "--cached", "-z").decode().split("\0")
        if path
    }


def file_digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def verify_candidate(root: Path) -> None:
    manifest = json.loads(
        regular_input(root, CANDIDATE_MANIFEST).read_text(encoding="utf-8")
    )
    if not isinstance(manifest, dict) or manifest.get("format_version") != 1:
        raise InputError("unsupported source candidate manifest version")
    entries = manifest.get("files")
    if not isinstance(entries, list) or not entries:
        raise InputError("source candidate manifest has no file records")
    recorded: set[str] = set()
    for entry in entries:
        if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
            raise InputError("invalid source candidate file record")
        relative = relative_input(entry["path"])
        if relative in recorded or relative == CANDIDATE_MANIFEST:
            raise InputError(
                f"duplicate or self-referencing candidate input: {relative}"
            )
        recorded.add(relative)
        path = regular_input(root, relative)
        if file_digest(path) != entry.get("sha256"):
            raise InputError(f"source candidate bytes changed: {relative}")
        if stat.S_IMODE(path.stat().st_mode) != entry.get("mode"):
            raise InputError(f"source candidate permissions changed: {relative}")
    required = set(required_documents(root)) | {DOCUMENT_INPUTS}
    if missing := required - recorded:
        raise InputError(f"candidate manifest omits required inputs: {sorted(missing)}")


def check_inputs(root: Path, *, require_git: bool = False) -> int:
    paths = required_documents(root)
    for relative in paths:
        regular_input(root, relative)
    if require_git:
        tracked = git_inputs(root)
        if missing := (set(paths) | {DOCUMENT_INPUTS}) - tracked:
            raise InputError(
                f"required inputs are not tracked by Git: {sorted(missing)}"
            )
    if (root / CANDIDATE_MANIFEST).exists() or (root / CANDIDATE_MANIFEST).is_symlink():
        verify_candidate(root)
    return len(paths)


def export_candidate(
    root: Path, destination: Path, extra_inputs: list[str]
) -> dict[str, Any]:
    if destination.exists() or destination.is_symlink():
        raise InputError("candidate destination must not already exist")
    if destination.is_relative_to(root):
        raise InputError("candidate destination must be outside the source directory")
    tracked = git_inputs(root)
    declared = set(required_documents(root)) | {DOCUMENT_INPUTS}
    declared.update(relative_input(path) for path in extra_inputs)
    selected = tracked | declared
    if CANDIDATE_MANIFEST in selected:
        raise InputError("generated source candidate manifest cannot be a source input")
    # Validate the complete selection before creating any output. Unlisted untracked
    # files, ignored documents, credentials, and caches are never copied as fallbacks.
    sources = {path: regular_input(root, path) for path in sorted(selected)}
    head = git_output(root, "rev-parse", "HEAD").decode().strip()
    entries = []
    destination.mkdir(parents=True)
    try:
        for relative, source in sources.items():
            target = destination / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
            mode = 0o755 if source.stat().st_mode & stat.S_IXUSR else 0o644
            target.chmod(mode)
            digest = file_digest(target)
            if digest != file_digest(source):
                raise InputError(f"source changed during candidate export: {relative}")
            entries.append(
                {
                    "path": relative,
                    "sha256": digest,
                    "mode": mode,
                    "origin": "tracked-worktree"
                    if relative in tracked
                    else "declared-addition",
                }
            )
        if git_output(root, "rev-parse", "HEAD").decode().strip() != head:
            raise InputError("Git HEAD changed during candidate export")
        if git_inputs(root) != tracked:
            raise InputError("Git input selection changed during candidate export")
        for entry in entries:
            source = regular_input(root, entry["path"])
            source_mode = 0o755 if source.stat().st_mode & stat.S_IXUSR else 0o644
            if file_digest(source) != entry["sha256"] or source_mode != entry["mode"]:
                raise InputError(
                    f"source changed during candidate export: {entry['path']}"
                )
        manifest = {
            "format_version": 1,
            "base_head": head,
            "declared_inputs": sorted(declared),
            "files": entries,
        }
        (destination / CANDIDATE_MANIFEST).write_text(
            json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
        check_inputs(destination)
    except BaseException:
        shutil.rmtree(destination)
        raise
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source-dir", type=Path, default=Path(__file__).resolve().parents[2]
    )
    actions = parser.add_subparsers(dest="action", required=True)
    check = actions.add_parser("check", help="verify required documentation inputs")
    check.add_argument("--require-git", action="store_true")
    export = actions.add_parser(
        "export", help="export tracked files plus declared additions"
    )
    export.add_argument("--destination", type=Path, required=True)
    export.add_argument("--extra-input", action="append", default=[])
    arguments = parser.parse_args()
    try:
        root = arguments.source_dir.resolve(strict=True)
        if arguments.action == "check":
            count = check_inputs(root, require_git=arguments.require_git)
            print(f"PASS  {count} required documentation inputs")
        else:
            if arguments.destination.exists() or arguments.destination.is_symlink():
                raise InputError("candidate destination must not already exist")
            destination = arguments.destination.resolve()
            manifest = export_candidate(root, destination, arguments.extra_input)
            print(f"PASS  explicit source candidate: {len(manifest['files'])} files")
            print(f"candidate_dir={destination}")
            print(
                f"candidate_manifest_sha256={file_digest(destination / CANDIDATE_MANIFEST)}"
            )
    except (InputError, OSError, UnicodeError, ValueError) as error:
        print(f"source inputs: {error}", file=sys.stderr)
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

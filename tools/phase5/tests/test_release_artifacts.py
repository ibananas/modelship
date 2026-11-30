from __future__ import annotations

import importlib
import os
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPOSITORY_ROOT / "tools/phase5"))
build_release = importlib.import_module("build_release")
audit = importlib.import_module("audit")
VERSION = build_release.workspace_version(REPOSITORY_ROOT)


def write_checksums(root: Path, relative_paths: list[Path], destination: Path) -> None:
    records = [
        f"{build_release.sha256(root / path)}  {path.as_posix()}\n"
        for path in relative_paths
    ]
    destination.write_text("".join(records), encoding="utf-8")


def test_archive_is_reproducible_across_umasks_and_staging_cache(
    tmp_path: Path,
) -> None:
    archives = []
    for mask in (0o022, 0o077):
        previous = os.umask(mask)
        try:
            package = tmp_path / str(mask) / "modelship-fixture"
            for directory in ("bin", "runtime/python/bin", "docs", "worker"):
                (package / directory).mkdir(parents=True, exist_ok=True)
            for name in (
                "install.sh",
                "uninstall.sh",
                "bin/modelship",
                "bin/modelshipd",
                "runtime/python/bin/python3.10",
            ):
                path = package / name
                path.write_text("#!/bin/sh\nprintf 'executable\\n'\n")
                path.chmod(0o700 if mask == 0o077 else 0o755)
            (package / "runtime/python/bin/python3").symlink_to("python3.10")
            (package / "docs-link").symlink_to("docs", target_is_directory=True)
            (package / "docs/manual.md").write_text("same content\n")
            (package / "worker/module.py").write_text("pass\n")
            build_release.write_manifest(package)
            cached = tmp_path / f"cache-{mask}" / package.name
            build_release.cache_package_staging(package, cached)
            assert build_release.cache_manifest_is_valid(cached)
            warm = tmp_path / f"warm-{mask}" / package.name
            shutil.copytree(cached, warm, symlinks=True)
            for state, tree in (("cold", package), ("warm", warm)):
                archive = tmp_path / f"{mask}-{state}.tar.gz"
                build_release.create_archive(tree, archive)
                archives.append(archive.read_bytes())
                with tarfile.open(archive) as bundle:
                    members = {
                        Path(m.name).relative_to(tree.name).as_posix(): m
                        for m in bundle
                    }
                    assert members["runtime/python/bin/python3"].issym()
                    assert members["runtime/python/bin/python3"].mode == 0o777
                    assert members["docs-link"].issym()
                    assert members["docs-link"].mode == 0o777
                    assert members["docs/manual.md"].mode == 0o644
                    assert members["worker/module.py"].mode == 0o644
                    assert all(m.mode == 0o755 for m in members.values() if m.isdir())
                    for name in (
                        "install.sh",
                        "uninstall.sh",
                        "bin/modelship",
                        "bin/modelshipd",
                        "runtime/python/bin/python3.10",
                    ):
                        assert members[name].mode == 0o755
                    output = tmp_path / f"extracted-{mask}-{state}"
                    bundle.extractall(output)
                for name in (
                    "install.sh",
                    "bin/modelship",
                    "bin/modelshipd",
                    "runtime/python/bin/python3",
                ):
                    result = subprocess.run(
                        [str(output / tree.name / name)],
                        check=True,
                        capture_output=True,
                    )
                    assert result.stdout == b"executable\n"
                subprocess.run(
                    ["sha256sum", "-c", "MANIFEST.sha256"],
                    cwd=output / tree.name,
                    check=True,
                    capture_output=True,
                )
        finally:
            os.umask(previous)
    assert all(value == archives[0] for value in archives)


def test_document_inputs_are_complete_and_packaged_from_the_clean_source(
    tmp_path: Path,
) -> None:
    paths = [
        REPOSITORY_ROOT / line
        for line in (REPOSITORY_ROOT / "packaging/document-inputs.txt")
        .read_text()
        .splitlines()
        if line and not line.startswith("#")
    ]
    assert len(paths) == len(set(paths))
    assert all(path.is_file() for path in paths)
    audit.scan_secrets(paths)
    build_release.copy_release_documents(REPOSITORY_ROOT, tmp_path)
    assert len(list((tmp_path / "docs").iterdir())) == 6
    for path in (tmp_path / "docs").iterdir():
        assert path.read_bytes() == (REPOSITORY_ROOT / "docs" / path.name).read_bytes()
    subprocess.run(
        [
            sys.executable,
            str(REPOSITORY_ROOT / "tools/contracts/check_cli_contract.py"),
        ],
        check=True,
        capture_output=True,
        text=True,
    )


def test_current_document_gate_runs_without_historical_docs(tmp_path: Path) -> None:
    for relative in (
        "Cargo.toml",
        "python/modelship-worker/pyproject.toml",
        "packaging/install.sh",
        "README.md",
        "README.en.md",
    ):
        destination = tmp_path / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPOSITORY_ROOT / relative, destination)
    build_release.copy_release_documents(REPOSITORY_ROOT, tmp_path)
    version = build_release.workspace_version(REPOSITORY_ROOT)
    current_notes = f"release-notes-v{version}.md"
    assert sorted(
        path.name for path in (tmp_path / "docs").glob("release-notes-*")
    ) == [current_notes]
    command = [
        sys.executable,
        "-c",
        (
            "from pathlib import Path; import sys; "
            "from e2e import test_release_documents; "
            "test_release_documents(Path(sys.argv[1]))"
        ),
        str(tmp_path),
    ]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(REPOSITORY_ROOT / "tools/phase7")
    subprocess.run(command, env=environment, check=True, capture_output=True, text=True)
    (tmp_path / "docs" / current_notes).unlink()
    rejected = subprocess.run(
        command, env=environment, check=False, capture_output=True, text=True
    )
    assert rejected.returncode != 0
    assert current_notes in rejected.stderr


@pytest.mark.parametrize("architecture", ["x86_64", "aarch64"])
@pytest.mark.parametrize("version", [VERSION, "9.8.7"])
def test_ci_artifact_uses_cargo_version_and_rejects_missing_or_wrong_archive(
    tmp_path: Path, architecture: str, version: str
) -> None:
    script = tmp_path / "packaging/ci-artifact.sh"
    script.parent.mkdir()
    shutil.copy2(REPOSITORY_ROOT / "packaging/ci-artifact.sh", script)
    (tmp_path / "Cargo.toml").write_text(
        f'[workspace.package]\nversion = "{version}"\n'
    )
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "SHA256SUMS").write_text("old checksums\n")
    command = [str(script), architecture]
    missing = subprocess.run(command, check=False, text=True, capture_output=True)
    assert missing.returncode == 4
    name = f"modelship-{version}-linux-{architecture}"
    archive = dist / f"{name}.tar.gz"
    archive.write_bytes(b"accepted archive")
    write_checksums(dist, [Path(archive.name)], dist / "SHA256SUMS")
    result = subprocess.run(command, check=True, text=True, capture_output=True)
    assert result.stdout.splitlines() == [f"name={name}", f"archive=dist/{name}.tar.gz"]
    archive.write_bytes(b"corruption")
    assert subprocess.run(command, check=False, capture_output=True).returncode != 0
    workflow = (REPOSITORY_ROOT / ".github/workflows/ci.yml").read_text()
    assert f"./packaging/ci-artifact.sh {architecture}" in workflow
    assert workflow.count("${{ steps.artifact.outputs.name }}") == 2
    assert workflow.count("${{ steps.artifact.outputs.archive }}") == 2
    assert workflow.count("if-no-files-found: error") == 2

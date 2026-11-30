#!/usr/bin/env python3
"""Build a deterministic native Linux ModelShip release archive."""

from __future__ import annotations

import argparse
import email.parser
import gzip
import hashlib
import json
import os
import platform as host_platform
import re
import shutil
import struct
import subprocess
import tarfile
import tempfile
import urllib.error
import urllib.request
import zipfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from audit import dependency_inventory, render_licenses, scan_secrets


class ReleaseError(RuntimeError):
    """Raised when release inputs or outputs are invalid."""


@dataclass(frozen=True)
class ReleasePlatform:
    rust_target: str
    archive_arch: str
    elf_machine: int


@dataclass(frozen=True)
class PythonRuntimeArtifact:
    version: str
    filename: str
    url: str
    sha256: str


SUPPORTED_RELEASE_PLATFORMS = {
    "x86_64-unknown-linux-gnu": ReleasePlatform(
        rust_target="x86_64-unknown-linux-gnu",
        archive_arch="x86_64",
        elf_machine=62,
    ),
    "aarch64-unknown-linux-gnu": ReleasePlatform(
        rust_target="aarch64-unknown-linux-gnu",
        archive_arch="aarch64",
        elf_machine=183,
    ),
}
PYTHON_RUNTIME_RELEASE = "20260807"
PYTHON_RUNTIME_VERSION = "3.10.20"
PYTHON_RUNTIME_ARTIFACTS = {
    "x86_64-unknown-linux-gnu": PythonRuntimeArtifact(
        version=PYTHON_RUNTIME_VERSION,
        filename=(
            "cpython-3.10.20+20260807-x86_64-unknown-linux-gnu-"
            "install_only_stripped.tar.gz"
        ),
        url=(
            "https://github.com/astral-sh/python-build-standalone/releases/download/"
            "20260807/cpython-3.10.20%2B20260807-x86_64-unknown-linux-gnu-"
            "install_only_stripped.tar.gz"
        ),
        sha256="213ad831a580c186804f91c41cd6712f8ac8cd765ad7a517161c09606a48b588",
    ),
    "aarch64-unknown-linux-gnu": PythonRuntimeArtifact(
        version=PYTHON_RUNTIME_VERSION,
        filename=(
            "cpython-3.10.20+20260807-aarch64-unknown-linux-gnu-"
            "install_only_stripped.tar.gz"
        ),
        url=(
            "https://github.com/astral-sh/python-build-standalone/releases/download/"
            "20260807/cpython-3.10.20%2B20260807-aarch64-unknown-linux-gnu-"
            "install_only_stripped.tar.gz"
        ),
        sha256="4cc783fdd8c1bdf247bfc0cd5aaa457b51d881f4a7d433f3f674544f9add402c",
    ),
}
MACHINE_TARGETS = {
    "amd64": "x86_64-unknown-linux-gnu",
    "arm64": "aarch64-unknown-linux-gnu",
    "aarch64": "aarch64-unknown-linux-gnu",
    "x86_64": "x86_64-unknown-linux-gnu",
}
GLIBC_VERSION = re.compile(rb"GLIBC_(\d+)\.(\d+)")


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/release"))
    parser.add_argument("--output-dir", type=Path, default=Path("dist"))
    parser.add_argument(
        "--python-runtime-archive",
        type=Path,
        help=(
            "pre-downloaded pinned python-build-standalone archive; by default the "
            "verified archive is downloaded into --runtime-cache-dir"
        ),
    )
    parser.add_argument(
        "--runtime-cache-dir",
        type=Path,
        default=Path("build/python-runtime-cache"),
    )
    parser.add_argument(
        "--build-cache-dir",
        type=Path,
        help="writable cache for deterministic package staging and probe results",
    )
    parser.add_argument(
        "--cache-key",
        help="source input digest used to namespace reusable build artifacts",
    )
    parser.add_argument(
        "--python-index-url",
        default="https://pypi.org/simple",
        help="package index used only while constructing the bundled wheelhouse",
    )
    parser.add_argument(
        "--target",
        choices=["auto", *SUPPORTED_RELEASE_PLATFORMS],
        default="auto",
        help="native Rust target to package (default: detect the Linux build host)",
    )
    return parser.parse_args()


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def workspace_input_digest(workspace: Path) -> str:
    """Hash source inputs when the builder did not provide its manifest digest."""
    ignored = {
        ".git",
        ".modelship",
        ".modelship-dev",
        ".pytest_cache",
        ".ruff_cache",
        "__pycache__",
        "build",
        "dist",
        "target",
        "venv",
    }
    digest = hashlib.sha256()
    for path in sorted(workspace.rglob("*")):
        if not path.is_file() or any(
            part in ignored for part in path.relative_to(workspace).parts
        ):
            continue
        relative = path.relative_to(workspace).as_posix().encode()
        digest.update(relative)
        digest.update(b"\0")
        digest.update(bytes.fromhex(sha256(path)))
    return digest.hexdigest()


def package_cache_key(
    source_key: str,
    runtime_artifact: PythonRuntimeArtifact,
    runtime_archive: Path,
    release_platform: ReleasePlatform,
    binaries: tuple[Path, ...],
    python_index_url: str,
) -> str:
    digest = hashlib.sha256()
    for value in (
        source_key,
        release_platform.rust_target,
        release_platform.archive_arch,
        runtime_artifact.sha256,
        sha256(runtime_archive),
        python_index_url,
    ):
        digest.update(value.encode())
        digest.update(b"\0")
    for binary in binaries:
        digest.update(binary.name.encode())
        digest.update(b"\0")
        digest.update(bytes.fromhex(sha256(binary)))
    return digest.hexdigest()


def cache_manifest_is_valid(package_root: Path) -> bool:
    manifest = package_root / "MANIFEST.sha256"
    if not package_root.is_dir() or not manifest.is_file():
        return False
    try:
        root = package_root.resolve()
        listed: set[str] = set()
        for line in manifest.read_text().splitlines():
            checksum, separator, relative = line.partition("  ")
            relative_path = PurePosixPath(relative)
            path = package_root.joinpath(*relative_path.parts)
            if (
                not separator
                or not re.fullmatch(r"[0-9a-f]{64}", checksum)
                or not relative
                or relative == "MANIFEST.sha256"
                or relative in listed
                or relative_path.is_absolute()
                or ".." in relative_path.parts
                or not path.resolve(strict=False).is_relative_to(root)
                or not path.is_file()
                or sha256(path) != checksum
            ):
                return False
            listed.add(relative)
        actual = {
            path.relative_to(package_root).as_posix()
            for path in package_root.rglob("*")
            if path.is_file() and path != manifest
        }
        if actual != listed:
            return False
    except (OSError, ValueError):
        return False
    return True


def cache_package_staging(package_root: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(f".{destination.name}.{os.getpid()}.part")
    shutil.rmtree(temporary, ignore_errors=True)
    shutil.copytree(package_root, temporary, symlinks=True)
    try:
        os.replace(temporary, destination)
    except FileExistsError:
        shutil.rmtree(temporary, ignore_errors=True)


def cache_probe_key(wheelhouse: Path, lock: Path, runtime_identity: str) -> str:
    digest = hashlib.sha256()
    digest.update(runtime_identity.encode())
    digest.update(b"\0")
    digest.update(bytes.fromhex(sha256(lock)))
    for wheel in sorted(wheelhouse.glob("*.whl")):
        digest.update(wheel.name.encode())
        digest.update(b"\0")
        digest.update(bytes.fromhex(sha256(wheel)))
    return digest.hexdigest()


def cached_probe_is_valid(path: Path, key: str) -> bool:
    try:
        value = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError):
        return False
    return value == {"format_version": 1, "status": "PASS", "probe_key": key}


def download_runtime(url: str, destination: Path) -> None:
    temporary = destination.with_name(f".{destination.name}.{os.getpid()}.part")
    request = urllib.request.Request(
        url, headers={"User-Agent": "ModelShip-release/0.1"}
    )
    try:
        with (
            urllib.request.urlopen(request, timeout=60) as response,
            temporary.open("wb") as output,
        ):
            total = int(response.headers.get("Content-Length", "0"))
            downloaded = 0
            while chunk := response.read(1024 * 1024):
                output.write(chunk)
                downloaded += len(chunk)
                if total:
                    percent = downloaded * 100 // total
                    print(
                        f"\rDownloading Python runtime: {percent:3d}% "
                        f"({downloaded / 1024 / 1024:.1f} MiB)",
                        end="",
                        flush=True,
                    )
        print()
        os.replace(temporary, destination)
    except (OSError, urllib.error.URLError) as error:
        temporary.unlink(missing_ok=True)
        raise ReleaseError(f"cannot download pinned Python runtime: {error}") from error


def resolve_runtime_archive(
    artifact: PythonRuntimeArtifact,
    configured_archive: Path | None,
    cache_dir: Path,
) -> Path:
    if configured_archive is not None:
        archive = configured_archive.resolve()
        if not archive.is_file():
            raise ReleaseError(f"Python runtime archive is missing: {archive}")
    else:
        cache_dir.mkdir(parents=True, exist_ok=True)
        archive = cache_dir / artifact.filename
        if archive.is_file() and sha256(archive) != artifact.sha256:
            archive.unlink()
        if not archive.is_file():
            print(f"Fetching pinned Python {artifact.version} runtime")
            download_runtime(artifact.url, archive)
    actual = sha256(archive)
    if actual != artifact.sha256:
        raise ReleaseError(
            f"Python runtime checksum mismatch: {archive}: {actual}, "
            f"expected {artifact.sha256}"
        )
    return archive


def normalized_archive_parts(path: PurePosixPath) -> tuple[str, ...]:
    parts: list[str] = []
    if path.is_absolute():
        raise ReleaseError(f"unsafe Python runtime archive path: {path}")
    for part in path.parts:
        if part in {"", "."}:
            continue
        if part == "..":
            if not parts:
                raise ReleaseError(f"unsafe Python runtime archive path: {path}")
            parts.pop()
        else:
            parts.append(part)
    return tuple(parts)


def extract_runtime_archive(archive: Path, destination: Path) -> Path:
    try:
        with tarfile.open(archive, "r:gz") as bundle:
            members = bundle.getmembers()
            for member in members:
                parts = normalized_archive_parts(PurePosixPath(member.name))
                if not parts or parts[0] != "python":
                    raise ReleaseError(
                        f"Python runtime archive has an unexpected member: {member.name}"
                    )
                if not (member.isfile() or member.isdir() or member.issym()):
                    raise ReleaseError(
                        f"Python runtime archive has an unsupported member: {member.name}"
                    )
                if member.issym():
                    target = PurePosixPath(member.name).parent / member.linkname
                    target_parts = normalized_archive_parts(target)
                    if not target_parts or target_parts[0] != "python":
                        raise ReleaseError(
                            f"Python runtime archive symlink escapes its root: {member.name}"
                        )
            bundle.extractall(destination)
    except (OSError, tarfile.TarError) as error:
        raise ReleaseError(
            f"cannot extract Python runtime archive: {archive}: {error}"
        ) from error
    runtime = destination / "python"
    if not runtime.is_dir():
        raise ReleaseError("Python runtime archive does not contain python/")
    return runtime


def workspace_version(workspace: Path) -> str:
    document = (workspace / "Cargo.toml").read_text()
    match = re.search(r'^version = "([0-9]+\.[0-9]+\.[0-9]+)"$', document, re.MULTILINE)
    if not match:
        raise ReleaseError("cannot read workspace version from Cargo.toml")
    return match.group(1)


def resolve_release_platform(
    requested: str,
    *,
    system: str | None = None,
    machine: str | None = None,
) -> ReleasePlatform:
    system = system or host_platform.system()
    machine = (machine or host_platform.machine()).lower()
    if system != "Linux":
        raise ReleaseError(f"release archives must be built on Linux, not {system}")
    native_target = MACHINE_TARGETS.get(machine)
    if native_target is None:
        raise ReleaseError(f"unsupported Linux build architecture: {machine}")
    target = native_target if requested == "auto" else requested
    if target != native_target:
        raise ReleaseError(
            f"release target {target} does not match native build target {native_target}; "
            "release packaging requires a native build so its binaries can be validated"
        )
    return SUPPORTED_RELEASE_PLATFORMS[target]


def elf_machine_from_header(header: bytes, description: str) -> int:
    if len(header) < 20 or header[:4] != b"\x7fELF":
        raise ReleaseError(f"release binary is not an ELF executable: {description}")
    if header[4] != 2 or header[5] not in {1, 2}:
        raise ReleaseError(
            f"release binary must be a 64-bit ELF executable: {description}"
        )
    byte_order = "<" if header[5] == 1 else ">"
    return int(struct.unpack(f"{byte_order}H", header[18:20])[0])


def elf_machine(path: Path) -> int:
    with path.open("rb") as stream:
        return elf_machine_from_header(stream.read(20), str(path))


def runtime_elf_files(runtime: Path) -> tuple[Path, ...]:
    paths = []
    for path in sorted(runtime.rglob("*")):
        if path.is_symlink() or not path.is_file():
            continue
        with path.open("rb") as stream:
            if stream.read(4) == b"\x7fELF":
                paths.append(path)
    return tuple(paths)


def validate_python_runtime(
    runtime: Path,
    artifact: PythonRuntimeArtifact,
    release_platform: ReleasePlatform,
) -> tuple[Path, ...]:
    python = runtime / "bin/python3"
    if not python.is_file() or not os.access(python, os.X_OK):
        raise ReleaseError(f"bundled Python executable is missing: {python}")
    probe = (
        "import json, platform, sys; import pip; "
        "print(json.dumps({'version': platform.python_version(), "
        "'machine': platform.machine().lower(), 'prefix': sys.prefix, "
        "'pip': pip.__version__}))"
    )
    try:
        result = subprocess.run(
            [str(python), "-I", "-B", "-c", probe],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        metadata = json.loads(result.stdout)
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        raise ReleaseError(f"cannot execute bundled Python runtime: {error}") from error
    except (json.JSONDecodeError, TypeError) as error:
        raise ReleaseError(
            "bundled Python runtime returned invalid metadata"
        ) from error
    if metadata.get("version") != artifact.version:
        raise ReleaseError(
            f"bundled Python version mismatch: {metadata.get('version')}, "
            f"expected {artifact.version}"
        )
    runtime_machine = MACHINE_TARGETS.get(str(metadata.get("machine", "")))
    if runtime_machine != release_platform.rust_target:
        raise ReleaseError(
            f"bundled Python architecture mismatch: {metadata.get('machine')}, "
            f"expected {release_platform.archive_arch}"
        )
    try:
        prefix_matches = Path(str(metadata["prefix"])).samefile(runtime)
    except (KeyError, OSError):
        prefix_matches = False
    if not prefix_matches:
        raise ReleaseError(
            f"bundled Python runtime is not relocatable from {runtime}: "
            f"sys.prefix={metadata.get('prefix')}"
        )
    elf_files = runtime_elf_files(runtime)
    if not elf_files:
        raise ReleaseError("bundled Python runtime contains no ELF files")
    for path in elf_files:
        actual_machine = elf_machine(path)
        if actual_machine != release_platform.elf_machine:
            raise ReleaseError(
                f"Python runtime architecture mismatch: {path}: "
                f"ELF machine {actual_machine}, expected {release_platform.elf_machine}"
            )
    return elf_files


def minimum_glibc_version(
    paths: tuple[Path, ...],
    additional_versions: set[tuple[int, int]] | None = None,
) -> str:
    versions = {
        (int(major), int(minor))
        for path in paths
        for major, minor in GLIBC_VERSION.findall(path.read_bytes())
    }
    versions.update(additional_versions or set())
    if not versions:
        raise ReleaseError("release binaries do not declare a GLIBC symbol version")
    major, minor = max(versions)
    return f"{major}.{minor}"


def write_platform_metadata(
    package_root: Path,
    release_platform: ReleasePlatform,
    elf_files: tuple[Path, ...],
    additional_glibc_versions: set[tuple[int, int]] | None = None,
) -> None:
    glibc_min = minimum_glibc_version(elf_files, additional_glibc_versions)
    content = (
        "format_version=1\n"
        "os=linux\n"
        f"arch={release_platform.archive_arch}\n"
        "libc=glibc\n"
        f"glibc_min={glibc_min}\n"
        f"rust_target={release_platform.rust_target}\n"
    )
    (package_root / "PLATFORM").write_text(content)


def canonical_package_name(value: str) -> str:
    return re.sub(r"[-_.]+", "-", value).lower()


def locked_requirements(lock: Path) -> dict[str, str]:
    requirements: dict[str, str] = {}
    for raw_line in lock.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        name, separator, version = line.partition("==")
        if not separator or not name or not version:
            raise ReleaseError(
                f"runtime lock must use exact name==version pins: {line}"
            )
        canonical = canonical_package_name(name)
        if canonical in requirements:
            raise ReleaseError(f"duplicate runtime requirement: {name}")
        requirements[canonical] = version
    if not requirements:
        raise ReleaseError(f"runtime lock is empty: {lock}")
    return requirements


def wheel_metadata(path: Path) -> tuple[str, str]:
    try:
        with zipfile.ZipFile(path) as wheel:
            metadata_files = [
                name
                for name in wheel.namelist()
                if len(PurePosixPath(name).parts) == 2
                and PurePosixPath(name).parts[0].endswith(".dist-info")
                and PurePosixPath(name).parts[1] == "METADATA"
            ]
            if len(metadata_files) != 1:
                raise ReleaseError(
                    f"wheel must contain exactly one METADATA file: {path.name}"
                )
            document = email.parser.BytesParser().parsebytes(
                wheel.read(metadata_files[0])
            )
    except (OSError, zipfile.BadZipFile, KeyError) as error:
        raise ReleaseError(f"cannot inspect wheel: {path}: {error}") from error
    name = document.get("Name")
    version = document.get("Version")
    if not name or not version:
        raise ReleaseError(f"wheel metadata is missing name or version: {path.name}")
    return canonical_package_name(name), version


def validate_wheelhouse(
    wheelhouse: Path,
    lock: Path,
    worker_version: str,
) -> Path:
    expected = locked_requirements(lock)
    expected["modelship-worker"] = worker_version
    discovered: dict[str, tuple[str, Path]] = {}
    for wheel in sorted(wheelhouse.glob("*.whl")):
        name, version = wheel_metadata(wheel)
        if name in discovered:
            raise ReleaseError(f"wheelhouse contains duplicate package: {name}")
        discovered[name] = (version, wheel)
    missing = sorted(set(expected) - set(discovered))
    unexpected = sorted(set(discovered) - set(expected))
    mismatched = sorted(
        name
        for name in set(expected) & set(discovered)
        if discovered[name][0] != expected[name]
    )
    if missing or unexpected or mismatched:
        raise ReleaseError(
            "wheelhouse does not exactly match the runtime lock: "
            f"missing={missing}, unexpected={unexpected}, version_mismatch={mismatched}"
        )
    return discovered["modelship-worker"][1]


def validate_wheel_elf_architectures(
    wheelhouse: Path,
    release_platform: ReleasePlatform,
) -> set[tuple[int, int]]:
    glibc_versions: set[tuple[int, int]] = set()
    for wheel_path in sorted(wheelhouse.glob("*.whl")):
        try:
            with zipfile.ZipFile(wheel_path) as wheel:
                for member in wheel.infolist():
                    if member.is_dir():
                        continue
                    with wheel.open(member) as stream:
                        header = stream.read(20)
                        if header[:4] != b"\x7fELF":
                            continue
                        actual_machine = elf_machine_from_header(
                            header,
                            f"{wheel_path.name}:{member.filename}",
                        )
                        if actual_machine != release_platform.elf_machine:
                            raise ReleaseError(
                                f"wheel architecture mismatch: {wheel_path.name}:"
                                f"{member.filename}: ELF machine {actual_machine}, "
                                f"expected {release_platform.elf_machine}"
                            )
                        content = header + stream.read()
                        glibc_versions.update(
                            (int(major), int(minor))
                            for major, minor in GLIBC_VERSION.findall(content)
                        )
        except (OSError, zipfile.BadZipFile) as error:
            raise ReleaseError(
                f"cannot inspect wheel ELF files: {wheel_path}"
            ) from error
    return glibc_versions


def run_packaging_command(
    command: list[str],
    cwd: Path,
    *,
    environment: dict[str, str] | None = None,
) -> None:
    try:
        result = subprocess.run(
            command,
            cwd=cwd,
            env=environment,
            check=False,
            timeout=600,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ReleaseError(
            f"release packaging command failed: {command}: {error}"
        ) from error
    if result.returncode != 0:
        raise ReleaseError(
            f"release packaging command returned {result.returncode}: {command}"
        )


def build_wheelhouse(
    workspace: Path,
    package_root: Path,
    runtime_python: Path,
    python_index_url: str,
    release_platform: ReleasePlatform,
    *,
    build_cache_dir: Path | None = None,
    cache_key: str | None = None,
) -> set[tuple[int, int]]:
    wheelhouse = package_root / "wheelhouse"
    wheelhouse.mkdir()
    lock = package_root / "worker/requirements-runtime.lock"
    run_packaging_command(
        [
            str(runtime_python),
            "-I",
            "-B",
            "-m",
            "pip",
            "--isolated",
            "download",
            "--disable-pip-version-check",
            "--no-input",
            "--only-binary=:all:",
            "--index-url",
            python_index_url,
            "--dest",
            str(wheelhouse),
            "--requirement",
            str(lock),
        ],
        workspace,
    )
    build_environment = os.environ.copy()
    build_environment.update(
        {
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONHASHSEED": "0",
            "SOURCE_DATE_EPOCH": "315532800",
        }
    )
    worker_cache_dir = (
        build_cache_dir / "worker-wheels" / (cache_key or "uncached")
        if build_cache_dir is not None
        else None
    )
    cached_worker = None
    if worker_cache_dir is not None:
        candidates = sorted(worker_cache_dir.glob("*.whl"))
        if len(candidates) == 1:
            try:
                name, version = wheel_metadata(candidates[0])
                if name == "modelship-worker" and version == workspace_version(
                    workspace
                ):
                    cached_worker = candidates[0]
            except ReleaseError:
                pass
    if cached_worker is not None:
        shutil.copy2(cached_worker, wheelhouse / cached_worker.name)
        print(f"Reusing cached worker wheel: {cached_worker.name}")
    else:
        with tempfile.TemporaryDirectory(prefix="modelship-worker-wheel-") as directory:
            worker_source = Path(directory) / "worker"
            shutil.copytree(package_root / "worker", worker_source, symlinks=True)
            run_packaging_command(
                [
                    str(runtime_python),
                    "-I",
                    "-B",
                    "-m",
                    "pip",
                    "--isolated",
                    "wheel",
                    "--disable-pip-version-check",
                    "--no-input",
                    "--no-index",
                    "--only-binary=:all:",
                    "--find-links",
                    str(wheelhouse),
                    "--no-deps",
                    "--wheel-dir",
                    str(wheelhouse),
                    str(worker_source),
                ],
                workspace,
                environment=build_environment,
            )
    worker_wheel = validate_wheelhouse(
        wheelhouse,
        lock,
        workspace_version(workspace),
    )
    if cached_worker is None and worker_cache_dir is not None:
        worker_cache_dir.mkdir(parents=True, exist_ok=True)
        cached_worker = worker_cache_dir / worker_wheel.name
        temporary = cached_worker.with_name(f".{cached_worker.name}.{os.getpid()}.part")
        shutil.copy2(worker_wheel, temporary)
        os.replace(temporary, cached_worker)
    with tempfile.TemporaryDirectory(prefix="modelship-wheelhouse-probe-") as directory:
        target = Path(directory) / "site-packages"
        probe_key = cache_probe_key(
            wheelhouse,
            lock,
            f"{release_platform.rust_target}:{sha256(runtime_python)}",
        )
        probe_cache = (
            build_cache_dir / "pip-probes" / f"{probe_key}.json"
            if build_cache_dir is not None
            else None
        )
        if probe_cache is not None and cached_probe_is_valid(probe_cache, probe_key):
            print(f"Reusing cached pip probe: {probe_key}")
        else:
            run_packaging_command(
                [
                    str(runtime_python),
                    "-I",
                    "-B",
                    "-m",
                    "pip",
                    "--isolated",
                    "install",
                    "--disable-pip-version-check",
                    "--no-input",
                    "--no-index",
                    "--only-binary=:all:",
                    "--find-links",
                    str(wheelhouse),
                    "--target",
                    str(target),
                    "--requirement",
                    str(lock),
                    str(worker_wheel),
                ],
                workspace,
            )
            probe = (
                "import sys; sys.path.insert(0, sys.argv[1]); "
                "from modelship_worker import WORKER_PROTOCOL_VERSION; "
                "assert WORKER_PROTOCOL_VERSION == 2"
            )
            run_packaging_command(
                [str(runtime_python), "-I", "-B", "-c", probe, str(target)],
                workspace,
            )
            if probe_cache is not None:
                probe_cache.parent.mkdir(parents=True, exist_ok=True)
                temporary = probe_cache.with_name(
                    f".{probe_cache.name}.{os.getpid()}.part"
                )
                temporary.write_text(
                    json.dumps(
                        {"format_version": 1, "status": "PASS", "probe_key": probe_key}
                    )
                    + "\n"
                )
                os.replace(temporary, probe_cache)
    return validate_wheel_elf_architectures(wheelhouse, release_platform)


def copy_release_tree(
    workspace: Path,
    package_root: Path,
    bin_dir: Path,
    python_runtime: Path,
    runtime_artifact: PythonRuntimeArtifact,
    python_index_url: str,
    release_platform: ReleasePlatform,
    *,
    build_cache_dir: Path | None = None,
    cache_key: str | None = None,
) -> None:
    (package_root / "bin").mkdir(parents=True)
    binaries = tuple(bin_dir / name for name in ("modelship", "modelshipd"))
    for name, source in zip(("modelship", "modelshipd"), binaries, strict=True):
        if not source.is_file() or not os.access(source, os.X_OK):
            raise ReleaseError(f"release binary is missing or not executable: {source}")
        actual_machine = elf_machine(source)
        if actual_machine != release_platform.elf_machine:
            raise ReleaseError(
                f"binary architecture mismatch: {source}: ELF machine {actual_machine}, "
                f"expected {release_platform.elf_machine} for {release_platform.rust_target}"
            )
        try:
            output = subprocess.run(
                [str(source), "--version"], capture_output=True, text=True, check=True
            )
        except (OSError, subprocess.CalledProcessError) as error:
            raise ReleaseError(
                f"cannot execute release binary: {source}: {error}"
            ) from error
        if workspace_version(workspace) not in output.stdout:
            raise ReleaseError(
                f"binary version mismatch: {source}: {output.stdout.strip()}"
            )
        shutil.copy2(source, package_root / "bin" / name)

    packaged_runtime = package_root / "runtime/python"
    shutil.copytree(python_runtime, packaged_runtime, symlinks=True)
    runtime_elfs = validate_python_runtime(
        packaged_runtime,
        runtime_artifact,
        release_platform,
    )
    runtime_metadata = (
        "format_version=1\n"
        "implementation=cpython\n"
        f"python_version={runtime_artifact.version}\n"
        f"standalone_release={PYTHON_RUNTIME_RELEASE}\n"
        f"source_url={runtime_artifact.url}\n"
        f"archive_sha256={runtime_artifact.sha256}\n"
    )
    (package_root / "runtime/PYTHON_RUNTIME").write_text(runtime_metadata)
    shutil.copytree(
        workspace / "python/modelship-worker",
        package_root / "worker",
        ignore=shutil.ignore_patterns(
            "__pycache__",
            ".pytest_cache",
            ".ruff_cache",
            "*.pyc",
            "*.egg-info",
            "requirements.lock",
            "tests",
        ),
    )
    wheel_glibc_versions = build_wheelhouse(
        workspace,
        package_root,
        packaged_runtime / "bin/python3",
        python_index_url,
        release_platform,
        build_cache_dir=build_cache_dir,
        cache_key=cache_key,
    )
    write_platform_metadata(
        package_root,
        release_platform,
        (*binaries, *runtime_elfs),
        wheel_glibc_versions,
    )
    for name in ("install.sh", "uninstall.sh"):
        target = package_root / name
        shutil.copy2(workspace / "packaging" / name, target)
        target.chmod(0o755)
    for name in ("README.md", "README.en.md", "LICENSE"):
        shutil.copy2(workspace / name, package_root / name)

    copy_release_documents(workspace, package_root)

    dependencies = dependency_inventory(
        workspace,
        None,
        workspace / "python/modelship-worker/requirements-runtime.lock",
        rust_target=release_platform.rust_target,
        python_wheelhouse=package_root / "wheelhouse",
    )
    (package_root / "THIRD_PARTY_LICENSES.md").write_text(render_licenses(dependencies))
    scan_secrets(
        [
            package_root / "install.sh",
            package_root / "uninstall.sh",
            package_root / "worker",
            package_root / "docs",
            package_root / "README.md",
            package_root / "README.en.md",
            package_root / "PLATFORM",
            package_root / "runtime/PYTHON_RUNTIME",
            package_root / "THIRD_PARTY_LICENSES.md",
        ]
    )
    write_manifest(package_root)


def copy_release_documents(workspace: Path, package_root: Path) -> None:
    documents = (
        "installation.md",
        "commands.md",
        "credentials-and-security.md",
        "recovery.md",
        "known-limitations.md",
        f"release-notes-v{workspace_version(workspace)}.md",
    )
    (package_root / "docs").mkdir()
    for name in documents:
        source = workspace / "docs" / name
        if not source.is_file():
            raise ReleaseError(f"release document is missing: {source}")
        shutil.copy2(source, package_root / "docs" / name)


def write_manifest(package_root: Path) -> None:
    lines = []
    for path in sorted(item for item in package_root.rglob("*") if item.is_file()):
        relative = path.relative_to(package_root)
        if relative == Path("MANIFEST.sha256"):
            continue
        lines.append(f"{sha256(path)}  {relative.as_posix()}")
    (package_root / "MANIFEST.sha256").write_text("\n".join(lines) + "\n")


def create_archive(package_root: Path, archive: Path) -> None:
    with (
        archive.open("wb") as raw,
        gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as compressed,
        tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as bundle,
    ):
        for path in [package_root, *sorted(package_root.rglob("*"))]:
            relative = path.relative_to(package_root.parent)
            info = bundle.gettarinfo(str(path), arcname=relative.as_posix())
            info.uid = 0
            info.gid = 0
            info.uname = "root"
            info.gname = "root"
            info.mtime = 0
            if info.issym():
                info.mode = 0o777
            elif info.isdir() or info.mode & 0o111:
                info.mode = 0o755
            else:
                info.mode = 0o644
            if info.isfile():
                with path.open("rb") as stream:
                    bundle.addfile(info, stream)
            else:
                bundle.addfile(info)


def main() -> int:
    arguments = parse_arguments()
    release_platform = resolve_release_platform(arguments.target)
    workspace = Path(__file__).resolve().parents[2]
    version = workspace_version(workspace)
    output_dir = arguments.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    package_name = f"modelship-{version}-linux-{release_platform.archive_arch}"
    archive = output_dir / f"{package_name}.tar.gz"
    runtime_artifact = PYTHON_RUNTIME_ARTIFACTS[release_platform.rust_target]
    runtime_archive = resolve_runtime_archive(
        runtime_artifact,
        arguments.python_runtime_archive,
        arguments.runtime_cache_dir.resolve(),
    )

    source_key = arguments.cache_key or workspace_input_digest(workspace)
    if not re.fullmatch(r"[0-9a-f]{64}", source_key):
        raise ReleaseError(f"cache key must be a SHA-256 digest: {source_key}")
    binaries = tuple(
        arguments.bin_dir.resolve() / name for name in ("modelship", "modelshipd")
    )
    cache_key = package_cache_key(
        source_key,
        runtime_artifact,
        runtime_archive,
        release_platform,
        binaries,
        arguments.python_index_url,
    )
    build_cache_dir = (
        arguments.build_cache_dir.resolve()
        if arguments.build_cache_dir is not None
        else None
    )

    with tempfile.TemporaryDirectory(prefix="modelship-release-") as directory:
        temporary_root = Path(directory)
        package_root = temporary_root / package_name
        cached_package = (
            build_cache_dir / "package-staging" / cache_key / package_name
            if build_cache_dir is not None
            else None
        )
        if cached_package is not None and cache_manifest_is_valid(cached_package):
            shutil.copytree(cached_package, package_root, symlinks=True)
            print(f"Reusing cached package staging: {cache_key}")
        else:
            python_runtime = extract_runtime_archive(
                runtime_archive,
                temporary_root / "runtime-source",
            )
            validate_python_runtime(
                python_runtime,
                runtime_artifact,
                release_platform,
            )
            package_root.mkdir()
            copy_release_tree(
                workspace,
                package_root,
                arguments.bin_dir.resolve(),
                python_runtime,
                runtime_artifact,
                arguments.python_index_url,
                release_platform,
                build_cache_dir=build_cache_dir,
                cache_key=source_key,
            )
            if cached_package is not None:
                cache_package_staging(package_root, cached_package)
        create_archive(package_root, archive)

    checksum = sha256(archive)
    checksum_file = output_dir / "SHA256SUMS"
    checksum_file.write_text(f"{checksum}  {archive.name}\n")
    print(f"Created {archive}")
    print(f"SHA-256 {checksum}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

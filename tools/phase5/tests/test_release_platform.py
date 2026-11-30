from __future__ import annotations

import importlib
import io
import os
import shutil
import struct
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

import pytest

PHASE5_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PHASE5_DIR))
build_release = importlib.import_module("build_release")
audit = importlib.import_module("audit")
install_e2e = importlib.import_module("install_e2e")
RELEASE_VERSION = build_release.workspace_version(PHASE5_DIR.parents[1])


def test_install_e2e_uses_current_workspace_ipc_protocol_version() -> None:
    assert install_e2e.IPC_PROTOCOL_VERSION == 6


@pytest.mark.parametrize(
    ("machine", "target", "archive_arch"),
    [
        ("x86_64", "x86_64-unknown-linux-gnu", "x86_64"),
        ("amd64", "x86_64-unknown-linux-gnu", "x86_64"),
        ("aarch64", "aarch64-unknown-linux-gnu", "aarch64"),
        ("arm64", "aarch64-unknown-linux-gnu", "aarch64"),
    ],
)
def test_resolve_release_platform_detects_supported_linux_machines(
    machine: str, target: str, archive_arch: str
) -> None:
    resolved = build_release.resolve_release_platform(
        "auto", system="Linux", machine=machine
    )

    assert resolved.rust_target == target
    assert resolved.archive_arch == archive_arch


def test_resolve_release_platform_rejects_cross_packaging() -> None:
    with pytest.raises(build_release.ReleaseError, match="does not match native"):
        build_release.resolve_release_platform(
            "x86_64-unknown-linux-gnu",
            system="Linux",
            machine="aarch64",
        )


@pytest.mark.parametrize(
    ("system", "machine", "message"),
    [
        ("Darwin", "arm64", "must be built on Linux"),
        ("Linux", "armv7l", "unsupported Linux build architecture"),
    ],
)
def test_resolve_release_platform_rejects_unsupported_hosts(
    system: str, machine: str, message: str
) -> None:
    with pytest.raises(build_release.ReleaseError, match=message):
        build_release.resolve_release_platform("auto", system=system, machine=machine)


def test_python_runtime_artifacts_are_pinned_for_every_release_target() -> None:
    assert set(build_release.PYTHON_RUNTIME_ARTIFACTS) == set(
        build_release.SUPPORTED_RELEASE_PLATFORMS
    )
    for artifact in build_release.PYTHON_RUNTIME_ARTIFACTS.values():
        assert artifact.version == "3.10.20"
        assert len(artifact.sha256) == 64
        assert set(artifact.sha256) <= set("0123456789abcdef")


def test_elf_machine_reads_64_bit_little_endian_header(tmp_path: Path) -> None:
    binary = tmp_path / "modelship"
    header = bytearray(20)
    header[:6] = b"\x7fELF\x02\x01"
    struct.pack_into("<H", header, 18, 183)
    binary.write_bytes(header)

    assert build_release.elf_machine(binary) == 183


def test_platform_metadata_uses_highest_binary_glibc_requirement(
    tmp_path: Path,
) -> None:
    cli = tmp_path / "modelship"
    daemon = tmp_path / "modelshipd"
    cli.write_bytes(b"GLIBC_2.17\0GLIBC_2.28\0")
    daemon.write_bytes(b"GLIBC_2.3\0GLIBC_2.30\0")
    release_platform = build_release.SUPPORTED_RELEASE_PLATFORMS[
        "aarch64-unknown-linux-gnu"
    ]

    build_release.write_platform_metadata(tmp_path, release_platform, (cli, daemon))

    assert (tmp_path / "PLATFORM").read_text().splitlines() == [
        "format_version=1",
        "os=linux",
        "arch=aarch64",
        "libc=glibc",
        "glibc_min=2.30",
        "rust_target=aarch64-unknown-linux-gnu",
    ]


def write_executable(path: Path, content: str) -> None:
    path.write_text(content)
    path.chmod(0o755)


def write_help_cli(path: Path, commands: tuple[str, ...]) -> None:
    help_lines = ["Commands:"]
    help_lines.extend(f"  {command}  test command" for command in commands)
    help_lines.extend(("", "Options:"))
    write_executable(
        path,
        "#!/bin/sh\nprintf '%s\\n' "
        + " ".join(repr(line) for line in help_lines)
        + "\n",
    )


def test_audit_cli_scope_accepts_exact_p27_commands(tmp_path: Path) -> None:
    modelship = tmp_path / "modelship"
    write_help_cli(
        modelship,
        (
            "config",
            "import",
            "list",
            "login",
            "logout",
            "pull",
            "push",
            "remote",
            "remove",
            "server",
            "show",
            "task",
        ),
    )

    audit.audit_cli_scope(modelship)


@pytest.mark.parametrize(
    "commands",
    [
        (
            "config",
            "import",
            "list",
            "login",
            "logout",
            "pull",
            "remove",
            "server",
            "show",
            "task",
        ),
        (
            "config",
            "import",
            "list",
            "login",
            "logout",
            "node",
            "pull",
            "push",
            "remote",
            "remove",
            "server",
            "show",
            "task",
        ),
    ],
)
def test_audit_cli_scope_rejects_missing_or_future_commands(
    tmp_path: Path, commands: tuple[str, ...]
) -> None:
    modelship = tmp_path / "modelship"
    write_help_cli(modelship, commands)

    with pytest.raises(audit.AuditError, match="P28 command scope mismatch"):
        audit.audit_cli_scope(modelship)


def write_test_wheel(
    path: Path,
    name: str,
    version: str,
    *,
    include_vendored_metadata: bool = False,
    native_machine: int | None = None,
) -> None:
    metadata = f"Name: {name}\nVersion: {version}\nLicense-Expression: MIT\n"
    dist_info = f"{name.replace('-', '_')}-{version}.dist-info"
    with zipfile.ZipFile(path, "w") as wheel:
        wheel.writestr(f"{dist_info}/METADATA", metadata)
        if include_vendored_metadata:
            wheel.writestr(
                "setuptools/_vendor/example-9.9.dist-info/METADATA",
                "Name: example\nVersion: 9.9\nLicense: MIT\n",
            )
        if native_machine is not None:
            header = bytearray(20)
            header[:6] = b"\x7fELF\x02\x01"
            struct.pack_into("<H", header, 18, native_machine)
            wheel.writestr(f"{name}/native.so", bytes(header) + b"GLIBC_2.28\0")


def test_wheelhouse_validation_uses_top_level_metadata(tmp_path: Path) -> None:
    lock = tmp_path / "requirements.lock"
    lock.write_text("setuptools==83.0.0\n")
    wheelhouse = tmp_path / "wheelhouse"
    wheelhouse.mkdir()
    write_test_wheel(
        wheelhouse / "setuptools-83.0.0-py3-none-any.whl",
        "setuptools",
        "83.0.0",
        include_vendored_metadata=True,
    )
    worker = wheelhouse / "modelship_worker-0.1.0-py3-none-any.whl"
    write_test_wheel(worker, "modelship-worker", "0.1.0")

    selected = build_release.validate_wheelhouse(wheelhouse, lock, "0.1.0")
    dependencies = audit.python_dependencies_from_wheelhouse(wheelhouse, lock)

    assert selected == worker
    assert [(item.name, item.version, item.license) for item in dependencies] == [
        ("setuptools", "83.0.0", "MIT")
    ]


def test_wheel_elf_validation_rejects_wrong_architecture(tmp_path: Path) -> None:
    wheelhouse = tmp_path / "wheelhouse"
    wheelhouse.mkdir()
    write_test_wheel(
        wheelhouse / "native-1.0.0-py3-none-any.whl",
        "native",
        "1.0.0",
        native_machine=62,
    )
    release_platform = build_release.SUPPORTED_RELEASE_PLATFORMS[
        "aarch64-unknown-linux-gnu"
    ]

    with pytest.raises(build_release.ReleaseError, match="wheel architecture mismatch"):
        build_release.validate_wheel_elf_architectures(
            wheelhouse,
            release_platform,
        )


def test_package_staging_cache_requires_matching_manifest(tmp_path: Path) -> None:
    package = tmp_path / "package"
    package.mkdir()
    payload = package / "payload"
    payload.write_text("cached")
    package.joinpath("MANIFEST.sha256").write_text(
        f"{build_release.sha256(payload)}  payload\n"
    )

    assert build_release.cache_manifest_is_valid(package)
    payload.write_text("tampered")
    assert not build_release.cache_manifest_is_valid(package)

    payload.write_text("cached")
    (package / "unexpected").write_text("not in manifest")
    assert not build_release.cache_manifest_is_valid(package)

    outside = tmp_path / "outside"
    outside.write_text("outside")
    package.joinpath("MANIFEST.sha256").write_text(
        f"{build_release.sha256(outside)}  ../outside\n"
    )
    assert not build_release.cache_manifest_is_valid(package)


def test_pip_probe_cache_accepts_only_success_for_same_key(tmp_path: Path) -> None:
    key = "a" * 64
    probe = tmp_path / "probe.json"
    probe.write_text(
        '{"format_version": 1, "status": "PASS", "probe_key": "' + key + '"}\n'
    )

    assert build_release.cached_probe_is_valid(probe, key)
    assert not build_release.cached_probe_is_valid(probe, "b" * 64)


def test_pip_probe_key_isolated_by_runtime_identity(tmp_path: Path) -> None:
    lock = tmp_path / "requirements.lock"
    lock.write_text("setuptools==83.0.0\n")
    wheelhouse = tmp_path / "wheelhouse"
    wheelhouse.mkdir()
    write_test_wheel(
        wheelhouse / "setuptools-83.0.0-py3-none-any.whl",
        "setuptools",
        "83.0.0",
    )

    x86_key = build_release.cache_probe_key(wheelhouse, lock, "x86-runtime")
    arm_key = build_release.cache_probe_key(wheelhouse, lock, "arm-runtime")

    assert x86_key != arm_key


def test_install_e2e_extractor_allows_internal_runtime_symlink(tmp_path: Path) -> None:
    archive = tmp_path / "release.tar.gz"
    with tarfile.open(archive, "w:gz") as bundle:
        content = b"python"
        executable = tarfile.TarInfo("modelship/runtime/python/bin/python3.10")
        executable.size = len(content)
        bundle.addfile(executable, io.BytesIO(content))
        link = tarfile.TarInfo("modelship/runtime/python/bin/python3")
        link.type = tarfile.SYMTYPE
        link.linkname = "python3.10"
        bundle.addfile(link)

    root = install_e2e.safe_extract(archive, tmp_path / "extracted")

    assert (root / "runtime/python/bin/python3").read_bytes() == content


def test_install_e2e_extractor_rejects_escaping_symlink(tmp_path: Path) -> None:
    archive = tmp_path / "release.tar.gz"
    with tarfile.open(archive, "w:gz") as bundle:
        link = tarfile.TarInfo("modelship/runtime/python/bin/python3")
        link.type = tarfile.SYMTYPE
        link.linkname = "../../../../../outside"
        bundle.addfile(link)

    with pytest.raises(install_e2e.InstallError, match="unsafe archive"):
        install_e2e.safe_extract(archive, tmp_path / "extracted")


def installer_fixture(
    tmp_path: Path,
    platform_metadata: str,
    *,
    machine: str = "aarch64",
    glibc: str = "2.28",
    manifest_valid: bool = True,
) -> tuple[Path, dict[str, str]]:
    bundle = tmp_path / "bundle"
    (bundle / "bin").mkdir(parents=True)
    (bundle / "worker").mkdir()
    (bundle / "runtime/python/bin").mkdir(parents=True)
    (bundle / "wheelhouse").mkdir()
    shutil.copy2(PHASE5_DIR.parents[1] / "packaging/install.sh", bundle / "install.sh")
    (bundle / "bin/modelship").touch()
    (bundle / "bin/modelshipd").touch()
    (bundle / "worker/pyproject.toml").touch()
    (bundle / "worker/requirements-runtime.lock").touch()
    (bundle / f"wheelhouse/modelship_worker-{RELEASE_VERSION}-py3-none-any.whl").touch()
    (bundle / "runtime/PYTHON_RUNTIME").write_text("python_version=3.10.20\n")
    write_executable(bundle / "runtime/python/bin/python3", "#!/bin/sh\nexit 1\n")
    (bundle / "MANIFEST.sha256").touch()
    (bundle / "PLATFORM").write_text(platform_metadata)

    fake_bin = tmp_path / "fake-bin"
    fake_bin.mkdir()
    write_executable(
        fake_bin / "uname",
        f'#!/bin/sh\ncase "$1" in -s) echo Linux ;; -m) echo {machine} ;; esac\n',
    )
    write_executable(fake_bin / "getconf", f"#!/bin/sh\necho 'glibc {glibc}'\n")
    manifest_status = 0 if manifest_valid else 1
    write_executable(fake_bin / "sha256sum", f"#!/bin/sh\nexit {manifest_status}\n")
    environment = os.environ.copy()
    environment["PATH"] = f"{fake_bin}:{environment['PATH']}"
    return bundle, environment


def run_installer(
    bundle: Path, environment: dict[str, str], prefix: Path
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "/bin/sh",
            str(bundle / "install.sh"),
            "--prefix",
            str(prefix),
        ],
        cwd=bundle,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )


AARCH64_PLATFORM = """\
format_version=1
os=linux
arch=aarch64
libc=glibc
glibc_min=2.28
rust_target=aarch64-unknown-linux-gnu
"""


def test_installer_accepts_matching_aarch64_platform(tmp_path: Path) -> None:
    bundle, environment = installer_fixture(tmp_path, AARCH64_PLATFORM)

    result = run_installer(bundle, environment, tmp_path / "prefix")

    assert result.returncode == 3
    assert "bundled Python 3.10 runtime failed its self-check" in result.stderr
    assert "requires Linux" not in result.stderr


def test_installer_rejects_wrong_package_architecture(tmp_path: Path) -> None:
    metadata = AARCH64_PLATFORM.replace("arch=aarch64", "arch=x86_64").replace(
        "aarch64-unknown", "x86_64-unknown"
    )
    bundle, environment = installer_fixture(tmp_path, metadata)

    result = run_installer(bundle, environment, tmp_path / "prefix")

    assert result.returncode == 2
    assert "requires Linux x86_64; this host is aarch64" in result.stderr


def test_installer_rejects_older_glibc(tmp_path: Path) -> None:
    metadata = AARCH64_PLATFORM.replace("glibc_min=2.28", "glibc_min=2.29")
    bundle, environment = installer_fixture(tmp_path, metadata)

    result = run_installer(bundle, environment, tmp_path / "prefix")

    assert result.returncode == 3
    assert "requires glibc 2.29 or newer; this host has glibc 2.28" in result.stderr


def test_installer_rejects_missing_bundled_python(tmp_path: Path) -> None:
    bundle, environment = installer_fixture(tmp_path, AARCH64_PLATFORM)
    (bundle / "runtime/python/bin/python3").unlink()

    result = run_installer(bundle, environment, tmp_path / "prefix")

    assert result.returncode == 3
    assert "runtime/python/bin/python3 is missing" in result.stderr


def test_installer_rejects_missing_worker_wheel(tmp_path: Path) -> None:
    bundle, environment = installer_fixture(tmp_path, AARCH64_PLATFORM)
    worker_wheel = (
        bundle / f"wheelhouse/modelship_worker-{RELEASE_VERSION}-py3-none-any.whl"
    )
    worker_wheel.unlink()

    result = run_installer(bundle, environment, tmp_path / "prefix")

    assert result.returncode == 3
    assert (
        f"modelship_worker-{RELEASE_VERSION}-py3-none-any.whl is missing"
        in result.stderr
    )


def test_installer_requires_valid_release_manifest(tmp_path: Path) -> None:
    bundle, environment = installer_fixture(
        tmp_path,
        AARCH64_PLATFORM,
        manifest_valid=False,
    )

    result = run_installer(bundle, environment, tmp_path / "prefix")

    assert result.returncode == 3
    assert "manifest verification failed" in result.stderr


def test_installer_no_longer_accepts_host_python_argument(tmp_path: Path) -> None:
    bundle, environment = installer_fixture(tmp_path, AARCH64_PLATFORM)

    result = subprocess.run(
        ["/bin/sh", str(bundle / "install.sh"), "--python", "/usr/bin/python3"],
        cwd=bundle,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 2
    assert "Unknown argument: --python" in result.stderr

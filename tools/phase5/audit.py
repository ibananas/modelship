#!/usr/bin/env python3
"""Audit the release dependency licenses, command scope, and packaged secrets."""

from __future__ import annotations

import argparse
import email.parser
import json
import re
import shutil
import subprocess
import sys
import zipfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any


class AuditError(RuntimeError):
    """Raised when a release gate fails."""


@dataclass(frozen=True, order=True)
class Dependency:
    ecosystem: str
    name: str
    version: str
    license: str
    source: str


FORBIDDEN_LICENSE = re.compile(
    r"\b(?:AGPL|GPL|LGPL|SSPL|BUSL)(?:-|\b)|Commons Clause|Proprietary",
    re.IGNORECASE,
)
SECRET_PATTERNS = (
    re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(rb"https?://[^\s/:]+:[^@\s]+@"),
    re.compile(rb"\b(?:hf|ms)_[A-Za-z0-9]{20,}\b"),
)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    parser.add_argument("--worker-python", type=Path, default=Path(sys.executable))
    parser.add_argument(
        "--target", help="Rust target used to filter platform dependencies"
    )
    parser.add_argument("--license-output", type=Path)
    parser.add_argument("--scan-root", type=Path, action="append", default=[])
    return parser.parse_args()


def run_checked(command: list[str], cwd: Path) -> str:
    try:
        result = subprocess.run(
            command,
            cwd=cwd,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
    except subprocess.TimeoutExpired as error:
        raise AuditError(f"command timed out: {' '.join(command)}") from error
    if result.returncode != 0:
        raise AuditError(
            f"command failed ({result.returncode}): {' '.join(command)}\n{result.stderr}"
        )
    return result.stdout


def rust_host_target(workspace: Path) -> str:
    output = run_checked(["rustc", "-vV"], workspace)
    for line in output.splitlines():
        if line.startswith("host: "):
            return line.removeprefix("host: ").strip()
    raise AuditError("rustc -vV did not report a host target")


def rust_dependencies(workspace: Path, target: str) -> list[Dependency]:
    document = json.loads(
        run_checked(
            [
                "cargo",
                "metadata",
                "--locked",
                "--offline",
                "--filter-platform",
                target,
                "--format-version",
                "1",
            ],
            workspace,
        )
    )
    dependencies = []
    for package in document["packages"]:
        if package.get("source") is None:
            continue
        license_name = str(package.get("license") or "").strip()
        if not license_name:
            raise AuditError(
                f"Rust dependency has no declared license: {package['name']}"
            )
        dependencies.append(
            Dependency(
                ecosystem="Rust",
                name=str(package["name"]),
                version=str(package["version"]),
                license=license_name,
                source=str(package.get("repository") or package.get("source") or ""),
            )
        )
    return dependencies


PYTHON_METADATA_PROBE = r"""
import importlib.metadata as metadata
import json
import sys
from pathlib import Path

records = []
for line in Path(sys.argv[1]).read_text().splitlines():
    line = line.strip()
    if not line or line.startswith("#"):
        continue
    name, expected = line.split("==", 1)
    distribution = metadata.distribution(name)
    document = distribution.metadata
    classifiers = [
        value for value in (document.get_all("Classifier") or [])
        if value.startswith("License :: OSI Approved :: ")
    ]
    records.append({
        "name": name,
        "expected": expected,
        "version": distribution.version,
        "license_expression": document.get("License-Expression"),
        "license": document.get("License"),
        "classifiers": classifiers,
        "home_page": document.get("Project-URL") or document.get("Home-page") or "",
    })
print(json.dumps(records))
"""


def python_dependencies(
    workspace: Path, worker_python: Path, lock: Path | None = None
) -> list[Dependency]:
    lock = lock or workspace / "python/modelship-worker/requirements.lock"
    output = run_checked(
        [str(worker_python), "-c", PYTHON_METADATA_PROBE, str(lock)], workspace
    )
    dependencies = []
    for record in json.loads(output):
        if record["version"] != record["expected"]:
            raise AuditError(
                f"Python dependency version mismatch for {record['name']}: "
                f"lock has {record['expected']}, runtime has {record['version']}"
            )
        license_name = python_license(record)
        if not license_name:
            raise AuditError(
                f"Python dependency has no declared license: {record['name']}"
            )
        dependencies.append(
            Dependency(
                ecosystem="Python",
                name=str(record["name"]),
                version=str(record["version"]),
                license=license_name,
                source=str(record["home_page"]),
            )
        )
    return dependencies


def canonical_package_name(value: str) -> str:
    return re.sub(r"[-_.]+", "-", value).lower()


def python_dependencies_from_wheelhouse(
    wheelhouse: Path,
    lock: Path,
) -> list[Dependency]:
    expected: dict[str, tuple[str, str]] = {}
    for raw_line in lock.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        name, separator, version = line.partition("==")
        if not separator or not name or not version:
            raise AuditError(f"Python lock must use exact name==version pins: {line}")
        canonical = canonical_package_name(name)
        if canonical in expected:
            raise AuditError(f"duplicate Python lock entry: {name}")
        expected[canonical] = (name, version)

    records: dict[str, dict[str, Any]] = {}
    for path in sorted(wheelhouse.glob("*.whl")):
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
                    raise AuditError(
                        f"wheel must contain exactly one top-level METADATA: {path.name}"
                    )
                document = email.parser.BytesParser().parsebytes(
                    wheel.read(metadata_files[0])
                )
        except (OSError, zipfile.BadZipFile, KeyError) as error:
            raise AuditError(
                f"cannot inspect wheel metadata: {path}: {error}"
            ) from error
        name = str(document.get("Name") or "")
        canonical = canonical_package_name(name)
        if canonical not in expected:
            continue
        if canonical in records:
            raise AuditError(f"duplicate wheel for locked dependency: {name}")
        records[canonical] = {
            "name": name,
            "expected": expected[canonical][1],
            "version": str(document.get("Version") or ""),
            "license_expression": document.get("License-Expression"),
            "license": document.get("License"),
            "classifiers": [
                value
                for value in (document.get_all("Classifier") or [])
                if value.startswith("License :: OSI Approved :: ")
            ],
            "home_page": document.get("Project-URL") or document.get("Home-page") or "",
        }

    missing = sorted(set(expected) - set(records))
    if missing:
        raise AuditError(f"wheelhouse is missing locked Python dependencies: {missing}")
    dependencies = []
    for canonical in sorted(expected):
        record = records[canonical]
        if record["version"] != record["expected"]:
            raise AuditError(
                f"Python dependency version mismatch for {record['name']}: "
                f"lock has {record['expected']}, wheel has {record['version']}"
            )
        license_name = python_license(record)
        if not license_name:
            raise AuditError(
                f"Python dependency has no declared license: {record['name']}"
            )
        dependencies.append(
            Dependency(
                ecosystem="Python",
                name=str(record["name"]),
                version=str(record["version"]),
                license=license_name,
                source=str(record["home_page"]),
            )
        )
    return dependencies


def python_license(record: dict[str, Any]) -> str:
    for key in ("license_expression", "license"):
        value = record.get(key)
        if value and len(str(value)) <= 120 and "\n" not in str(value):
            return str(value).strip()
    classifiers = record.get("classifiers") or []
    if classifiers:
        return " OR ".join(
            str(value).removeprefix("License :: OSI Approved :: ")
            for value in classifiers
        )
    # Older setuptools and wheel metadata omit a machine-readable field.
    return {"setuptools": "MIT", "wheel": "MIT"}.get(str(record["name"]), "")


def dependency_inventory(
    workspace: Path,
    worker_python: Path | None,
    python_lock: Path | None = None,
    *,
    rust_target: str | None = None,
    python_wheelhouse: Path | None = None,
) -> list[Dependency]:
    target = rust_target or rust_host_target(workspace)
    lock = python_lock or workspace / "python/modelship-worker/requirements.lock"
    if python_wheelhouse is not None:
        python_inventory = python_dependencies_from_wheelhouse(
            python_wheelhouse,
            lock,
        )
    elif worker_python is not None:
        python_inventory = python_dependencies(workspace, worker_python, lock)
    else:
        raise AuditError("worker Python or wheelhouse is required for dependency audit")
    dependencies = rust_dependencies(workspace, target) + python_inventory
    for dependency in dependencies:
        if FORBIDDEN_LICENSE.search(dependency.license):
            raise AuditError(
                f"forbidden dependency license: {dependency.ecosystem} "
                f"{dependency.name} {dependency.license}"
            )
    return sorted(set(dependencies))


def render_licenses(dependencies: list[Dependency]) -> str:
    lines = [
        "# Third-party dependencies",
        "",
        "Generated from `Cargo.lock` and the packaged Python lock file.",
        "ModelShip itself is licensed under Apache-2.0.",
        "",
        "| Ecosystem | Package | Version | Declared license | Source |",
        "| --- | --- | --- | --- | --- |",
    ]
    for item in dependencies:
        source = item.source.replace("|", "%7C")
        license_name = item.license.replace("|", "%7C")
        lines.append(
            f"| {item.ecosystem} | {item.name} | {item.version} | {license_name} | {source} |"
        )
    lines.extend(
        [
            "",
            "This inventory is informational. The corresponding package license text remains ",
            "authoritative and is available from each source distribution.",
            "",
        ]
    )
    return "\n".join(lines)


def audit_cli_scope(modelship: Path) -> None:
    help_text = run_checked([str(modelship), "--help"], modelship.parent)
    commands: set[str] = set()
    in_commands = False
    for line in help_text.splitlines():
        if line == "Commands:":
            in_commands = True
            continue
        if in_commands and line and not line.startswith(" "):
            break
        match = re.match(r"^  ([a-z][a-z0-9-]*)\s", line) if in_commands else None
        if match:
            commands.add(match.group(1))
    required = {
        "config",
        "import",
        "login",
        "pull",
        "list",
        "logout",
        "remote",
        "push",
        "show",
        "remove",
        "server",
        "task",
    }
    allowed = required | {"help"}
    if not required.issubset(commands) or not commands.issubset(allowed):
        raise AuditError(
            f"P28 command scope mismatch: required={sorted(required)}, actual={sorted(commands)}"
        )


def scan_secrets(roots: list[Path]) -> None:
    for root in roots:
        paths = (
            [root]
            if root.is_file()
            else sorted(path for path in root.rglob("*") if path.is_file())
        )
        for path in paths:
            content = path.read_bytes()
            if b"\0" in content:
                continue
            for pattern in SECRET_PATTERNS:
                if pattern.search(content):
                    raise AuditError(f"possible credential or private key in {path}")


def main() -> int:
    arguments = parse_arguments()
    workspace = Path(__file__).resolve().parents[2]
    configured_python = arguments.worker_python
    discovered_python = (
        shutil.which(str(configured_python))
        if configured_python.parent == Path(".")
        else None
    )
    worker_python = (
        Path(discovered_python).resolve()
        if discovered_python
        else configured_python.absolute()
    )
    dependencies = dependency_inventory(
        workspace,
        worker_python,
        rust_target=arguments.target,
    )
    audit_cli_scope((arguments.bin_dir / "modelship").resolve())
    scan_roots = [path.resolve() for path in arguments.scan_root]
    if not scan_roots:
        scan_roots = [
            workspace / "packaging",
            workspace / "python/modelship-worker/src",
            workspace / "README.md",
            workspace / "README.en.md",
        ]
    scan_secrets(scan_roots)
    if arguments.license_output:
        output = arguments.license_output.resolve()
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(render_licenses(dependencies))
    print(f"PASS  license review ({len(dependencies)} locked dependencies)")
    print("PASS  release secret scan")
    print("PASS  MVP command scope")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

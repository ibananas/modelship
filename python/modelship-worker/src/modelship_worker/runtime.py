from __future__ import annotations

import sys
from importlib.metadata import PackageNotFoundError, version

from .errors import AdapterError
from .protocol import RuntimeInfo

SOURCE_DEPENDENCIES = {
    "huggingface": {"huggingface-hub": ((0, 36, 2), (0, 37, 0))},
    "modelscope": {
        "modelscope": ((1, 39, 0), (1, 40, 0)),
        "modelscope-hub": ((0, 2, 0), (0, 3, 0)),
        "requests": ((2, 34, 0), (2, 35, 0)),
    },
}


def inspect_runtime(source: str | None = None) -> RuntimeInfo:
    if sys.version_info[:2] not in {(3, 10), (3, 11)}:
        raise AdapterError(
            "WORKER_START_FAILED",
            f"unsupported Python {sys.version_info.major}.{sys.version_info.minor}",
            action="Install the ModelShip worker in a Python 3.10 or 3.11 virtual environment.",
        )
    dependencies = {"pydantic": installed_version("pydantic", (2, 12, 0), (3, 0, 0))}
    if source is not None:
        for package, bounds in SOURCE_DEPENDENCIES[source].items():
            dependencies[package] = installed_version(package, *bounds)
    return RuntimeInfo(
        python_version=f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
        dependencies=dependencies,
    )


def installed_version(
    package: str,
    minimum: tuple[int, int, int],
    maximum: tuple[int, int, int],
) -> str:
    try:
        found = version(package)
    except PackageNotFoundError as error:
        raise AdapterError(
            "WORKER_START_FAILED",
            f"required worker dependency is missing: {package}",
            action="Reinstall the ModelShip worker from requirements.lock.",
        ) from error
    parsed = version_tuple(found)
    if not minimum <= parsed < maximum:
        raise AdapterError(
            "WORKER_START_FAILED",
            f"worker dependency {package} has incompatible version {found}",
            action="Reinstall the ModelShip worker from requirements.lock.",
        )
    return found


def version_tuple(value: str) -> tuple[int, int, int]:
    parts = value.split(".")
    try:
        parsed = [
            int("".join(character for character in part if character.isdigit()) or "0")
            for part in parts[:3]
        ]
    except ValueError as error:
        raise AdapterError(
            "WORKER_START_FAILED", f"worker dependency has an invalid version: {value}"
        ) from error
    parsed.extend([0] * (3 - len(parsed)))
    return parsed[0], parsed[1], parsed[2]

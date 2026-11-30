#!/usr/bin/env python3
"""Validate the current functional acceptance traceability manifest."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

REQUIRED_IDS = {
    *(f"R{index:02d}" for index in range(1, 28)),
    *(f"B{index:02d}" for index in range(1, 11)),
}
FIXED_ENVIRONMENT = "fixed-x86_64-network-none"


class TraceabilityError(RuntimeError):
    """Raised when a current requirement has no executable evidence mapping."""


def require_string(item: dict[str, Any], key: str, requirement: str) -> str:
    value = item.get(key)
    if not isinstance(value, str) or not value.strip():
        raise TraceabilityError(f"{requirement} has no non-empty {key}")
    return value


def main() -> int:
    workspace = Path(__file__).resolve().parents[2]
    manifest_path = workspace / "docs/contracts/acceptance-traceability-v1.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("schema_version") != "1":
        raise TraceabilityError("traceability schema_version must be 1")
    if manifest.get("baseline") != "current":
        raise TraceabilityError(
            "traceability must identify the current functional baseline"
        )
    require_string(manifest, "environment", "manifest")
    require_string(manifest, "result_policy", "manifest")
    requirements = manifest.get("requirements")
    if not isinstance(requirements, list):
        raise TraceabilityError("traceability requirements must be an array")
    identities = [item.get("id") for item in requirements if isinstance(item, dict)]
    if len(identities) != len(set(identities)):
        raise TraceabilityError("traceability requirement IDs must be unique")
    if set(identities) != REQUIRED_IDS:
        missing = sorted(REQUIRED_IDS - set(identities))
        extra = sorted(set(identities) - REQUIRED_IDS)
        raise TraceabilityError(
            f"traceability ID mismatch: missing={missing} extra={extra}"
        )

    source_cache: dict[Path, str] = {}
    for item in sorted(requirements, key=lambda entry: str(entry["id"])):
        requirement = str(item["id"])
        require_string(item, "scenario", requirement)
        require_string(item, "evidence", requirement)
        if item.get("environment") != FIXED_ENVIRONMENT:
            raise TraceabilityError(
                f"{requirement} is not bound to the fixed QA environment"
            )
        if item.get("result") != "pass_required":
            raise TraceabilityError(f"{requirement} does not require an actual PASS")
        tests = item.get("tests")
        if not isinstance(tests, list) or not tests:
            raise TraceabilityError(f"{requirement} has no executable test mapping")
        for test in tests:
            if not isinstance(test, dict):
                raise TraceabilityError(f"{requirement} has an invalid test mapping")
            relative = Path(require_string(test, "path", requirement))
            symbol = require_string(test, "symbol", requirement)
            path = workspace / relative
            if not path.is_file():
                raise TraceabilityError(
                    f"{requirement} references missing test file {relative}"
                )
            source = source_cache.setdefault(path, path.read_text(encoding="utf-8"))
            if symbol not in source:
                raise TraceabilityError(
                    f"{requirement} references missing symbol {symbol} in {relative}"
                )
        print(f"TRACE {requirement} PASS_REQUIRED {len(tests)} executable mapping(s)")
    print("PASS  current R01-R27/B01-B10 machine-checkable traceability")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

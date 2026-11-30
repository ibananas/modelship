#!/usr/bin/env python3
"""Run the repeatable MVP acceptance suite and verify AC-01 through AC-10."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path


class AcceptanceError(RuntimeError):
    """Raised when an acceptance suite fails or omits a required criterion."""


SUITES = (
    ("phase2", Path("tools/phase2/e2e.py"), ("AC-01", "AC-02", "AC-03", "AC-10")),
    ("phase3", Path("tools/phase3/e2e.py"), ("AC-04", "AC-05")),
    ("phase4", Path("tools/phase4/e2e.py"), ("AC-06", "AC-07", "AC-08", "AC-09")),
)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
    parser.add_argument(
        "--worker-python",
        type=Path,
        default=Path(os.environ.get("MODELSHIP_WORKER_PYTHON", sys.executable)),
    )
    return parser.parse_args()


def main() -> int:
    arguments = parse_arguments()
    workspace = Path(__file__).resolve().parents[2]
    bin_dir = arguments.bin_dir.resolve()
    worker_python = arguments.worker_python.absolute()
    observed: set[str] = set()
    started = time.monotonic()

    for name, relative_script, criteria in SUITES:
        command = [
            sys.executable,
            str(workspace / relative_script),
            "--bin-dir",
            str(bin_dir),
        ]
        if name in {"phase3", "phase4"}:
            command.extend(["--worker-python", str(worker_python)])
        result = subprocess.run(
            command,
            cwd=workspace,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.stdout:
            print(result.stdout, end="")
        if result.stderr:
            print(result.stderr, end="", file=sys.stderr)
        if result.returncode != 0:
            raise AcceptanceError(f"{name} exited with status {result.returncode}")
        for criterion in criteria:
            if f"PASS  {criterion}" not in result.stdout:
                raise AcceptanceError(f"{name} did not report {criterion}")
            observed.add(criterion)

    expected = {f"AC-{number:02d}" for number in range(1, 11)}
    if observed != expected:
        raise AcceptanceError(
            f"acceptance coverage mismatch: expected {sorted(expected)}, got {sorted(observed)}"
        )
    print(
        f"PASS  AC-01 through AC-10 "
        f"({time.monotonic() - started:.2f}s, {len(SUITES)} suites)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

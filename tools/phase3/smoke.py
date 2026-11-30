#!/usr/bin/env python3
"""Run an opt-in real-source adapter download and repair smoke test."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from modelship_worker.adapters.base import invalid_files
from modelship_worker.adapters.huggingface import HuggingFaceAdapter
from modelship_worker.adapters.modelscope import ModelScopeAdapter


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", choices=("huggingface", "modelscope"), required=True
    )
    parser.add_argument("--repo", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    return parser.parse_args()


def main() -> int:
    arguments = parse_arguments()
    if os.environ.get("MODELSHIP_ADAPTER_FIXTURE"):
        raise RuntimeError(
            "real-source smoke cannot run with MODELSHIP_ADAPTER_FIXTURE"
        )
    adapter = (
        HuggingFaceAdapter()
        if arguments.source == "huggingface"
        else ModelScopeAdapter()
    )
    destination = arguments.work_dir.resolve() / arguments.source / "snapshot"
    resolution = adapter.resolve(arguments.repo, arguments.revision)
    adapter.download(
        arguments.repo,
        resolution.revision,
        destination,
        resolution.files,
        resume=True,
    )
    if damaged := invalid_files(destination, resolution.files):
        raise RuntimeError(f"initial download is invalid: {damaged[0].relative_path}")

    repair = next(
        item
        for item in resolution.files
        if item.size_bytes is not None and item.size_bytes > 0
    )
    repair_path = destination / repair.relative_path
    repair_path.write_bytes(b"damaged")
    adapter.download(
        arguments.repo,
        resolution.revision,
        destination,
        resolution.files,
        resume=True,
    )
    if damaged := invalid_files(destination, resolution.files):
        raise RuntimeError(f"repair download is invalid: {damaged[0].relative_path}")

    print(
        json.dumps(
            {
                "source": arguments.source,
                "repository": arguments.repo,
                "requested_revision": arguments.revision,
                "resolved_revision": resolution.revision,
                "file_count": len(resolution.files),
                "total_bytes": resolution.total_bytes,
                "repaired_file": repair.relative_path,
                "destination": str(destination),
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

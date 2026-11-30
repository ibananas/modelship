#!/usr/bin/env python3
"""Validate the structured Compose example and its live smoke evidence."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


class ExampleError(RuntimeError):
    """Raised when the container example does not match its fixed contract."""


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="mode", required=True)
    for mode in ("compose", "inspect", "status", "config"):
        subparser = subparsers.add_parser(mode)
        subparser.add_argument("path", type=Path)
    return parser.parse_args()


def read_json(path: Path) -> Any:
    text = path.read_text(encoding="utf-8")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        documents = [json.loads(line) for line in text.splitlines() if line.strip()]
        if not documents:
            raise ExampleError(f"no JSON document in {path}") from None
        return documents[-1]


def verify_compose(path: Path) -> None:
    document = read_json(path)
    service = document.get("services", {}).get("modelship")
    if not isinstance(service, dict):
        raise ExampleError("Compose config has no modelship service")
    command = service.get("command")
    required = ["server", "start", "--foreground", "--port", "8443", "--json"]
    if not isinstance(command, list) or any(item not in command for item in required):
        raise ExampleError(
            f"Compose command is not a fixed-port foreground server: {command}"
        )
    if service.get("read_only") is not True or service.get("init") is not True:
        raise ExampleError(
            "Compose service must use init and a read-only root filesystem"
        )
    if service.get("restart") != "unless-stopped":
        raise ExampleError("Compose service must use restart=unless-stopped")
    ports = service.get("ports", [])
    if not any(
        int(port.get("target", 0)) == 8443 and int(port.get("published", 0)) == 8443
        for port in ports
        if isinstance(port, dict)
    ):
        raise ExampleError(f"Compose service does not publish fixed port 8443: {ports}")
    volumes = service.get("volumes", [])
    targets = {
        volume.get("target")
        for volume in volumes
        if isinstance(volume, dict) and volume.get("type") == "bind"
    }
    expected = {"/var/lib/modelship/home", "/var/lib/modelship/storage"}
    if not expected <= targets:
        raise ExampleError(f"Compose service does not bind home and storage: {targets}")
    if "ALL" not in service.get("cap_drop", []):
        raise ExampleError("Compose service must drop all Linux capabilities")


def verify_inspect(path: Path) -> None:
    document = read_json(path)
    if not isinstance(document, list) or len(document) != 1:
        raise ExampleError("Docker inspect must contain exactly one container")
    container = document[0]
    if container.get("HostConfig", {}).get("NetworkMode") != "none":
        raise ExampleError("Docker smoke container must use network=none")
    mounts = {
        mount.get("Destination"): bool(mount.get("RW"))
        for mount in container.get("Mounts", [])
        if isinstance(mount, dict)
    }
    if mounts.get("/var/lib/modelship/home") is not True:
        raise ExampleError("Docker smoke home mount is missing or read-only")
    if mounts.get("/var/lib/modelship/storage") is not True:
        raise ExampleError("Docker smoke storage mount is missing or read-only")
    if mounts.get("/opt/modelship/bin") is not False:
        raise ExampleError("Docker smoke binary mount is missing or writable")


def verify_status(path: Path) -> None:
    document = read_json(path)
    if document.get("type") != "server_status":
        raise ExampleError(f"unexpected server status output: {document}")
    data = document.get("data", {})
    if (
        data.get("runtime_state") != "running"
        or data.get("desired_running") is not True
        or data.get("port") != 8443
        or data.get("host") != "0.0.0.0"
    ):
        raise ExampleError(f"container server did not use the fixed listener: {data}")


def verify_config(path: Path) -> None:
    document = read_json(path)
    if document.get("type") != "config":
        raise ExampleError(f"unexpected config output: {document}")
    if document.get("data", {}).get("storage") != "/var/lib/modelship/storage":
        raise ExampleError(f"container did not use the storage mount: {document}")


def main() -> int:
    arguments = parse_arguments()
    validators = {
        "compose": verify_compose,
        "inspect": verify_inspect,
        "status": verify_status,
        "config": verify_config,
    }
    validators[arguments.mode](arguments.path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

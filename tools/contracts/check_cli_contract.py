#!/usr/bin/env python3
"""Validate the current CLI, IPC, remote and storage contracts."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import shlex
import sqlite3
import struct
import subprocess
import sys
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from referencing import Registry, Resource

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10 in the fixed QA environment.
    import tomli as tomllib

WORKSPACE = Path(__file__).resolve().parents[2]
CONTRACT_ROOT = WORKSPACE / "docs/contracts"
OUTPUT_SCHEMA_PATH = CONTRACT_ROOT / "cli-output-v2.schema.json"
OUTPUT_EXAMPLES_PATH = CONTRACT_ROOT / "cli-output-v2.examples.json"
MODEL_LIST_SCHEMA_PATH = CONTRACT_ROOT / "cli-model-list-v3.schema.json"
MODEL_LIST_EXAMPLES_PATH = CONTRACT_ROOT / "cli-model-list-v3.examples.json"
CONFIG_SCHEMA_PATH = CONTRACT_ROOT / "cli-config-v3.schema.json"
CONFIG_EXAMPLES_PATH = CONTRACT_ROOT / "cli-config-v3.examples.json"
REMOTE_CONFIG_SCHEMA_PATH = CONTRACT_ROOT / "cli-remote-config-v1.schema.json"
REMOTE_CONFIG_EXAMPLES_PATH = CONTRACT_ROOT / "cli-remote-config-v1.examples.json"
ERROR_CATALOG_PATH = CONTRACT_ROOT / "cli-error-catalog-v2.json"
REMOTE_COMMANDS_PATH = CONTRACT_ROOT / "cli-remote-commands-v1.json"
MANIFEST_SCHEMA_PATH = CONTRACT_ROOT / "remote-manifest-v1.schema.json"
MANIFEST_EXAMPLES_PATH = CONTRACT_ROOT / "remote-manifest-v1.examples.json"
IDENTITY_PATH = CONTRACT_ROOT / "remote-identity-v1.json"
IPC_SCHEMA_PATH = CONTRACT_ROOT / "ipc-v8.schema.json"
IPC_EXAMPLES_PATH = CONTRACT_ROOT / "ipc-v8.examples.json"
REMOTE_API_PATH = CONTRACT_ROOT / "remote-api-v1.openapi.json"
REMOTE_API_EXAMPLES_PATH = CONTRACT_ROOT / "remote-api-v1.examples.json"
REGISTRY_FRESH_CONTRACT_PATH = CONTRACT_ROOT / "registry-v2-fresh-contract-v1.json"
DEPENDENCIES_PATH = CONTRACT_ROOT / "remote-dependencies-v1.json"
REGISTRY_V2_PATH = WORKSPACE / "crates/modelship-core/src/v1/registry_v2.sql"
CARGO_LOCK_PATH = WORKSPACE / "Cargo.lock"
ROOT_CARGO_TOML_PATH = WORKSPACE / "Cargo.toml"

REMOTE_DEPENDENCY_TARGETS = (
    "aarch64-unknown-linux-gnu",
    "x86_64-unknown-linux-gnu",
)
EXPECTED_REMOTE_DIRECT_DEPENDENCIES = frozenset(
    {
        "axum",
        "base64",
        "ed25519-dalek",
        "getrandom",
        "http-body-util",
        "hyper",
        "hyper-util",
        "rcgen",
        "rustls",
        "rustls-pki-types",
        "subtle",
        "tokio-rustls",
        "tower",
        "url",
        "webpki-roots",
        "x509-parser",
    }
)
REMOTE_DEPENDENCY_POLICY = {
    "rust_toolchain": "1.91.1",
    "unknown_rust_version_allowed": True,
    "forbidden_license_families": [
        "AGPL",
        "BUSL",
        "Commons Clause",
        "GPL",
        "LGPL",
        "Proprietary",
        "SSPL",
    ],
}
REMOTE_DEPENDENCY_SCOPE = (
    "workspace remote dependency baseline and Linux target closure"
)
REMOTE_DEPENDENCY_PLACEMENT_POLICY = {
    "workspace_pin_required": True,
    "allowed_dependency_tables": ["dependencies", "dev-dependencies"],
    "p23_probe_placement": "crates/modelship-core:dev-dependencies",
    "runtime_promotion": (
        "allowed_across_workspace_members_without_version_or_feature_drift"
    ),
}
# Frozen provenance for the separately maintained offline build environment.
# Public checks compare this metadata without invoking the archived tooling.
REMOTE_OFFLINE_ASSET_POLICY = {
    "archive_root": "registry/",
    "architecture_independent": True,
    "cargo_network_mode": "offline",
    "online_source_config": "packaging/common/cargo-online-source.toml",
    "preparation_entrypoint": "packaging/common/prepare-cargo-cache.sh",
    "requires_lockfile_complete": True,
    "requires_same_sha256_on_all_builders": True,
}

LOCAL_OUTPUT_TYPES = frozenset(
    {
        "modelship_overview",
        "model_available",
        "task_submitted",
        "import_plan",
        "import_submitted",
        "model_info",
        "task_info",
        "models_removed",
        "task_list",
        "task_action",
        "task_delete_plan",
        "task_deleted",
        "task_snapshot",
        "task_completed",
        "task_failed",
        "task_canceled",
        "error",
    }
)

STREAM_TYPES = frozenset(
    {
        "model_available",
        "task_submitted",
        "import_plan",
        "import_submitted",
        "task_snapshot",
        "task_completed",
        "task_failed",
        "task_canceled",
        "transfer_receipt",
    }
)

PATH_TYPES = {
    "root": frozenset({"modelship_overview"}),
    "config": frozenset({"config"}),
    "pull": frozenset(
        {
            "model_available",
            "task_submitted",
            "task_snapshot",
            "task_completed",
            "task_failed",
            "task_canceled",
        }
    ),
    "import": frozenset(
        {
            "import_plan",
            "import_submitted",
            "task_snapshot",
            "task_completed",
            "task_failed",
            "task_canceled",
        }
    ),
    "list": frozenset({"model_list"}),
    "show": frozenset({"model_info", "task_info"}),
    "remove": frozenset({"models_removed"}),
    "task": frozenset({"task_list"}),
    "task_watch": frozenset(
        {
            "task_snapshot",
            "task_completed",
            "task_failed",
            "task_canceled",
            "transfer_receipt",
        }
    ),
    "task_cancel": frozenset({"task_action"}),
    "task_retry": frozenset(
        {
            "task_submitted",
            "task_snapshot",
            "task_completed",
            "task_failed",
            "task_canceled",
            "transfer_receipt",
        }
    ),
    "task_delete": frozenset({"task_delete_plan", "task_deleted"}),
    "push": frozenset(
        {
            "task_submitted",
            "task_snapshot",
            "task_completed",
            "task_failed",
            "task_canceled",
            "transfer_receipt",
        }
    ),
    "server start": frozenset({"server_action"}),
    "server stop": frozenset({"server_action"}),
    "server status": frozenset({"server_status"}),
    "server key show": frozenset({"server_action"}),
    "server key rotate": frozenset({"server_action"}),
    "login": frozenset({"login_result"}),
    "logout": frozenset({"logout_result"}),
    "remote list": frozenset({"remote_list"}),
    "remote show": frozenset({"remote_info"}),
    "remote alias": frozenset({"remote_action"}),
    "remote set-url": frozenset({"remote_action"}),
}

TERMINAL_EVENT_STATUS = {
    "task_completed": "completed",
    "task_failed": "failed",
    "task_canceled": "canceled",
}

EXPECTED_OUTPUT_TYPES = LOCAL_OUTPUT_TYPES | {
    "server_status",
    "server_action",
    "login_result",
    "logout_result",
    "remote_list",
    "remote_info",
    "remote_action",
    "transfer_receipt",
}

EXPECTED_REMOTE_COMMANDS = {
    "server start": "P24",
    "server stop": "P24",
    "server status": "P24",
    "server key show": "P24",
    "server key rotate": "P24",
    "login": "P25",
    "logout": "P25",
    "remote list": "P25",
    "remote show": "P25",
    "remote alias": "P25",
    "remote set-url": "P25",
    "pull": "P26",
    "push": "P27",
    "list": "P25",
    "show": "P25",
}

LOCAL_COMMAND_SURFACE = {
    "pull": {
        "options": {"--to", "--background", "--replace"},
        "output_types": PATH_TYPES["pull"],
    },
    "list": {
        "options": {"--name", "--state", "--source", "--limit", "--cursor"},
        "output_types": {"model_list"},
    },
    "show": {
        "options": {"--name", "--model-id", "--task-id", "--source"},
        "output_types": {"model_info", "task_info"},
    },
}

EXPECTED_API_CAPABILITY_PHASES = {
    "info": "P24",
    "auth": "P25",
    "catalog": "P25",
    "export": "P26",
    "download": "P26",
    "upload": "P27",
}

EXPECTED_REMOTE_API_EXAMPLES = {
    "info-bound-to-actual-tls-spki": ("getInfo", 200, None),
    "auth-challenge-created": ("createAuthChallenge", 201, None),
    "auth-session-created": ("createAuthSession", 201, None),
    "auth-session-revoked": ("revokeAuthSession", 200, None),
    "auth-rate-limited": ("createAuthChallenge", 429, "RATE_LIMITED"),
    "auth-challenge-expired": ("createAuthSession", 401, "AUTH_EXPIRED"),
    "auth-challenge-replayed": ("createAuthSession", 401, "AUTH_INVALID"),
    "catalog-page-bound-to-set-digest": ("listModels", 200, None),
    "catalog-invalid-cursor": ("listModels", 400, "INVALID_CURSOR"),
    "export-persisted-before-preparation": ("createExport", 202, None),
    "export-ready-status": ("getExport", 200, None),
    "export-manifest-page": ("getExportManifest", 200, None),
    "download-full-file": ("downloadExportFile", 200, None),
    "download-resumed-range": ("downloadExportFile", 206, None),
    "download-range-not-satisfiable": (
        "downloadExportFile",
        416,
        "TRANSFER_RANGE_NOT_SATISFIABLE",
    ),
    "export-release-idempotent": ("releaseExport", 200, None),
    "export-expired": ("getExport", 410, "TRANSFER_EXPIRED"),
    "transfer-placeholder-before-receive-task": ("createTransfer", 201, None),
    "commit-receipt-after-atomic-publish": ("commitTransfer", 200, None),
    "offset-conflict": (
        "uploadTransferChunk",
        409,
        "TRANSFER_OFFSET_CONFLICT",
    ),
    "transfer-reclaimed-by-owner": ("reclaimTransfer", 200, None),
    "transfer-canceled-before-commit": ("cancelTransfer", 200, None),
    "commit-response-lost-reconciled-by-receipt": ("getTransfer", 200, None),
    "transfer-payload-space-insufficient": (
        "uploadTransferChunk",
        507,
        "TRANSFER_STORAGE_LIMIT",
    ),
    "transfer-metadata-space-insufficient": (
        "createTransfer",
        507,
        "TRANSFER_STORAGE_LIMIT",
    ),
    "capability-not-yet-enabled": (
        "createTransfer",
        501,
        "REMOTE_CAPABILITY_UNAVAILABLE",
    ),
}

LOCAL_IPC_METHODS = {
    "pull.submit",
    "import.submit",
    "models.list",
    "targets.resolve",
    "model.show",
    "model.remove.plan",
    "model.remove",
    "tasks.list",
    "ids.list",
    "task.show",
    "task.watch",
    "task.cancel",
    "task.retry",
    "task.delete",
    "daemon.health",
}

CURRENT_REGISTRY_IDENTITY = {
    "application_id": 0x4D534831,
    "user_version": 2,
    "schema_version": "2",
    "fingerprint": "modelship-registry-v2-p24-remote-20261029",
}


class ContractError(RuntimeError):
    """Raised when a CLI contract invariant is violated."""


def reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ContractError(f"duplicate JSON object key: {key}")
        result[key] = value
    return result


def load_json(path: Path) -> Any:
    try:
        with path.open(encoding="utf-8") as handle:
            return json.load(handle, object_pairs_hook=reject_duplicate_keys)
    except (OSError, json.JSONDecodeError) as error:
        raise ContractError(
            f"cannot parse {path.relative_to(WORKSPACE)}: {error}"
        ) from error


def load_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except OSError as error:
        raise ContractError(
            f"cannot read {path.relative_to(WORKSPACE)}: {error}"
        ) from error


def load_toml(path: Path) -> dict[str, Any]:
    try:
        with path.open("rb") as handle:
            document = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise ContractError(
            f"cannot parse {path.relative_to(WORKSPACE)}: {error}"
        ) from error
    if not isinstance(document, dict):
        raise ContractError(f"{path.name} TOML root must be a table")
    return document


def cargo_metadata(target: str) -> dict[str, Any]:
    command = [
        "cargo",
        "metadata",
        "--locked",
        "--offline",
        "--filter-platform",
        target,
        "--format-version",
        "1",
    ]
    try:
        result = subprocess.run(
            command,
            cwd=WORKSPACE,
            capture_output=True,
            text=True,
            check=False,
            timeout=120,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ContractError(
            f"cannot inspect Cargo dependencies for {target}: {error}"
        ) from error
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip() or "unknown Cargo error"
        raise ContractError(f"Cargo metadata failed for {target}: {detail}")
    try:
        document = json.loads(result.stdout, object_pairs_hook=reject_duplicate_keys)
    except json.JSONDecodeError as error:
        raise ContractError(
            f"Cargo metadata returned invalid JSON for {target}"
        ) from error
    if not isinstance(document, dict):
        raise ContractError(f"Cargo metadata root must be an object for {target}")
    return document


def remote_direct_dependencies() -> list[dict[str, Any]]:
    root_manifest = load_toml(ROOT_CARGO_TOML_PATH)
    workspace = root_manifest.get("workspace", {})
    workspace_dependencies = workspace.get("dependencies", {})
    members = workspace.get("members")
    if (
        not isinstance(members, list)
        or not members
        or any(not isinstance(member, str) or not member for member in members)
    ):
        raise ContractError("workspace members must be a non-empty string list")

    placements: dict[str, list[str]] = {
        alias: [] for alias in EXPECTED_REMOTE_DIRECT_DEPENDENCIES
    }
    for member in members:
        if any(character in member for character in "*?["):
            raise ContractError(
                f"workspace member globs are unsupported by the dependency gate: {member}"
            )
        manifest_path = WORKSPACE / member / "Cargo.toml"
        manifest = load_toml(manifest_path)
        for table_name in REMOTE_DEPENDENCY_PLACEMENT_POLICY[
            "allowed_dependency_tables"
        ]:
            table = manifest.get(table_name, {})
            if not isinstance(table, dict):
                raise ContractError(
                    f"{manifest_path.relative_to(WORKSPACE)} {table_name} must be a table"
                )
            for alias in EXPECTED_REMOTE_DIRECT_DEPENDENCIES & set(table):
                if table[alias] != {"workspace": True}:
                    raise ContractError(
                        f"remote dependency {alias} in "
                        f"{manifest_path.relative_to(WORKSPACE)}:{table_name} "
                        "must use the workspace pin without local feature changes"
                    )
                placements[alias].append(f"{member}:{table_name}")

    missing = {alias for alias, locations in placements.items() if not locations}
    if missing:
        raise ContractError(
            f"workspace remote dependency placement differs: missing={sorted(missing)}"
        )

    records = []
    for alias in sorted(EXPECTED_REMOTE_DIRECT_DEPENDENCIES):
        declaration = workspace_dependencies.get(alias)
        if isinstance(declaration, str):
            declaration = {"version": declaration}
        if not isinstance(declaration, dict):
            raise ContractError(
                f"workspace dependency {alias} has an invalid declaration"
            )
        version = declaration.get("version")
        if not isinstance(version, str) or not re.fullmatch(r"=\d+\.\d+\.\d+", version):
            raise ContractError(f"remote dependency {alias} must use an exact version")
        features = declaration.get("features", [])
        if not isinstance(features, list) or any(
            not isinstance(feature, str) for feature in features
        ):
            raise ContractError(f"remote dependency {alias} features must be strings")
        records.append(
            {
                "name": declaration.get("package", alias),
                "version": version.removeprefix("="),
                "default_features": declaration.get("default-features", True),
                "features": sorted(features),
            }
        )
    return records


def cargo_lock_packages() -> dict[tuple[str, str, str], dict[str, Any]]:
    document = load_toml(CARGO_LOCK_PATH)
    records: dict[tuple[str, str, str], dict[str, Any]] = {}
    for package in document.get("package", []):
        source = package.get("source")
        if source is None:
            continue
        key = (package.get("name"), package.get("version"), source)
        if not all(isinstance(value, str) for value in key):
            raise ContractError(
                "Cargo.lock contains an invalid registry package identity"
            )
        if key in records:
            raise ContractError(
                f"Cargo.lock contains duplicate package identity: {key}"
            )
        records[key] = package
    return records


def remote_dependency_snapshot() -> dict[str, Any]:
    direct_dependencies = remote_direct_dependencies()
    direct_identities = {
        (dependency["name"], dependency["version"])
        for dependency in direct_dependencies
    }
    lock_packages = cargo_lock_packages()
    packages_by_id: dict[str, dict[str, Any]] = {}
    features_by_id: dict[str, set[str]] = {}

    for target in REMOTE_DEPENDENCY_TARGETS:
        metadata = cargo_metadata(target)
        package_index = {
            package["id"]: package for package in metadata.get("packages", [])
        }
        node_index = {
            node["id"]: node for node in metadata.get("resolve", {}).get("nodes", [])
        }
        roots = {
            package["id"]
            for package in metadata.get("packages", [])
            if (package.get("name"), package.get("version")) in direct_identities
            and package.get("source") is not None
        }
        root_identities = {
            (package_index[package_id]["name"], package_index[package_id]["version"])
            for package_id in roots
        }
        if root_identities != direct_identities:
            raise ContractError(
                f"Cargo metadata remote roots differ for {target}: "
                f"missing={sorted(direct_identities - root_identities)}, "
                f"extra={sorted(root_identities - direct_identities)}"
            )

        closure = set(roots)
        pending = list(roots)
        while pending:
            package_id = pending.pop()
            node = node_index.get(package_id)
            if node is None:
                raise ContractError(
                    f"Cargo metadata lacks dependency node {package_id}"
                )
            for dependency in node.get("deps", []):
                if dependency["pkg"] not in closure:
                    closure.add(dependency["pkg"])
                    pending.append(dependency["pkg"])

        for package_id in closure:
            package = package_index.get(package_id)
            node = node_index.get(package_id)
            if package is None or node is None:
                raise ContractError(
                    f"Cargo metadata has an incomplete package {package_id}"
                )
            if package.get("source") is None:
                raise ContractError(
                    f"remote dependency unexpectedly resolves to workspace package {package_id}"
                )
            previous = packages_by_id.setdefault(package_id, package)
            for field in ("name", "version", "source", "license", "rust_version"):
                if previous.get(field) != package.get(field):
                    raise ContractError(
                        f"Cargo metadata differs across targets for {package_id}: {field}"
                    )
            features_by_id.setdefault(package_id, set()).update(
                node.get("features", [])
            )

    resolved_packages = []
    for package_id, package in packages_by_id.items():
        source = package.get("source")
        if source != "registry+https://github.com/rust-lang/crates.io-index":
            raise ContractError(
                f"remote dependency is not from crates.io: {package_id}"
            )
        license_name = package.get("license")
        if not isinstance(license_name, str) or not license_name.strip():
            raise ContractError(
                f"remote dependency has no declared license: {package_id}"
            )
        lock_package = lock_packages.get(
            (package.get("name"), package.get("version"), source)
        )
        if lock_package is None:
            raise ContractError(
                f"remote dependency is absent from Cargo.lock: {package_id}"
            )
        checksum = lock_package.get("checksum")
        if not isinstance(checksum, str) or not re.fullmatch(r"[0-9a-f]{64}", checksum):
            raise ContractError(
                f"remote dependency has no valid checksum: {package_id}"
            )
        resolved_packages.append(
            {
                "name": package["name"],
                "version": package["version"],
                "checksum": checksum,
                "license": license_name,
                "rust_version": package.get("rust_version"),
                "enabled_features": sorted(features_by_id[package_id]),
            }
        )
    resolved_packages.sort(key=lambda package: (package["name"], package["version"]))
    return {
        "schema_version": "1",
        "scope": REMOTE_DEPENDENCY_SCOPE,
        "placement_policy": REMOTE_DEPENDENCY_PLACEMENT_POLICY,
        "targets": list(REMOTE_DEPENDENCY_TARGETS),
        "policy": REMOTE_DEPENDENCY_POLICY,
        "offline_asset": REMOTE_OFFLINE_ASSET_POLICY,
        "direct_dependencies": direct_dependencies,
        "resolved_packages": resolved_packages,
    }


def rust_version_tuple(value: str) -> tuple[int, int, int]:
    match = re.fullmatch(r"(\d+)\.(\d+)(?:\.(\d+))?", value)
    if match is None:
        raise ContractError(f"invalid declared Rust version: {value}")
    return tuple(int(part or "0") for part in match.groups())


def validate_remote_dependencies(document: Any) -> tuple[int, int]:
    if not isinstance(document, dict):
        raise ContractError("remote dependency contract root must be an object")
    expected = remote_dependency_snapshot()
    for field in (
        "schema_version",
        "scope",
        "placement_policy",
        "targets",
        "policy",
        "offline_asset",
        "direct_dependencies",
        "resolved_packages",
    ):
        if document.get(field) != expected[field]:
            raise ContractError(
                f"remote dependency contract differs from Cargo inputs: {field}"
            )
    if set(document) != set(expected):
        raise ContractError(
            "remote dependency contract contains unknown top-level fields"
        )

    forbidden = re.compile(
        r"\b(?:AGPL|GPL|LGPL|SSPL|BUSL)(?:-|\b)|Commons Clause|Proprietary",
        re.IGNORECASE,
    )
    toolchain = rust_version_tuple(REMOTE_DEPENDENCY_POLICY["rust_toolchain"])
    for package in document["resolved_packages"]:
        if forbidden.search(package["license"]):
            raise ContractError(
                "remote dependency has a forbidden license: "
                f"{package['name']} {package['license']}"
            )
        rust_version = package["rust_version"]
        if rust_version is not None and rust_version_tuple(rust_version) > toolchain:
            raise ContractError(
                f"remote dependency exceeds Rust {toolchain}: "
                f"{package['name']} requires {rust_version}"
            )
    return len(document["direct_dependencies"]), len(document["resolved_packages"])


def check_schema(path: Path, document: Any) -> dict[str, Any]:
    if not isinstance(document, dict):
        raise ContractError(f"{path.name} root must be an object")
    try:
        Draft202012Validator.check_schema(document)
    except SchemaError as error:
        raise ContractError(
            f"invalid Draft 2020-12 Schema {path.name}: {error.message}"
        ) from error
    return document


def schema_registry(*documents: dict[str, Any]) -> Registry:
    registry = Registry()
    for document in documents:
        identifier = document.get("$id")
        if not isinstance(identifier, str) or not identifier:
            raise ContractError("registered JSON Schema has no non-empty $id")
        registry = registry.with_resource(identifier, Resource.from_contents(document))
    return registry


def validation_details(
    validator: Draft202012Validator, document: Any, context: str
) -> None:
    errors = sorted(validator.iter_errors(document), key=lambda error: error.json_path)
    if errors:
        details = "; ".join(f"{error.json_path}: {error.message}" for error in errors)
        raise ContractError(f"{context} does not match the JSON Schema: {details}")


def require_exact_keys(value: dict[str, Any], expected: set[str], context: str) -> None:
    actual = set(value)
    if actual != expected:
        missing = sorted(expected - actual)
        extra = sorted(actual - expected)
        raise ContractError(f"{context} keys differ: missing={missing}, extra={extra}")


def schema_output_types(schema: dict[str, Any]) -> set[str]:
    output_types = set()
    definitions = schema.get("$defs", {})
    for index, branch in enumerate(schema.get("oneOf", [])):
        reference = branch.get("$ref")
        prefix = "#/$defs/"
        if not isinstance(reference, str) or not reference.startswith(prefix):
            raise ContractError(f"schema oneOf[{index}] is not a local $defs reference")
        definition_name = reference.removeprefix(prefix)
        try:
            output_type = definitions[definition_name]["properties"]["type"]["const"]
        except (KeyError, TypeError) as error:
            raise ContractError(
                f"schema envelope {definition_name} has no constant output type"
            ) from error
        if output_type in output_types:
            raise ContractError(f"schema output type is duplicated: {output_type}")
        output_types.add(output_type)
    return output_types


def classify_command(command: str) -> str:
    try:
        parts = shlex.split(command)
    except ValueError as error:
        raise ContractError(f"invalid example command {command!r}: {error}") from error
    if not parts or parts[0] != "modelship":
        raise ContractError(f"example command must start with modelship: {command!r}")

    arguments = [part for part in parts[1:] if part != "--json"]
    if not arguments:
        return "root"
    if arguments[0] in {"server", "remote"}:
        width = 3 if arguments[0:2] == ["server", "key"] else 2
        path = " ".join(arguments[:width])
        if path not in PATH_TYPES:
            raise ContractError(f"unknown example command path: {command!r}")
        return path
    if arguments[0] != "task":
        if arguments[0] not in {
            "config",
            "pull",
            "import",
            "list",
            "show",
            "remove",
            "push",
            "login",
            "logout",
        }:
            raise ContractError(f"unknown example command path: {command!r}")
        return arguments[0]
    actions = [
        action
        for action in ("watch", "cancel", "retry", "delete")
        if f"--{action}" in arguments[1:]
    ]
    if len(actions) > 1:
        raise ContractError(
            f"example task command has conflicting actions: {command!r}"
        )
    if actions:
        return f"task_{actions[0]}"
    return "task"


def walk_objects(value: Any):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from walk_objects(child)
    elif isinstance(value, list):
        for child in value:
            yield from walk_objects(child)


def validate_task_invariants(
    document: dict[str, Any], error_codes: set[str], context: str
) -> None:
    event_type = document["type"]
    if event_type in TERMINAL_EVENT_STATUS:
        actual_status = document["data"]["task"]["status"]
        expected_status = TERMINAL_EVENT_STATUS[event_type]
        if actual_status != expected_status:
            raise ContractError(
                f"{context} event {event_type} contains task status {actual_status!r}"
            )
    if event_type == "task_snapshot":
        status = document["data"]["task"]["status"]
        if status in TERMINAL_EVENT_STATUS.values():
            raise ContractError(
                f"{context} task_snapshot contains terminal status {status!r}"
            )

    for item in walk_objects(document):
        if {"task_id", "kind", "model_id", "status"} <= set(item):
            kind = item["kind"]
            status = item["status"]
            model_id = item["model_id"]
            if kind == "pull" and model_id is None:
                raise ContractError(
                    f"{context} pull task {item['task_id']} has null model_id"
                )
            if kind == "import" and status == "completed" and model_id is None:
                raise ContractError(
                    f"{context} completed import task {item['task_id']} has null model_id"
                )
            if (
                status in TERMINAL_EVENT_STATUS.values()
                and item.get("finished_at") is None
            ):
                raise ContractError(
                    f"{context} terminal task {item['task_id']} has no finished_at"
                )
            failure = item.get("error")
            if status == "failed" and not isinstance(failure, dict):
                raise ContractError(
                    f"{context} failed task {item['task_id']} has no error"
                )
            if isinstance(failure, dict):
                code = failure.get("code")
                if code not in error_codes:
                    raise ContractError(
                        f"{context} task error code is not cataloged: {code!r}"
                    )
                if failure.get("retryable") != item.get("retryable"):
                    raise ContractError(
                        f"{context} task and failure retryable values do not match"
                    )


def validate_examples(
    examples_document: Any,
    validator: Draft202012Validator,
    schema_types: set[str],
    error_codes: set[str],
    schema_version: str,
) -> tuple[int, set[str], set[str]]:
    if not isinstance(examples_document, dict):
        raise ContractError("examples root must be an object")
    require_exact_keys(examples_document, {"schema_version", "examples"}, "examples")
    if examples_document["schema_version"] != schema_version or not isinstance(
        examples_document["examples"], list
    ):
        raise ContractError(
            f'examples must contain schema_version "{schema_version}" '
            "and an examples array"
        )

    names = set()
    seen_types = set()
    seen_paths = set()
    for index, example in enumerate(examples_document["examples"]):
        context = f"example[{index}]"
        if not isinstance(example, dict):
            raise ContractError(f"{context} must be an object")
        require_exact_keys(example, {"name", "command", "stream", "document"}, context)
        name = example["name"]
        if not isinstance(name, str) or not name or name in names:
            raise ContractError(f"{context} has an invalid or duplicate name: {name!r}")
        names.add(name)
        context = f"example {name!r}"

        command_path = classify_command(example["command"])
        stream = example["stream"]
        document = example["document"]
        if type(stream) is not bool or not isinstance(document, dict):
            raise ContractError(
                f"{context} stream must be boolean and document must be an object"
            )

        validation_errors = sorted(
            validator.iter_errors(document), key=lambda error: error.json_path
        )
        if validation_errors:
            details = "; ".join(
                f"{error.json_path}: {error.message}" for error in validation_errors
            )
            raise ContractError(f"{context} does not match the JSON Schema: {details}")

        output_type = document["type"]
        if output_type not in schema_types:
            raise ContractError(f"{context} uses unknown output type {output_type!r}")
        expected_stream = output_type in STREAM_TYPES
        if output_type != "error" and stream != expected_stream:
            raise ContractError(
                f"{context} stream={stream} but type {output_type!r} requires {expected_stream}"
            )
        if output_type != "error" and output_type not in PATH_TYPES[command_path]:
            raise ContractError(
                f"{context} type {output_type!r} is invalid for command path {command_path!r}"
            )

        if output_type == "error":
            code = document["error"]["code"]
            if code not in error_codes:
                raise ContractError(f"{context} error code is not cataloged: {code!r}")
        validate_task_invariants(document, error_codes, context)
        seen_types.add(output_type)
        seen_paths.add(command_path)

    return len(names), seen_types, seen_paths


def validate_error_catalog(document: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(document, dict):
        raise ContractError("error catalog v2 root must be an object")
    require_exact_keys(document, {"schema_version", "errors"}, "error catalog v2")
    if document["schema_version"] != "2" or not isinstance(document["errors"], list):
        raise ContractError('error catalog v2 must use schema_version "2"')

    entries: dict[str, dict[str, Any]] = {}
    expected_keys = {
        "code",
        "exit_code",
        "default_retryable",
        "category",
        "http_status",
        "retry_strategy",
        "meaning",
    }
    for index, item in enumerate(document["errors"]):
        context = f"error catalog v2 item {index}"
        if not isinstance(item, dict):
            raise ContractError(f"{context} must be an object")
        require_exact_keys(item, expected_keys, context)
        code = item["code"]
        if not isinstance(code, str) or not code or code in entries:
            raise ContractError(f"{context} has invalid or duplicate code {code!r}")
        if type(item["exit_code"]) is not int or item["exit_code"] not in {1, 2, 3}:
            raise ContractError(f"{code} has invalid CLI exit code")
        if type(item["default_retryable"]) is not bool:
            raise ContractError(f"{code} default_retryable must be boolean")
        status = item["http_status"]
        if (
            status is not None
            and (type(status) is not int or not 400 <= status <= 599)
            and (code != "REMOTE_COMMIT_UNKNOWN" or status != 202)
        ):
            raise ContractError(f"{code} has invalid HTTP status {status!r}")
        for field in ("category", "retry_strategy", "meaning"):
            if not isinstance(item[field], str) or not item[field]:
                raise ContractError(f"{code} {field} must be a non-empty string")
        entries[code] = item

    if {entry["exit_code"] for entry in entries.values()} != {1, 2, 3}:
        raise ContractError("error catalog must cover exit codes 1, 2 and 3")
    return entries


def validate_output_examples(
    examples: Any,
    validator: Draft202012Validator,
    error_catalog: dict[str, dict[str, Any]],
) -> int:
    count, types, paths = validate_examples(
        examples, validator, EXPECTED_OUTPUT_TYPES, set(error_catalog), "2"
    )
    if types != EXPECTED_OUTPUT_TYPES:
        raise ContractError(
            f"current output example types differ: missing={sorted(EXPECTED_OUTPUT_TYPES - types)}, "
            f"extra={sorted(types - EXPECTED_OUTPUT_TYPES)}"
        )
    required_paths = {
        "root",
        "pull",
        "import",
        "show",
        "remove",
        "task",
        "task_watch",
        "task_cancel",
        "task_retry",
        "task_delete",
    }
    if missing := required_paths - paths:
        raise ContractError(
            f"current output examples omit local command paths: {sorted(missing)}"
        )
    for example in examples["examples"]:
        document = example["document"]
        if document["type"] == "error":
            error = document["error"]
            if error["retryable"] != error_catalog[error["code"]]["default_retryable"]:
                raise ContractError(
                    f"{example['name']} retryable differs from the error catalog"
                )
    return count


def validate_model_list_v3(examples: Any, validator: Draft202012Validator) -> int:
    if not isinstance(examples, dict):
        raise ContractError("model_list v3 examples root must be an object")
    require_exact_keys(
        examples, {"schema_version", "examples"}, "model_list v3 examples"
    )
    if examples["schema_version"] != "3" or not isinstance(examples["examples"], list):
        raise ContractError("model_list v3 examples must use schema_version 3")

    names: set[str] = set()
    sources: set[str] = set()
    modes: set[str] = set()
    states: set[str] = set()
    for index, example in enumerate(examples["examples"]):
        context = f"model_list v3 example[{index}]"
        if not isinstance(example, dict):
            raise ContractError(f"{context} must be an object")
        require_exact_keys(example, {"name", "command", "document"}, context)
        name = example["name"]
        if not isinstance(name, str) or not name or name in names:
            raise ContractError(f"{context} has invalid or duplicate name {name!r}")
        names.add(name)
        validation_details(validator, example["document"], f"model_list v3 {name!r}")
        data = example["document"]["data"]
        modes.add(data["scope"])
        sources.update(item["source"] for item in data["items"])
        states.update(item["state"] for item in data["items"])
        if data["scope"] == "remote" and "--remote" not in example["command"]:
            raise ContractError(f"{context} remote scope must use --remote")
    required_names = {
        "hub-only-local-catalog",
        "local-only-local-catalog",
        "remote-peer-catalog",
        "mixed-local-catalog",
        "model-list-availability",
    }
    if names != required_names:
        raise ContractError(
            f"model_list v3 coverage differs: missing={sorted(required_names - names)}, "
            f"extra={sorted(names - required_names)}"
        )
    if sources != {"huggingface", "modelscope", "local", "modelship"} or modes != {
        "local",
        "remote",
    }:
        raise ContractError(
            f"model_list v3 source/scope coverage differs: sources={sources}, scopes={modes}"
        )
    if states != {"ready", "pending", "missing"}:
        raise ContractError(
            f"current model_list availability coverage differs: {states}"
        )
    return len(names)


def validate_remote_commands(document: Any, output_types: set[str]) -> int:
    if not isinstance(document, dict):
        raise ContractError("remote command contract root must be an object")
    require_exact_keys(
        document,
        {
            "schema_version",
            "commands",
            "remote_selection",
            "shorthand_resolution",
            "alias",
            "endpoint",
        },
        "remote command contract",
    )
    if document["schema_version"] != "1" or not isinstance(document["commands"], list):
        raise ContractError("remote command contract must use schema_version 1")
    commands: dict[str, str] = {}
    for index, command in enumerate(document["commands"]):
        context = f"remote command[{index}]"
        if not isinstance(command, dict):
            raise ContractError(f"{context} must be an object")
        require_exact_keys(
            command,
            {
                "path",
                "implementation_phase",
                "positionals",
                "options",
                "defaults",
                "conflicts",
                "output_types",
                "non_interactive",
            },
            context,
        )
        path = command["path"]
        if not isinstance(path, str) or not path or path in commands:
            raise ContractError(f"{context} has invalid or duplicate path {path!r}")
        commands[path] = command["implementation_phase"]
        if len(command["options"]) != len(set(command["options"])):
            raise ContractError(f"{context} has duplicate options")
        for output_type in command["output_types"]:
            if output_type not in output_types | {"model_list", "secret_text_only"}:
                raise ContractError(
                    f"{context} references unknown output type {output_type!r}"
                )
        legacy_surface = LOCAL_COMMAND_SURFACE.get(path)
        if legacy_surface is not None:
            missing_options = legacy_surface["options"] - set(command["options"])
            missing_outputs = legacy_surface["output_types"] - set(
                command["output_types"]
            )
            if missing_options or missing_outputs:
                raise ContractError(
                    f"{context} drops accepted command behavior: "
                    f"options={sorted(missing_options)}, "
                    f"outputs={sorted(missing_outputs)}"
                )
    if commands != EXPECTED_REMOTE_COMMANDS:
        raise ContractError(
            f"remote command/phase matrix differs: expected={EXPECTED_REMOTE_COMMANDS}, "
            f"actual={commands}"
        )
    if document["shorthand_resolution"].get("two_segment_model") != "always_hub_pull":
        raise ContractError("two-segment model references must remain Hub pulls")
    if document["shorthand_resolution"] != {
        "two_segment_model": "always_hub_pull",
        "alias_three_segment": "rejected_without_compatibility_fallback",
        "authority_three_segment": "rejected_without_compatibility_fallback",
        "colon_peer": "remote_alias_or_full_node_id_prefix",
        "https_url": "remote_root_path_plus_exactly_two_model_segments",
        "explicit_remote_wins": False,
        "automatic_endpoint_failover": False,
        "automatic_hub_fallback_from_remote": False,
    }:
        raise ContractError("peer shorthand must use colon prefixes, not slash forms")
    if document["remote_selection"] != {
        "option": "--remote",
        "meaning": "remote_service_for_this_operation",
        "builtin_hubs": ["modelscope", "huggingface"],
        "builtin_matching": "exact_lowercase",
        "pull_builtin": "existing_hub_pull_with_explicit_source",
        "pull_builtin_model": "unprefixed_hub_ref_with_optional_revision",
        "pull_builtin_revision_slashes": "parse_as_hub_ref_before_peer_shorthand",
        "pull_peer": "existing_remote_pull_with_literal_model_name",
        "pull_default": "preserve_source_order_and_colon_peer_shorthand",
        "push_builtin_error": "INVALID_ARGUMENT",
        "push_builtin_side_effects": "reject_before_task_or_peer_auth",
        "duplicate_hub_source_error": "INVALID_ARGUMENT",
        "invalid_hub_model_error": "INVALID_MODEL_REF",
        "peer_upload_capability_error": "REMOTE_CAPABILITY_UNAVAILABLE",
        "explicit_service_fallback": False,
        "infer_hub_from_endpoint": False,
        "other_commands": "unchanged",
    }:
        raise ContractError(
            "unified remote selection must preserve Hub/peer boundaries"
        )
    pull = next(
        command for command in document["commands"] if command["path"] == "pull"
    )
    if pull["options"] != ["--remote", "--to", "--replace", "--background"] or (
        pull["conflicts"]
        != [
            ["--remote", "remote_shorthand_in_MODEL"],
            ["--remote=builtin_hub", "hub_source_prefix_in_MODEL"],
        ]
    ):
        raise ContractError("pull must reject shorthand and duplicate Hub selectors")
    push = next(
        command for command in document["commands"] if command["path"] == "push"
    )
    if push["positionals"] != ["MODEL_TARGET?", "REMOTE?"] or (
        push["options"] != ["--model-id", "--remote", "--background"]
        or push["conflicts"]
        != [
            ["MODEL_TARGET", "--model-id"],
            ["REMOTE", "--remote"],
            "requires_exactly_one:MODEL_TARGET|--model-id",
            "requires_exactly_one:REMOTE|--remote",
        ]
    ):
        raise ContractError("push must require one local model and one remote selector")
    endpoint = document["endpoint"]
    if endpoint.get("schemes") != ["https"] or endpoint.get("default_port") != 443:
        raise ContractError("remote endpoints must freeze HTTPS and default port 443")
    return len(commands)


def validate_remote_config(
    schema: dict[str, Any],
    examples: Any,
    validator: Draft202012Validator,
) -> dict[str, int]:
    if not isinstance(examples, dict):
        raise ContractError("remote config examples root must be an object")
    require_exact_keys(
        examples, {"schema_version", "examples"}, "remote config examples"
    )
    if examples["schema_version"] != "1" or not isinstance(examples["examples"], list):
        raise ContractError("remote config examples must use schema_version 1")

    names: set[str] = set()
    for index, example in enumerate(examples["examples"]):
        context = f"remote config example[{index}]"
        if not isinstance(example, dict):
            raise ContractError(f"{context} must be an object")
        require_exact_keys(example, {"name", "command", "document"}, context)
        name = example["name"]
        if not isinstance(name, str) or not name or name in names:
            raise ContractError(f"{context} has invalid or duplicate name {name!r}")
        names.add(name)
        validation_details(validator, example["document"], f"remote config {name!r}")

    properties = schema.get("$defs", {}).get("limits", {}).get("properties", {})
    if not properties or set(properties) != set(
        schema["$defs"]["limits"].get("required", [])
    ):
        raise ContractError("remote limits must require every frozen property")
    limits: dict[str, int] = {}
    for name, value_schema in properties.items():
        value = value_schema.get("const")
        if type(value) is not int or value <= 0:
            raise ContractError(f"remote limit {name} must be a positive integer const")
        limits[name] = value
    if (
        limits["per_task_file_concurrency"] != 1
        or limits["per_task_chunk_concurrency"] != 1
    ):
        raise ContractError(
            "P23 must freeze sequential file and chunk transfer per task"
        )
    if limits["reserved_control_requests"] >= limits["control_requests"]:
        raise ContractError(
            "reserved control capacity must be below total control capacity"
        )
    if limits["metadata_max_bytes"] != 128 * 1024 * 1024:
        raise ContractError("metadata reservation maximum must remain 128 MiB")
    return limits


def encode_manifest_page(document: dict[str, Any], domain: bytes) -> bytes:
    operation_id = document["operation_id"].encode()
    encoded = bytearray(domain)
    encoded.extend(struct.pack(">H", len(operation_id)))
    encoded.extend(operation_id)
    encoded.extend(struct.pack(">I", document["page_index"]))
    encoded.extend(struct.pack(">B", int(document["final_page"])))
    encoded.extend(struct.pack(">Q", document["total_files"]))
    encoded.extend(struct.pack(">Q", document["total_size_bytes"]))
    encoded.extend(bytes.fromhex(document["content_digest"]))
    encoded.extend(struct.pack(">H", len(document["items"])))
    for item in document["items"]:
        path = item["relative_path"].encode()
        encoded.extend(struct.pack(">Q", item["file_index"]))
        encoded.extend(struct.pack(">I", len(path)))
        encoded.extend(path)
        encoded.extend(struct.pack(">Q", item["size_bytes"]))
        encoded.extend(bytes.fromhex(item["sha256"]))
    return bytes(encoded)


def local_snapshot_digest(items: list[dict[str, Any]]) -> str:
    digest = hashlib.sha256(b"modelship-local-snapshot-v1\0")
    previous: bytes | None = None
    for item in items:
        path = item["relative_path"].encode()
        if previous is not None and path <= previous:
            raise ContractError("manifest files must be bytewise sorted and unique")
        previous = path
        digest.update(struct.pack(">Q", len(path)))
        digest.update(path)
        digest.update(struct.pack(">Q", item["size_bytes"]))
        digest.update(bytes.fromhex(item["sha256"]))
    return digest.hexdigest()


def validate_manifest(
    examples: Any,
    validator: Draft202012Validator,
    limits: dict[str, int],
) -> tuple[int, str]:
    if not isinstance(examples, dict):
        raise ContractError("manifest examples root must be an object")
    require_exact_keys(
        examples, {"schema_version", "encoding", "examples"}, "manifest examples"
    )
    if examples["schema_version"] != "1" or not isinstance(examples["examples"], list):
        raise ContractError("manifest examples must use schema_version 1")
    encoding = examples["encoding"]
    domain = bytes.fromhex(encoding["domain_hex"])
    if domain != b"modelship-remote-manifest-page-v1\0":
        raise ContractError("manifest page digest domain differs from v1")

    names: set[str] = set()
    pages: list[dict[str, Any]] = []
    for index, example in enumerate(examples["examples"]):
        context = f"manifest example[{index}]"
        if not isinstance(example, dict):
            raise ContractError(f"{context} must be an object")
        require_exact_keys(example, {"name", "encoded_page_hex", "document"}, context)
        name = example["name"]
        if not isinstance(name, str) or not name or name in names:
            raise ContractError(f"{context} has invalid or duplicate name {name!r}")
        names.add(name)
        document = example["document"]
        validation_details(validator, document, f"manifest example {name!r}")
        encoded = encode_manifest_page(document, domain)
        if encoded.hex() != example["encoded_page_hex"]:
            raise ContractError(f"manifest example {name!r} encoded bytes differ")
        if hashlib.sha256(encoded).hexdigest() != document["page_digest"]:
            raise ContractError(f"manifest example {name!r} page digest differs")
        if len(encoded) > limits["manifest_page_bytes"]:
            raise ContractError(f"manifest example {name!r} exceeds page byte limit")
        for item in document["items"]:
            if len(item["relative_path"].encode()) > limits["path_bytes"]:
                raise ContractError(
                    f"manifest path exceeds the UTF-8 byte limit: {item['relative_path']}"
                )
        pages.append(document)

    pages.sort(key=lambda page: page["page_index"])
    if [page["page_index"] for page in pages] != list(range(len(pages))):
        raise ContractError("manifest examples must cover contiguous pages from zero")
    if not pages[-1]["final_page"] or any(page["final_page"] for page in pages[:-1]):
        raise ContractError("only the last manifest example page may be final")
    operation_ids = {page["operation_id"] for page in pages}
    content_digests = {page["content_digest"] for page in pages}
    totals = {(page["total_files"], page["total_size_bytes"]) for page in pages}
    if len(operation_ids) != 1 or len(content_digests) != 1 or len(totals) != 1:
        raise ContractError("manifest pages disagree on immutable metadata")
    items = [item for page in pages for item in page["items"]]
    total_files, total_size = next(iter(totals))
    if (
        len(items) != total_files
        or sum(item["size_bytes"] for item in items) != total_size
    ):
        raise ContractError("manifest examples disagree with file or byte totals")
    if [item["file_index"] for item in items] != list(range(total_files)):
        raise ContractError("manifest file indexes must be contiguous from zero")
    digest = local_snapshot_digest(items)
    if content_digests != {digest}:
        raise ContractError("manifest content digest differs from local snapshot v1")

    schema_probe = pages[0]
    for invalid_path in (
        "/absolute",
        ".",
        "..",
        "./file",
        "../file",
        "directory/./file",
        "directory/../file",
        "directory//file",
        "nul\x00file",
    ):
        probe = {
            **schema_probe,
            "items": [{**schema_probe["items"][0], "relative_path": invalid_path}],
        }
        if validator.is_valid(probe):
            raise ContractError(f"manifest schema accepts unsafe path {invalid_path!r}")
    for valid_path in (".hidden", "directory/.hidden"):
        probe = {
            **schema_probe,
            "items": [{**schema_probe["items"][0], "relative_path": valid_path}],
        }
        if not validator.is_valid(probe):
            raise ContractError(
                f"manifest schema rejects valid hidden path {valid_path!r}"
            )
    return len(names), digest


def parse_identity_frame(message: bytes) -> tuple[int, dict[int, bytes]]:
    if len(message) < 8 or message[:4] != b"MSRP" or message[4] != 1:
        raise ContractError("identity vector has an invalid frame header")
    proof_kind = message[5]
    field_count = int.from_bytes(message[6:8], "big")
    offset = 8
    fields: dict[int, bytes] = {}
    for _ in range(field_count):
        if offset + 6 > len(message):
            raise ContractError("identity vector has a truncated field header")
        tag = int.from_bytes(message[offset : offset + 2], "big")
        length = int.from_bytes(message[offset + 2 : offset + 6], "big")
        offset += 6
        if tag in fields or offset + length > len(message):
            raise ContractError("identity vector has duplicate or truncated fields")
        fields[tag] = message[offset : offset + length]
        offset += length
    if offset != len(message) or set(fields) != set(range(1, field_count + 1)):
        raise ContractError("identity vector has trailing bytes or noncanonical tags")
    return proof_kind, fields


def validate_identity(document: Any) -> tuple[int, dict[str, Any]]:
    if not isinstance(document, dict):
        raise ContractError("remote identity root must be an object")
    require_exact_keys(
        document,
        {
            "schema_version",
            "algorithms",
            "framing",
            "proofs",
            "connection_requirements",
            "test_vectors",
        },
        "remote identity",
    )
    if document["schema_version"] != "1":
        raise ContractError("remote identity must use schema_version 1")
    requirements = document["connection_requirements"]
    required_security = {
        "credential_before_tls_trust": False,
        "credential_before_info_proof": False,
        "automatic_redirects": False,
        "cross_authority_credential_forwarding": False,
        "verify_each_new_tls_connection": True,
        "reverify_before_accepting_changed_spki": True,
        "tls_termination_proxy": False,
        "tcp_tls_passthrough": True,
    }
    if requirements != required_security:
        raise ContractError("remote identity connection requirements differ from P23")

    names: set[str] = set()
    vectors: dict[str, Any] = {}
    for vector in document["test_vectors"]:
        name = vector.get("name")
        if not isinstance(name, str) or not name or name in names:
            raise ContractError(
                f"identity vector has invalid or duplicate name {name!r}"
            )
        names.add(name)
        message = bytes.fromhex(vector["message_hex"])
        if hashlib.sha256(message).hexdigest() != vector["message_sha256"]:
            raise ContractError(f"identity vector {name} message digest differs")
        public_key = bytes.fromhex(vector["public_key_hex"])
        if (
            len(public_key) != 32
            or len(bytes.fromhex(vector["test_only_private_seed_hex"])) != 32
        ):
            raise ContractError(f"identity vector {name} key length differs")
        node_id = "node_" + hashlib.sha256(public_key).hexdigest()
        if node_id != vector["node_id"]:
            raise ContractError(f"identity vector {name} node ID differs")
        proof_kind, fields = parse_identity_frame(message)
        expected_kind = document["framing"]["proof_kind"][vector["proof_kind"]]
        if proof_kind != expected_kind:
            raise ContractError(f"identity vector {name} proof kind differs")
        if fields[4 if proof_kind == 1 else 3].hex() != node_id.removeprefix("node_"):
            raise ContractError(f"identity vector {name} framed node digest differs")
        if fields[6 if proof_kind == 1 else 5].hex() != vector["tls_spki_sha256"]:
            raise ContractError(f"identity vector {name} framed TLS SPKI differs")
        if len(bytes.fromhex(vector["signature_hex"])) != 64:
            raise ContractError(f"identity vector {name} signature length differs")
        vectors[vector["proof_kind"]] = vector
    if set(vectors) != {"info", "login"}:
        raise ContractError("identity vectors must cover info and login proofs")
    return len(names), vectors


def ipc_schema_methods(schema: dict[str, Any]) -> set[str]:
    methods: set[str] = set()
    definitions = schema.get("$defs", {})
    for branch in schema.get("oneOf", []):
        reference = branch.get("$ref", "")
        prefix = "#/$defs/"
        if not reference.startswith(prefix):
            raise ContractError(
                "IPC v8 oneOf entries must be local definition references"
            )
        definition = definitions.get(reference.removeprefix(prefix), {})
        method_schema: Any = None
        for item in definition.get("allOf", []):
            candidate = item.get("properties", {}).get("method")
            if candidate:
                method_schema = candidate
        if not isinstance(method_schema, dict):
            raise ContractError(
                f"IPC definition {reference} has no method discriminator"
            )
        candidates = (
            [method_schema["const"]]
            if "const" in method_schema
            else method_schema.get("enum", [])
        )
        for method in candidates:
            if not isinstance(method, str) or not method or method in methods:
                raise ContractError(
                    f"IPC v8 has invalid or duplicate method {method!r}"
                )
            methods.add(method)
    return methods


def validate_ipc(
    schema: dict[str, Any],
    examples: Any,
    validator: Draft202012Validator,
    limits: dict[str, int],
) -> tuple[int, int]:
    if schema["$defs"]["base"]["properties"]["protocol_version"] != {"const": 8}:
        raise ContractError("current IPC requests must require protocol version 8")
    if "x-modelship-inherits-ipc-version" in schema:
        raise ContractError("current IPC contract must not depend on a retired version")
    if schema.get("x-modelship-max-frame-bytes") != limits["control_json_bytes"]:
        raise ContractError("IPC frame limit differs from remote config")
    if schema.get("x-modelship-max-page-items") != limits["manifest_items_per_page"]:
        raise ContractError("IPC page limit differs from remote config")
    methods = ipc_schema_methods(schema)
    capabilities = schema.get("x-modelship-capabilities")
    if not isinstance(capabilities, dict):
        raise ContractError(
            "current IPC capability matrix must be included in its schema"
        )
    require_exact_keys(
        capabilities,
        {
            "protocol_version",
            "compatibility",
            "local_methods",
            "capabilities",
            "disabled_method_error",
            "secret_fields",
            "secret_persistence",
            "max_frame_bytes",
            "max_page_items",
        },
        "current IPC capabilities",
    )
    if (
        capabilities["protocol_version"] != 8
        or set(capabilities["local_methods"]) != LOCAL_IPC_METHODS
    ):
        raise ContractError("current IPC version/local method coverage differs")
    if capabilities["compatibility"] != {
        "mismatched_protocol_error": "PROTOCOL_VERSION_MISMATCH",
        "downgrade": False,
        "dual_stack": False,
    }:
        raise ContractError("current IPC mismatch policy differs")
    capability_methods: set[str] = set()
    names: set[str] = set()
    for capability in capabilities["capabilities"]:
        require_exact_keys(capability, {"name", "methods"}, "IPC capability")
        if capability["name"] in names or not capability["methods"]:
            raise ContractError(
                "IPC capability names must be unique and methods non-empty"
            )
        names.add(capability["name"])
        for method in capability["methods"]:
            if method in capability_methods:
                raise ContractError(
                    f"IPC method appears in multiple capabilities: {method}"
                )
            capability_methods.add(method)
    if names != {
        "server_info",
        "auth",
        "peer_catalog",
        "remote_pull",
        "remote_push",
        "configuration",
    }:
        raise ContractError("current IPC capability names differ")
    if capability_methods != methods or methods & LOCAL_IPC_METHODS:
        raise ContractError("current IPC schema/capability method coverage differs")
    source = load_text(WORKSPACE / "crates/modelship-core/src/v1/ipc.rs")
    method_enum = re.search(r"pub enum IpcMethod \{(.*?)\n\}", source, re.DOTALL)
    if method_enum is None:
        raise ContractError("cannot find current Rust IPC method declarations")
    rust_methods = set(
        re.findall(r'#\[serde\(rename = "([^"]+)"\)\]', method_enum.group(1))
    )
    if rust_methods != methods | LOCAL_IPC_METHODS:
        raise ContractError(
            "current IPC contract and closed Rust DTO method sets differ"
        )
    if capabilities["disabled_method_error"] != "REMOTE_CAPABILITY_UNAVAILABLE":
        raise ContractError("IPC disabled method error differs")
    if capabilities["secret_persistence"] is not False:
        raise ContractError("IPC secrets must not be persisted in request payloads")
    if (
        capabilities["max_frame_bytes"] != limits["control_json_bytes"]
        or capabilities["max_page_items"] != limits["manifest_items_per_page"]
    ):
        raise ContractError("IPC capability limits differ from remote config")
    if set(capabilities["secret_fields"]) != {
        "server.start.params.bootstrap_key",
        "server.key.rotate.params.bootstrap_key",
        "auth.login.params.bootstrap_key",
    }:
        raise ContractError("IPC secret field list differs")
    require_exact_keys(examples, {"schema_version", "examples"}, "current IPC examples")
    if examples["schema_version"] != "8" or not isinstance(examples["examples"], list):
        raise ContractError("current IPC examples must use schema_version 8")
    seen: set[str] = set()
    for example in examples["examples"]:
        require_exact_keys(example, {"name", "request"}, "current IPC example")
        name = example["name"]
        if not isinstance(name, str) or not name or name in seen:
            raise ContractError(
                "current IPC example names must be non-empty and unique"
            )
        seen.add(name)
        validation_details(
            validator, example["request"], f"current IPC example {name!r}"
        )
    if seen != {
        "server-first-start",
        "login-with-pinned-spki",
        "remote-pull-persisted-before-export",
        "push-persisted-before-preparation",
        "config-read",
        "peer-source-priority",
    }:
        raise ContractError(
            "current IPC examples omit accepted remote/configuration scenarios"
        )
    return len(seen), len(methods | LOCAL_IPC_METHODS)


def resolve_local_reference(document: dict[str, Any], reference: str) -> Any:
    if not reference.startswith("#/"):
        raise ContractError(f"expected a local JSON reference, found {reference!r}")
    value: Any = document
    for raw_token in reference[2:].split("/"):
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(value, dict) and token in value:
            value = value[token]
        elif isinstance(value, list) and re.fullmatch(r"0|[1-9][0-9]*", token):
            index = int(token)
            if index >= len(value):
                raise ContractError(f"unresolvable local JSON reference {reference!r}")
            value = value[index]
        else:
            raise ContractError(f"unresolvable local JSON reference {reference!r}")
    return value


def openapi_operations(document: dict[str, Any]):
    methods = {"get", "post", "put", "delete", "patch"}
    for path, path_item in document.get("paths", {}).items():
        if not isinstance(path_item, dict):
            raise ContractError(f"OpenAPI path {path!r} must be an object")
        for method, operation in path_item.items():
            if method in methods:
                if not isinstance(operation, dict):
                    raise ContractError(f"OpenAPI {method} {path} must be an object")
                yield path, method, operation


def response_definition(
    openapi: dict[str, Any], operation: dict[str, Any], status: int
) -> dict[str, Any]:
    response = operation.get("responses", {}).get(str(status))
    if not isinstance(response, dict):
        raise ContractError(
            f"OpenAPI operation {operation.get('operationId')} has no response {status}"
        )
    if "$ref" in response:
        response = resolve_local_reference(openapi, response["$ref"])
    if not isinstance(response, dict):
        raise ContractError("OpenAPI response must be an object")
    return response


def response_schema(
    openapi: dict[str, Any], operation: dict[str, Any], status: int
) -> dict[str, Any]:
    response = response_definition(openapi, operation, status)
    try:
        schema = response["content"]["application/json"]["schema"]
    except (KeyError, TypeError) as error:
        raise ContractError(
            f"OpenAPI operation {operation.get('operationId')} response {status} "
            "has no application/json schema"
        ) from error
    if not isinstance(schema, dict):
        raise ContractError("OpenAPI response schema must be an object")
    return schema


def validate_remote_api(
    openapi: Any,
    examples: Any,
    error_catalog: dict[str, dict[str, Any]],
    manifest_schema: dict[str, Any],
    manifest_examples: dict[str, Any],
    limits: dict[str, int],
    identity_vectors: dict[str, Any],
) -> tuple[int, int]:
    if not isinstance(openapi, dict):
        raise ContractError("remote API OpenAPI root must be an object")
    if openapi.get("openapi") != "3.1.0" or openapi.get("jsonSchemaDialect") != (
        "https://json-schema.org/draft/2020-12/schema"
    ):
        raise ContractError("remote API must use OpenAPI 3.1 and JSON Schema 2020-12")
    capability_phases = {
        item["name"]: item["enabled_phase"]
        for item in openapi.get("x-modelship-capabilities", [])
    }
    if capability_phases != EXPECTED_API_CAPABILITY_PHASES:
        raise ContractError(f"remote API capability phases differ: {capability_phases}")
    transport = openapi.get("x-modelship-transport")
    if transport != {
        "http_versions": ["1.1"],
        "tls_termination": "modelship_listener",
        "tcp_tls_passthrough": True,
        "tls_termination_proxy": False,
        "automatic_redirects": False,
        "max_control_json_bytes": limits["control_json_bytes"],
        "max_upload_request_bytes": limits["chunk_bytes"],
    }:
        raise ContractError("remote API transport contract differs from P23 limits")
    if openapi.get("security") != [{"bearerAuth": []}]:
        raise ContractError("remote API must default to bearer authentication")

    schema_wrapper = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://modelship.dev/schemas/remote-api-v1.openapi.json",
        "$defs": openapi.get("components", {}).get("schemas", {}),
        "components": openapi.get("components", {}),
    }
    check_schema(REMOTE_API_PATH, schema_wrapper)
    registry = schema_registry(manifest_schema)
    for name in schema_wrapper["$defs"]:
        probe = dict(schema_wrapper)
        probe["$ref"] = f"#/components/schemas/{name}"
        try:
            list(Draft202012Validator(probe, registry=registry).iter_errors(None))
        except Exception as error:
            raise ContractError(
                f"remote API schema {name} has an invalid reference: {error}"
            ) from error

    operations: dict[str, dict[str, Any]] = {}
    unauthenticated = {
        "getInfo",
        "createAuthChallenge",
        "createAuthSession",
        "revokeAuthSession",
    }
    for path, method, operation in openapi_operations(openapi):
        operation_id = operation.get("operationId")
        if (
            not isinstance(operation_id, str)
            or not operation_id
            or operation_id in operations
        ):
            raise ContractError(
                f"OpenAPI {method} {path} has invalid or duplicate operationId {operation_id!r}"
            )
        operations[operation_id] = operation
        capability = operation.get("x-modelship-capability")
        if capability not in capability_phases:
            raise ContractError(
                f"OpenAPI {operation_id} has unknown capability {capability!r}"
            )
        if (operation.get("security") == []) != (operation_id in unauthenticated):
            raise ContractError(
                f"OpenAPI {operation_id} has the wrong authentication policy"
            )
        errors = operation.get("x-modelship-errors")
        if (
            not isinstance(errors, list)
            or not errors
            or len(errors) != len(set(errors))
        ):
            raise ContractError(f"OpenAPI {operation_id} has invalid error coverage")
        responses = operation.get("responses", {})
        for code in errors:
            if code not in error_catalog:
                raise ContractError(
                    f"OpenAPI {operation_id} uses uncataloged error {code}"
                )
            status = error_catalog[code]["http_status"]
            if status is not None and str(status) not in responses:
                raise ContractError(
                    f"OpenAPI {operation_id} lacks HTTP {status} for error {code}"
                )
        mapped_error_statuses = {
            error_catalog[code]["http_status"]
            for code in errors
            if error_catalog[code]["http_status"] is not None
            and error_catalog[code]["http_status"] >= 400
        }
        declared_error_statuses = {
            int(status)
            for status in responses
            if status.isdigit() and int(status) >= 400
        }
        if not declared_error_statuses <= mapped_error_statuses:
            raise ContractError(
                f"OpenAPI {operation_id} has error responses without catalog mappings: "
                f"{sorted(declared_error_statuses - mapped_error_statuses)}"
            )

    if not isinstance(examples, dict):
        raise ContractError("remote API examples root must be an object")
    require_exact_keys(examples, {"api_version", "examples"}, "remote API examples")
    if examples["api_version"] != "1" or not isinstance(examples["examples"], list):
        raise ContractError("remote API examples must use api_version 1")
    names: set[str] = set()
    coverage: dict[str, tuple[str, int, str | None]] = {}
    for index, example in enumerate(examples["examples"]):
        context = f"remote API example[{index}]"
        if not isinstance(example, dict):
            raise ContractError(f"{context} must be an object")
        keys = frozenset(example)
        json_keys = {"name", "operation_id", "status", "document"}
        binary_keys = {"name", "operation_id", "status", "headers", "body_hex"}
        if keys not in {frozenset(json_keys), frozenset(binary_keys)}:
            raise ContractError(
                f"{context} must be exactly one JSON or binary response example"
            )
        name = example["name"]
        if not isinstance(name, str) or not name or name in names:
            raise ContractError(f"{context} has invalid or duplicate name {name!r}")
        names.add(name)
        operation_id = example["operation_id"]
        if operation_id not in operations:
            raise ContractError(f"{context} uses unknown operation {operation_id!r}")
        status = example["status"]
        if isinstance(status, bool) or not isinstance(status, int):
            raise ContractError(f"{context} status must be an integer")
        operation = operations[operation_id]
        response = response_definition(openapi, operation, status)
        error: Any = None
        if keys == json_keys:
            schema = response_schema(openapi, operation, status)
            wrapper = dict(schema_wrapper)
            wrapper["allOf"] = [schema]
            validation_details(
                Draft202012Validator(wrapper, registry=registry),
                example["document"],
                f"remote API example {name!r}",
            )
            document = example["document"]
            error = document.get("error") if isinstance(document, dict) else None
        else:
            content = response.get("content", {})
            if "application/octet-stream" not in content:
                raise ContractError(
                    f"{context} uses a binary body for a non-binary response"
                )
            headers = example["headers"]
            declared_headers = response.get("headers", {})
            if not isinstance(headers, dict) or set(headers) != set(declared_headers):
                raise ContractError(
                    f"{context} headers must exactly match the declared response headers"
                )
            if any(
                not isinstance(definition, dict)
                or definition.get("required") is not True
                for definition in declared_headers.values()
            ):
                raise ContractError(
                    f"{context} binary response headers must be declared required"
                )
            if not all(isinstance(value, str) for value in headers.values()):
                raise ContractError(f"{context} headers must be strings")
            etag = headers.get("ETag")
            etag_match = (
                re.fullmatch(r'"sha256:([0-9a-f]{64})"', etag)
                if isinstance(etag, str)
                else None
            )
            if etag_match is None:
                raise ContractError(f"{context} must use a strong SHA-256 ETag")
            body_hex = example["body_hex"]
            if (
                not isinstance(body_hex, str)
                or re.fullmatch(r"(?:[0-9a-f]{2})*", body_hex) is None
            ):
                raise ContractError(f"{context} body_hex must contain complete bytes")
            body = bytes.fromhex(body_hex)
            if status == 200:
                if hashlib.sha256(body).hexdigest() != etag_match.group(1):
                    raise ContractError(
                        f"{context} full body does not match its strong ETag"
                    )
            elif status == 206:
                content_range = headers.get("Content-Range")
                range_match = (
                    re.fullmatch(r"bytes ([0-9]+)-([0-9]+)/([0-9]+)", content_range)
                    if isinstance(content_range, str)
                    else None
                )
                if range_match is None:
                    raise ContractError(f"{context} has an invalid Content-Range")
                start, end, total = (int(value) for value in range_match.groups())
                if (
                    start <= 0
                    or start > end
                    or end >= total
                    or len(body) != end - start + 1
                ):
                    raise ContractError(
                        f"{context} Content-Range does not match its response body"
                    )
            else:
                raise ContractError(
                    f"{context} has unsupported binary response status {status}"
                )
        error_code = error.get("code") if isinstance(error, dict) else None
        coverage[name] = (operation_id, status, error_code)
        if isinstance(error, dict):
            code = error["code"]
            if code not in operation["x-modelship-errors"]:
                raise ContractError(
                    f"{context} error {code} is not declared by the operation"
                )
            catalog_item = error_catalog[code]
            if status != catalog_item["http_status"]:
                raise ContractError(f"{context} status differs from error catalog")
            if error["retryable"] != catalog_item["default_retryable"]:
                raise ContractError(f"{context} retryable differs from error catalog")

    missing_examples = set(EXPECTED_REMOTE_API_EXAMPLES) - set(coverage)
    if missing_examples:
        raise ContractError(
            "remote API examples are missing required coverage: "
            f"{sorted(missing_examples)}"
        )
    for name, expected in EXPECTED_REMOTE_API_EXAMPLES.items():
        if coverage[name] != expected:
            raise ContractError(
                f"remote API example {name!r} coverage differs: "
                f"expected {expected!r}, found {coverage[name]!r}"
            )

    examples_by_name = {example["name"]: example for example in examples["examples"]}
    ready = examples_by_name["export-ready-status"]["document"]
    if (
        ready["state"] != "ready"
        or ready["content_digest"] is None
        or ready["file_count"] is None
        or ready["size_bytes"] is None
        or ready["progress"]
        != {
            "bytes_total": ready["size_bytes"],
            "bytes_completed": ready["size_bytes"],
            "files_total": ready["file_count"],
            "files_completed": ready["file_count"],
        }
    ):
        raise ContractError("ready export example must describe a completed snapshot")
    released = examples_by_name["export-release-idempotent"]["document"]
    if released["state"] != "released":
        raise ContractError("idempotent export release example must remain released")
    manifest = examples_by_name["export-manifest-page"]["document"]
    frozen_manifest = next(
        item["document"]
        for item in manifest_examples["examples"]
        if item["name"] == "final-page"
    )
    if (
        manifest != frozen_manifest
        or manifest["operation_id"] != ready["export_id"]
        or manifest["content_digest"] != ready["content_digest"]
        or manifest["total_files"] != ready["file_count"]
        or manifest["total_size_bytes"] != ready["size_bytes"]
    ):
        raise ContractError("export manifest example differs from ready export status")
    resumed_etag = examples_by_name["download-resumed-range"]["headers"]["ETag"]
    if resumed_etag != f'"sha256:{manifest["items"][0]["sha256"]}"':
        raise ContractError("resumed download ETag differs from the manifest file hash")

    reclaimed = examples_by_name["transfer-reclaimed-by-owner"]["document"]
    if (
        reclaimed["state"] != "receiving"
        or reclaimed["receive_task_id"] is None
        or reclaimed["receipt"] is not None
        or not reclaimed["durable_offsets"]
    ):
        raise ContractError("reclaim example must preserve resumable receive progress")
    canceled = examples_by_name["transfer-canceled-before-commit"]["document"]
    if canceled["state"] != "canceled" or canceled["receipt"] is not None:
        raise ContractError("cancel example must not claim a commit receipt")
    reconciled = examples_by_name["commit-response-lost-reconciled-by-receipt"][
        "document"
    ]
    receipt = reconciled["receipt"]
    if (
        reconciled["state"] != "completed"
        or receipt is None
        or reconciled["receive_task_id"] != receipt["receive_task_id"]
        or reconciled["operation_id"] != receipt["operation_id"]
    ):
        raise ContractError(
            "lost commit response example must reconcile the immutable receipt"
        )
    for name, resource in (
        ("transfer-payload-space-insufficient", "payload"),
        ("transfer-metadata-space-insufficient", "metadata"),
    ):
        details = examples_by_name[name]["document"]["error"]["details"]
        if (
            details.get("resource") != resource
            or not isinstance(details.get("required_bytes"), int)
            or not isinstance(details.get("available_bytes"), int)
            or details["required_bytes"] <= details["available_bytes"]
        ):
            raise ContractError(
                f"{name} must distinguish required and available {resource} space"
            )

    info = next(
        example["document"]
        for example in examples["examples"]
        if example["operation_id"] == "getInfo"
    )
    vector = identity_vectors["info"]
    proof = base64.urlsafe_b64decode(info["proof"] + "==").hex()
    nonce = base64.urlsafe_b64decode(info["nonce"] + "=").hex()
    _, fields = parse_identity_frame(bytes.fromhex(vector["message_hex"]))
    if (
        info["node_id"] != vector["node_id"]
        or info["node_public_key"] != vector["public_key_hex"]
        or info["tls_spki_sha256"] != vector["tls_spki_sha256"]
        or proof != vector["signature_hex"]
        or nonce != fields[3].hex()
    ):
        raise ContractError("remote API info example differs from the identity vector")
    return len(operations), len(names)


def initialize_registry_fixture() -> sqlite3.Connection:
    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys = ON")
    connection.executescript(
        "BEGIN IMMEDIATE;\n" + load_text(REGISTRY_V2_PATH) + "\nCOMMIT;"
    )
    timestamp = "2026-10-29T08:00:00.000Z"
    hub_model = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"
    local_model = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAW"
    completed_task = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV"
    failed_task = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAW"
    digest = "f43d7ee79f1597a36c50e08a4a3fc0308fcecb70e2aa02a62adfd922b12bec1a"
    connection.execute(
        """
        INSERT INTO models (
            model_id, source, ownership, namespace, repository, display_name,
            normalized_name, resolved_revision, content_digest,
            canonical_storage_root, canonical_source_path, final_path, label,
            state, state_version, latest_task_id, file_count, size_bytes,
            created_at, updated_at, ready_at, removed_at, superseded_at
        ) VALUES (?, 'huggingface', 'managed', 'org', 'repo', 'org/repo',
            NULL, 'rev1', NULL, '/models', NULL, '/models/org/repo/rev1', NULL,
            'ready', 1, NULL, 1, 2, ?, ?, ?, NULL, NULL)
        """,
        (hub_model, timestamp, timestamp, timestamp),
    )
    connection.execute(
        """
        INSERT INTO models (
            model_id, source, ownership, namespace, repository, display_name,
            normalized_name, resolved_revision, content_digest,
            canonical_storage_root, canonical_source_path, final_path, label,
            state, state_version, latest_task_id, file_count, size_bytes,
            created_at, updated_at, ready_at, removed_at, superseded_at
        ) VALUES (?, 'local', 'managed', NULL, NULL, 'local-model',
            'local-model', ?, ?, '/models', NULL, ?, NULL,
            'ready', 1, NULL, 2, 5, ?, ?, ?, NULL, NULL)
        """,
        (
            local_model,
            digest[:40],
            digest,
            f"/models/.modelship/objects/{digest}",
            timestamp,
            timestamp,
            timestamp,
        ),
    )
    connection.execute(
        """
        INSERT INTO tasks (
            task_id, kind, model_id, parent_task_id, import_ownership, status,
            state_version, bytes_total, bytes_completed, files_total,
            files_completed, current_file, speed_bytes_per_second, eta_seconds,
            error_code, error_message, error_retryable, error_action,
            created_at, updated_at, started_at, heartbeat_at, finished_at
        ) VALUES (?, 'pull', ?, NULL, NULL, 'completed', 4, 2, 2, 1, 1,
            'config.json', NULL, NULL, NULL, NULL, NULL, NULL,
            ?, ?, ?, ?, ?)
        """,
        (
            completed_task,
            hub_model,
            timestamp,
            timestamp,
            timestamp,
            timestamp,
            timestamp,
        ),
    )
    connection.execute(
        """
        INSERT INTO tasks (
            task_id, kind, model_id, parent_task_id, import_ownership, status,
            state_version, bytes_total, bytes_completed, files_total,
            files_completed, current_file, speed_bytes_per_second, eta_seconds,
            error_code, error_message, error_retryable, error_action,
            created_at, updated_at, started_at, heartbeat_at, finished_at
        ) VALUES (?, 'import', NULL, NULL, 'managed', 'failed', 2, NULL, 0,
            NULL, 0, NULL, NULL, NULL, 'PATH_NOT_FOUND', 'fixture failure', 0,
            'repair the path', ?, ?, ?, ?, ?)
        """,
        (failed_task, timestamp, timestamp, timestamp, timestamp, timestamp),
    )
    connection.execute(
        "UPDATE models SET latest_task_id = ? WHERE model_id = ?",
        (completed_task, hub_model),
    )
    connection.execute(
        "INSERT INTO model_files VALUES (?, 'config.json', 2, 'sha256', ?, NULL)",
        (
            hub_model,
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
        ),
    )
    connection.execute(
        """
        INSERT INTO task_files VALUES (
            ?, 'config.json', 2, 'sha256', ?, NULL, 'completed', 2
        )
        """,
        (
            completed_task,
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
        ),
    )
    connection.execute(
        """
        INSERT INTO task_source_attempts VALUES (
            ?, 1, 'huggingface', 'succeeded', ?, ?, NULL, NULL, 0
        )
        """,
        (completed_task, timestamp, timestamp),
    )
    connection.execute(
        "INSERT INTO task_events VALUES (NULL, ?, 4, 'completed', '{}', ?)",
        (completed_task, timestamp),
    )
    connection.execute(
        "INSERT INTO task_requests VALUES (?, '{}', ?)",
        (completed_task, timestamp),
    )
    connection.execute(
        "INSERT INTO local_managed_objects VALUES (?, ?, ?, ?, ?)",
        (
            "/models",
            digest,
            f"/models/.modelship/objects/{digest}",
            local_model,
            timestamp,
        ),
    )
    connection.execute(
        """
        INSERT INTO task_delete_intents (
            intent_id, operation, task_id, storage_root, staging_key,
            staging_path, task_state, task_state_version, staging_existed,
            staging_action, staging_bytes_deleted, model_registration,
            plan_digest, status, attempts, last_error_code,
            last_error_message, created_at, updated_at, completed_at
        ) VALUES (
            'del_01ARZ3NDEKTSV4RRFFQ69G5FAV', 'task_delete', ?, NULL, NULL,
            NULL, 'failed', 2, 0, 'not_applicable', 0, 'not_present', ?,
            'prepared', 0, NULL, NULL, ?, ?, NULL
        )
        """,
        (failed_task, "1" * 64, timestamp, timestamp),
    )
    connection.commit()
    return connection


def expect_sql_failure(
    connection: sqlite3.Connection,
    statement: str,
    context: str,
    parameters: tuple[Any, ...] = (),
) -> None:
    try:
        connection.execute(statement, parameters)
    except sqlite3.DatabaseError:
        return
    raise ContractError(f"Registry schema accepted forbidden operation: {context}")


def validate_registry_fresh(contract: Any) -> int:
    if not isinstance(contract, dict) or contract.get("schema_version") != "1":
        raise ContractError("Registry fresh contract must use schema_version 1")
    if contract.get("initialization") != "fresh-only":
        raise ContractError("Registry initialization must be fresh-only")
    if contract.get("identity") != CURRENT_REGISTRY_IDENTITY:
        raise ContractError("Registry current identity differs")
    if contract.get("sql_file") != REGISTRY_V2_PATH.relative_to(WORKSPACE).as_posix():
        raise ContractError("Registry must reference the single runtime schema")
    runner = contract.get("runner", {})
    if (
        runner.get("single_transaction") is not True
        or runner.get("requires_exclusive_home_lock") is not True
        or runner.get("unknown_fingerprint") != "REGISTRY_SCHEMA_MISMATCH_ZERO_WRITE"
        or runner.get("existing_current_schema") != "reopen_without_migration"
        or runner.get("postchecks")
        != ["quick_check", "integrity_check", "foreign_key_check"]
    ):
        raise ContractError("Registry fresh initialization or rejection policy differs")
    sql = load_text(REGISTRY_V2_PATH)
    if re.search(
        r"\b(?:ALTER|DROP)\s+(?:TABLE|VIEW|TRIGGER|INDEX)\b", sql, re.IGNORECASE
    ):
        raise ContractError("Fresh schema must not rebuild historical objects")
    connection = initialize_registry_fixture()
    objects = [
        (kind, name, table, re.sub(r"\s+", " ", definition.replace('"', "")).strip())
        for kind, name, table, definition in connection.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ]
    digest = hashlib.sha256(
        json.dumps(objects, separators=(",", ":"), ensure_ascii=True).encode()
    ).hexdigest()
    if digest != contract.get("schema_sha256") or len(objects) != contract.get(
        "schema_object_count"
    ):
        raise ContractError(
            "Fresh schema differs from the validated final schema reference"
        )
    tables = [name for kind, name, _, _ in objects if kind == "table"]
    if tables != contract.get("tables"):
        raise ContractError("Registry table set differs")
    identity = dict(
        zip(
            ("schema_version", "fingerprint"),
            connection.execute(
                "SELECT schema_version, schema_fingerprint FROM registry_metadata"
            ).fetchone(),
        )
    )
    for pragma in ("application_id", "user_version"):
        identity[pragma] = connection.execute(f"PRAGMA {pragma}").fetchone()[0]
    if identity != CURRENT_REGISTRY_IDENTITY:
        raise ContractError("Fresh Registry has the wrong identity")
    for check in ("quick_check", "integrity_check"):
        if connection.execute(f"PRAGMA {check}").fetchall() != [("ok",)]:
            raise ContractError(f"Fresh Registry failed {check}")
    if connection.execute("PRAGMA foreign_key_check").fetchall():
        raise ContractError("Fresh Registry leaves foreign key violations")

    timestamp = "2026-10-29T09:00:00.000Z"
    peer = "node_" + "a" * 64
    remote_model = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAX"
    remote_task = "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAX"
    connection.execute(
        "INSERT INTO remote_peers VALUES (?, ?, 'peer-a', '10.0.0.8', 0, ?, ?)",
        (peer, "b" * 64, timestamp, timestamp),
    )
    endpoint_insert = """
        INSERT INTO remote_endpoints (
            endpoint_id, peer_node_id, normalized_url, preferred, trust_mode,
            trust_ref, tls_spki_sha256, last_verified_ip, verified_at
        ) VALUES (?, ?, ?, 0, ?, ?, ?, '10.0.0.8', ?)
    """
    expect_sql_failure(
        connection,
        endpoint_insert,
        "public PKI endpoint with a trust reference",
        (
            "end_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            peer,
            "https://models.example.com",
            "public_pki",
            "unexpected-ref",
            "d" * 64,
            timestamp,
        ),
    )
    expect_sql_failure(
        connection,
        endpoint_insert,
        "pinned endpoint without a trust reference",
        (
            "end_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            peer,
            "https://models.example.com",
            "pinned_spki",
            None,
            "d" * 64,
            timestamp,
        ),
    )
    expect_sql_failure(
        connection,
        endpoint_insert,
        "endpoint with a query string",
        (
            "end_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            peer,
            "https://models.example.com?other=node",
            "public_pki",
            None,
            "d" * 64,
            timestamp,
        ),
    )
    connection.execute(
        endpoint_insert,
        (
            "end_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            peer,
            "https://models.example.com:42137",
            "public_pki",
            None,
            "d" * 64,
            timestamp,
        ),
    )

    client_session_insert = """
        INSERT INTO client_sessions (
            peer_node_id, session_id, access_credential_ref,
            revoke_credential_ref, expires_at, local_generation, disabled,
            revocation_state, next_retry_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 1, ?, ?, NULL, ?, ?)
    """
    expect_sql_failure(
        connection,
        client_session_insert,
        "enabled client session without access credentials",
        (
            peer,
            "ses_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            None,
            "revoke-ref",
            timestamp,
            0,
            "not_needed",
            timestamp,
            timestamp,
        ),
    )
    connection.execute(
        client_session_insert,
        (
            peer,
            "ses_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "access-ref",
            "revoke-ref",
            timestamp,
            0,
            "not_needed",
            timestamp,
            timestamp,
        ),
    )
    connection.execute(
        """
        UPDATE client_sessions
        SET access_credential_ref = NULL, disabled = 1,
            revocation_state = 'pending'
        WHERE peer_node_id = ?
        """,
        (peer,),
    )
    connection.execute(
        """
        UPDATE client_sessions
        SET revoke_credential_ref = NULL, revocation_state = 'revoked'
        WHERE peer_node_id = ?
        """,
        (peer,),
    )
    connection.execute(
        """
        INSERT INTO models (
            model_id, source, ownership, namespace, repository, display_name,
            normalized_name, resolved_revision, content_digest,
            canonical_storage_root, canonical_source_path, final_path, label,
            source_peer_id, source_ip_at_transfer, source_endpoint,
            remote_origin_json, state, state_version, latest_task_id, file_count,
            size_bytes, created_at, updated_at, ready_at, removed_at, superseded_at
        ) VALUES (?, 'modelship', 'managed', NULL, NULL, 'remote-model',
            'remote-model', ?, ?, '/models', NULL, ?, NULL, ?, '10.0.0.8',
            'https://10.0.0.8:42137', NULL, 'pending', 0, NULL, NULL, NULL,
            ?, ?, NULL, NULL, NULL)
        """,
        (
            remote_model,
            "c" * 40,
            "c" * 64,
            "/models/remote-model",
            peer,
            timestamp,
            timestamp,
        ),
    )
    connection.execute(
        """
        INSERT INTO tasks (
            task_id, kind, model_id, parent_task_id, import_ownership,
            remote_peer_id, remote_model_id, remote_task_id, operation_id,
            remote_commit_status, remote_cancel_pending, progress_phase,
            status, state_version, bytes_total, bytes_completed, files_total,
            files_completed, current_file, speed_bytes_per_second, eta_seconds,
            error_code, error_message, error_retryable, error_action, created_at,
            updated_at, started_at, heartbeat_at, finished_at
        ) VALUES (?, 'pull', NULL, NULL, NULL, ?, ?, NULL, ?, NULL, 0, NULL,
            'queued', 0, NULL, 0, NULL, 0, NULL, NULL, NULL, NULL, NULL, NULL,
            NULL, ?, ?, NULL, NULL, NULL)
        """,
        (
            remote_task,
            peer,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAY",
            "op_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            timestamp,
            timestamp,
        ),
    )
    expect_sql_failure(
        connection,
        f"UPDATE tasks SET status = 'downloading' WHERE task_id = '{remote_task}'",
        "remote pull queued directly to downloading",
    )
    connection.execute(
        "UPDATE tasks SET status = 'resolving' WHERE task_id = ?", (remote_task,)
    )
    connection.execute(
        "UPDATE tasks SET model_id = ? WHERE task_id = ?", (remote_model, remote_task)
    )
    connection.execute(
        "UPDATE tasks SET status = 'downloading' WHERE task_id = ?", (remote_task,)
    )
    expect_sql_failure(
        connection,
        f"UPDATE tasks SET model_id = NULL WHERE task_id = '{remote_task}'",
        "clearing an established task model binding",
    )

    export_id = "exp_01ARZ3NDEKTSV4RRFFQ69G5FAV"
    transfer_id = "xfr_01ARZ3NDEKTSV4RRFFQ69G5FAV"
    connection.execute(
        """
        INSERT INTO export_sessions (
            export_id, owner_node_id, idempotency_key, local_task_id,
            preparation_generation, source_model_id, state, content_digest,
            file_count, size_bytes, staging_root, staging_key, progress_bytes,
            progress_files, lease_expires_at, error_code, error_message,
            created_at, updated_at
        ) VALUES (?, ?, 'export-key', NULL, 1, ?, 'preparing', NULL, NULL,
            NULL, NULL, NULL, 0, 0, ?, NULL, NULL, ?, ?)
        """,
        (
            export_id,
            peer,
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            timestamp,
            timestamp,
            timestamp,
        ),
    )
    connection.execute(
        """
        INSERT INTO transfer_sessions (
            transfer_id, operation_id, owner_node_id, bound_session_id,
            idempotency_key, display_name, normalized_name, content_digest,
            total_files, total_size_bytes, canonical_storage_root,
            lifecycle_state, current_receive_task_id, manifest_pages_received,
            reserved_payload_bytes, reserved_metadata_bytes, commit_decided_at,
            receipt_model_id, receipt_task_id, receipt_committed_at, error_code,
            error_message, expires_at, created_at, updated_at
        ) VALUES (?, 'op_01ARZ3NDEKTSV4RRFFQ69G5FAW', ?,
            'ses_01ARZ3NDEKTSV4RRFFQ69G5FAV', 'transfer-key', 'remote-model',
            'remote-model', ?, 1, 1, '/models', 'awaiting_manifest', NULL, 0,
            1, 1048576, NULL, NULL, NULL, NULL, NULL, NULL, ?, ?, ?)
        """,
        (transfer_id, peer, "e" * 64, timestamp, timestamp, timestamp),
    )
    unsafe_paths = (
        "/absolute",
        ".",
        "..",
        "./file",
        "../file",
        "directory/./file",
        "directory/../file",
        "directory//file",
    )
    for unsafe_path in unsafe_paths:
        expect_sql_failure(
            connection,
            "INSERT INTO export_files VALUES (?, 0, ?, 1, ?)",
            f"unsafe export path {unsafe_path!r}",
            (export_id, unsafe_path, "f" * 64),
        )
        expect_sql_failure(
            connection,
            """
            INSERT INTO transfer_files (
                transfer_id, file_index, relative_path, size_bytes, sha256,
                durable_offset, last_chunk_offset, last_chunk_length,
                last_chunk_sha256, completed
            ) VALUES (?, 0, ?, 1, ?, 0, NULL, NULL, NULL, 0)
            """,
            f"unsafe transfer path {unsafe_path!r}",
            (transfer_id, unsafe_path, "f" * 64),
        )
    connection.execute(
        "INSERT INTO export_files VALUES (?, 0, '.hidden/file', 1, ?)",
        (export_id, "f" * 64),
    )
    connection.execute(
        """
        INSERT INTO transfer_files (
            transfer_id, file_index, relative_path, size_bytes, sha256,
            durable_offset, last_chunk_offset, last_chunk_length,
            last_chunk_sha256, completed
        ) VALUES (?, 0, 'directory/.hidden', 1, ?, 0, NULL, NULL, NULL, 0)
        """,
        (transfer_id, "f" * 64),
    )
    connection.rollback()
    connection.close()

    return len(tables)


def validate_contract_references(documents: dict[str, dict[str, Any]]) -> None:
    """Resolve every schema reference using only the declared current contracts."""
    by_id = {
        document["$id"]: name
        for name, document in documents.items()
        if "$id" in document
    }
    for name, document in documents.items():
        for item in walk_objects(document):
            if "$ref" not in item:
                continue
            reference = item["$ref"]
            target_name, separator, fragment = reference.partition("#")
            target_name = by_id.get(target_name, target_name) if target_name else name
            if target_name not in documents:
                raise ContractError(
                    f"{name} references a non-current contract: {reference}"
                )
            if separator and fragment:
                resolve_local_reference(documents[target_name], f"#{fragment}")


def check_contract() -> dict[str, int]:
    output_schema = load_json(OUTPUT_SCHEMA_PATH)
    output_examples = load_json(OUTPUT_EXAMPLES_PATH)
    model_list_schema = load_json(MODEL_LIST_SCHEMA_PATH)
    model_list_examples = load_json(MODEL_LIST_EXAMPLES_PATH)
    if model_list_schema.get("$defs", {}).get("modelAvailability", {}).get("enum") != [
        "ready",
        "pending",
        "missing",
    ]:
        raise ContractError("current model_list availability enum changed")
    config_schema = load_json(CONFIG_SCHEMA_PATH)
    config_examples = load_json(CONFIG_EXAMPLES_PATH)
    remote_config_schema = load_json(REMOTE_CONFIG_SCHEMA_PATH)
    remote_config_examples = load_json(REMOTE_CONFIG_EXAMPLES_PATH)
    error_catalog = validate_error_catalog(load_json(ERROR_CATALOG_PATH))
    remote_commands = load_json(REMOTE_COMMANDS_PATH)
    manifest_schema = load_json(MANIFEST_SCHEMA_PATH)
    manifest_examples = load_json(MANIFEST_EXAMPLES_PATH)
    identity = load_json(IDENTITY_PATH)
    ipc_schema = load_json(IPC_SCHEMA_PATH)
    ipc_examples = load_json(IPC_EXAMPLES_PATH)
    remote_api = load_json(REMOTE_API_PATH)
    remote_api_examples = load_json(REMOTE_API_EXAMPLES_PATH)
    registry_fresh_contract = load_json(REGISTRY_FRESH_CONTRACT_PATH)
    dependencies = load_json(DEPENDENCIES_PATH)
    schemas = {
        OUTPUT_SCHEMA_PATH: output_schema,
        MODEL_LIST_SCHEMA_PATH: model_list_schema,
        CONFIG_SCHEMA_PATH: config_schema,
        REMOTE_CONFIG_SCHEMA_PATH: remote_config_schema,
        MANIFEST_SCHEMA_PATH: manifest_schema,
        IPC_SCHEMA_PATH: ipc_schema,
    }
    for path, document in schemas.items():
        check_schema(path, document)
    validate_contract_references(
        {
            **{path.name: document for path, document in schemas.items()},
            REMOTE_API_PATH.name: remote_api,
        }
    )
    output_types = schema_output_types(output_schema)
    if output_types != EXPECTED_OUTPUT_TYPES:
        raise ContractError("current output Schema type coverage differs")
    external_registry = schema_registry(remote_config_schema)
    output_count = validate_output_examples(
        output_examples,
        Draft202012Validator(output_schema, registry=external_registry),
        error_catalog,
    )
    config_count, config_types, config_paths = validate_examples(
        config_examples,
        Draft202012Validator(config_schema),
        {"config"},
        set(error_catalog),
        "3",
    )
    if config_types != {"config"} or config_paths != {"config"}:
        raise ContractError("current config examples must cover config only")
    defaults = next(
        example["document"]["data"]
        for example in config_examples["examples"]
        if example["name"] == "effective-config-with-pull-concurrency"
    )
    if defaults["pull_concurrency"] != 5 or defaults["sources"] != [
        "modelscope",
        "huggingface",
    ]:
        raise ContractError(
            "current config examples changed the default concurrency/sources"
        )
    model_list_count = validate_model_list_v3(
        model_list_examples, Draft202012Validator(model_list_schema)
    )
    remote_command_count = validate_remote_commands(
        remote_commands, output_types | {"config"}
    )
    limits = validate_remote_config(
        remote_config_schema,
        remote_config_examples,
        Draft202012Validator(remote_config_schema),
    )
    manifest_count, _ = validate_manifest(
        manifest_examples, Draft202012Validator(manifest_schema), limits
    )
    identity_count, identity_vectors = validate_identity(identity)
    ipc_example_count, ipc_method_count = validate_ipc(
        ipc_schema, ipc_examples, Draft202012Validator(ipc_schema), limits
    )
    api_operation_count, api_example_count = validate_remote_api(
        remote_api,
        remote_api_examples,
        error_catalog,
        manifest_schema,
        manifest_examples,
        limits,
        identity_vectors,
    )
    registry_table_count = validate_registry_fresh(registry_fresh_contract)
    direct_dependency_count, resolved_dependency_count = validate_remote_dependencies(
        dependencies
    )
    return {
        "output_v2_examples": output_count,
        "model_list_v3_examples": model_list_count,
        "config_v3_examples": config_count,
        "output_types": len(output_types),
        "errors": len(error_catalog),
        "ipc_v8_examples": ipc_example_count,
        "ipc_v8_methods": ipc_method_count,
        "remote_commands": remote_command_count,
        "manifest_examples": manifest_count,
        "identity_vectors": identity_count,
        "api_operations": api_operation_count,
        "api_examples": api_example_count,
        "registry_tables": registry_table_count,
        "remote_direct_dependencies": direct_dependency_count,
        "remote_resolved_packages": resolved_dependency_count,
    }


def main() -> int:
    try:
        counts = check_contract()
    except ContractError as error:
        print(f"CLI contract invalid: {error}", file=sys.stderr)
        return 1
    summary = " ".join(f"{name}={value}" for name, value in counts.items())
    print(f"CLI contract valid: {summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

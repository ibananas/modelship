from __future__ import annotations

import copy
import importlib
import json
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
source_inputs = importlib.import_module("source_inputs")


def git(root: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(root), *arguments],
        check=True,
        capture_output=True,
        text=True,
    )


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    root = tmp_path / "source"
    (root / "packaging").mkdir(parents=True)
    (root / "docs/contracts").mkdir(parents=True)
    (root / "packaging/document-inputs.txt").write_text(
        "docs/commands.md\ndocs/contracts/identity.json\n"
    )
    (root / "docs/commands.md").write_text("candidate commands\n")
    (root / "docs/contracts/identity.json").write_text('{"identity":"candidate"}\n')
    (root / "main.rs").write_text('include_str!("docs/contracts/identity.json");\n')
    (root / ".gitignore").write_text("docs/\n.env*\n.agents/\n")
    git(root, "init", "--quiet")
    git(root, "add", ".gitignore", "main.rs", "packaging/document-inputs.txt")
    git(
        root,
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.test",
        "commit",
        "-qm",
        "base",
    )
    return root


def test_p36_c06_local_ignored_docs_do_not_satisfy_git_input_closure(
    repository: Path,
) -> None:
    assert source_inputs.check_inputs(repository) == 2
    with pytest.raises(source_inputs.InputError, match="not tracked by Git"):
        source_inputs.check_inputs(repository, require_git=True)
    git(repository, "add", "--force", "docs")
    assert source_inputs.check_inputs(repository, require_git=True) == 2


def test_p36_c06_export_uses_tracked_changes_and_only_declared_additions(
    repository: Path, tmp_path: Path
) -> None:
    (repository / "main.rs").write_text("reviewed working-tree change\n")
    (repository / "docs/unlisted.md").write_text("incidental workstation document\n")
    (repository / ".env.private").write_text("private workstation material\n")
    (repository / ".agents").mkdir()
    (repository / ".agents/notes").write_text("local review notes\n")
    extra = repository / "new_input.py"
    extra.write_text("print('declared')\n")
    extra.chmod(0o755)
    candidate = tmp_path / "candidate"
    manifest = source_inputs.export_candidate(repository, candidate, ["new_input.py"])

    assert (candidate / "main.rs").read_text() == "reviewed working-tree change\n"
    assert (candidate / "docs/contracts/identity.json").read_bytes() == (
        repository / "docs/contracts/identity.json"
    ).read_bytes()
    assert not any(
        (candidate / path).exists()
        for path in [".git", ".env.private", ".agents", "docs/unlisted.md"]
    )
    assert (candidate / "new_input.py").stat().st_mode & 0o111
    assert source_inputs.check_inputs(candidate) == 2
    origins = {entry["path"]: entry["origin"] for entry in manifest["files"]}
    assert origins["main.rs"] == "tracked-worktree"
    assert origins["docs/contracts/identity.json"] == "declared-addition"


def test_p36_c06_missing_candidate_input_never_falls_back_to_workstation(
    repository: Path, tmp_path: Path
) -> None:
    candidate = tmp_path / "candidate"
    source_inputs.export_candidate(repository, candidate, [])
    (candidate / "docs/contracts/identity.json").unlink()
    assert (repository / "docs/contracts/identity.json").is_file()
    with pytest.raises(source_inputs.InputError, match="missing"):
        source_inputs.check_inputs(candidate)


def test_p36_c06_candidate_rejects_changed_bytes_and_missing_manifest_records(
    repository: Path, tmp_path: Path
) -> None:
    candidate = tmp_path / "candidate"
    source_inputs.export_candidate(repository, candidate, [])
    payload = candidate / "main.rs"
    payload.write_text("not the reviewed candidate\n")
    with pytest.raises(source_inputs.InputError, match="bytes changed"):
        source_inputs.check_inputs(candidate)
    payload.write_bytes((repository / "main.rs").read_bytes())
    record = candidate / source_inputs.CANDIDATE_MANIFEST
    manifest = json.loads(record.read_text())
    manifest["files"] = [
        entry for entry in manifest["files"] if entry["path"] != "docs/commands.md"
    ]
    record.write_text(json.dumps(manifest))
    with pytest.raises(source_inputs.InputError, match="omits required inputs"):
        source_inputs.check_inputs(candidate)


@pytest.mark.parametrize(
    "replacement",
    ["docs/../outside.md\n", "/outside.md\n", "docs/commands.md\ndocs/commands.md\n"],
)
def test_p36_c06_rejects_unsafe_or_duplicate_input_lists(
    repository: Path, replacement: str
) -> None:
    (repository / "packaging/document-inputs.txt").write_text(replacement)
    with pytest.raises(source_inputs.InputError):
        source_inputs.check_inputs(repository)


def test_p36_c06_rejects_symlink_inputs_and_unsafe_export_destinations(
    repository: Path, tmp_path: Path
) -> None:
    with pytest.raises(source_inputs.InputError, match="outside"):
        source_inputs.export_candidate(repository, repository / "candidate", [])
    (repository / "docs/contracts/identity.json").unlink()
    secret = tmp_path / "outside.json"
    secret.write_text("outside source\n")
    (repository / "docs/contracts/identity.json").symlink_to(secret)
    with pytest.raises(source_inputs.InputError, match="symlink"):
        source_inputs.export_candidate(repository, tmp_path / "candidate", [])
    assert not (tmp_path / "candidate").exists()


@pytest.mark.parametrize("ignore_rules", [None, "docs/\n"])
def test_declared_docs_are_tracked_while_optional_docs_stay_ignored(
    tmp_path: Path, ignore_rules: str | None
) -> None:
    root = Path(__file__).resolve().parents[3]
    required = source_inputs.required_documents(root)
    repository = tmp_path / "repository"
    repository.mkdir()
    (repository / ".gitignore").write_text(
        (root / ".gitignore").read_text() if ignore_rules is None else ignore_rules
    )
    git(repository, "init", "--quiet")
    manifest = repository / source_inputs.DOCUMENT_INPUTS
    manifest.parent.mkdir(parents=True)
    manifest.write_bytes((root / source_inputs.DOCUMENT_INPUTS).read_bytes())
    for relative in required:
        path = repository / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes((root / relative).read_bytes())
    with pytest.raises(source_inputs.InputError, match="not tracked by Git"):
        source_inputs.check_inputs(repository, require_git=True)
    git(repository, "add", "--force", source_inputs.DOCUMENT_INPUTS, *required)
    assert source_inputs.check_inputs(repository, require_git=True) == len(required)
    local_only = [
        "docs/release-notes-v0.4.6.md",
        "docs/CLI-P36审查缺陷修复验收报告.md",
        "docs/产品需求-第一版.md",
        "docs/adr/new-design.md",
        "docs/contracts/cli-output-v2-migration.md",
        "docs/contracts/p28-acceptance-traceability-v1.json",
        "docs/contracts/cli-config-v2.schema.json",
        "docs/contracts/cli-config-v2.examples.json",
        "docs/contracts/cli-model-list-v2.schema.json",
        "docs/contracts/cli-model-list-v2.examples.json",
        "docs/contracts/cli-output-v1.schema.json",
        "docs/contracts/cli-output-v1.examples.json",
        "docs/contracts/cli-error-catalog-v1.json",
        "docs/contracts/ipc-v7.schema.json",
        "docs/contracts/ipc-v7.examples.json",
        "docs/contracts/ipc-v7-capabilities.json",
        "docs/contracts/p29-acceptance-traceability-v1.json",
        "docs/contracts/cli-config-v3-migration.md",
        "docs/contracts/unreviewed.schema.json",
        "docs/site/index.html",
    ]
    result = subprocess.run(
        ["git", "-C", str(repository), "check-ignore", "-z", "--stdin"],
        input="\0".join([*required, *local_only]) + "\0",
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.stdout.split("\0")[:-1] == local_only


@pytest.mark.parametrize("suffix", ["schema.json", "examples.json", "json"])
def test_new_contract_version_replaces_the_previous_input(
    repository: Path, suffix: str
) -> None:
    manifest = repository / "packaging/document-inputs.txt"
    initial = manifest.read_text()
    old = f"docs/contracts/output-v2.{suffix}"
    current = f"docs/contracts/output-v3.{suffix}"
    for name in (old, current):
        (repository / name).write_text("{}\n")
    manifest.write_text(f"{initial}{old}\n{current}\n")
    with pytest.raises(source_inputs.InputError, match="multiple versions"):
        source_inputs.check_inputs(repository)
    manifest.write_text(f"{initial}{current}\n")
    assert source_inputs.check_inputs(repository) == 3


def current_checker():
    root = Path(__file__).resolve().parents[3]
    sys.path.insert(0, str(root / "tools/contracts"))
    return importlib.import_module("check_cli_contract")


def test_current_schema_references_never_fall_back_to_retired_files() -> None:
    checker = current_checker()
    schema = checker.load_json(checker.OUTPUT_SCHEMA_PATH)
    documents = {
        checker.OUTPUT_SCHEMA_PATH.name: schema,
        checker.REMOTE_CONFIG_SCHEMA_PATH.name: checker.load_json(
            checker.REMOTE_CONFIG_SCHEMA_PATH
        ),
    }
    checker.validate_contract_references(documents)
    schema["$defs"]["progress"] = {"$ref": "cli-output-v1.schema.json#/$defs/progress"}
    with pytest.raises(checker.ContractError, match="non-current contract"):
        checker.validate_contract_references(documents)


@pytest.mark.parametrize("protocol", [6, 7, 9])
def test_current_ipc_examples_reject_other_protocol_versions(protocol: int) -> None:
    checker = current_checker()
    validator = checker.Draft202012Validator(checker.load_json(checker.IPC_SCHEMA_PATH))
    examples = checker.load_json(checker.IPC_EXAMPLES_PATH)["examples"]
    for example in examples:
        request = copy.deepcopy(example["request"])
        request["protocol_version"] = protocol
        assert not validator.is_valid(request), example["name"]


def test_current_ipc_examples_reject_unknown_parameters() -> None:
    checker = current_checker()
    validator = checker.Draft202012Validator(checker.load_json(checker.IPC_SCHEMA_PATH))
    examples = checker.load_json(checker.IPC_EXAMPLES_PATH)["examples"]
    for example in examples:
        request = copy.deepcopy(example["request"])
        request["params"]["extra"] = True
        assert not validator.is_valid(request), example["name"]

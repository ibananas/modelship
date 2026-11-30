from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
COMPOSE_HELPER = REPOSITORY_ROOT / "tools/phase28/docker-compose.sh"
COMPOSE_SMOKE = REPOSITORY_ROOT / "tools/phase28/docker-compose-smoke.sh"


def write_executable(path: Path, contents: str) -> None:
    path.write_text(contents, encoding="utf-8")
    path.chmod(0o755)


def run_helper(
    tmp_path: Path, docker: str, standalone: str | None
) -> subprocess.CompletedProcess[str]:
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    write_executable(fake_bin / "docker", docker)
    if standalone is not None:
        write_executable(fake_bin / "docker-compose", standalone)
    environment = os.environ.copy()
    environment["PATH"] = f"{fake_bin}:/usr/bin:/bin"
    return subprocess.run(
        [
            "bash",
            "-c",
            (
                'set -Eeuo pipefail; source "$1"; modelship_compose_version; '
                "modelship_compose config --format json"
            ),
            "compose-test",
            str(COMPOSE_HELPER),
        ],
        env=environment,
        text=True,
        capture_output=True,
        check=False,
    )


PLUGIN_DOCKER = """#!/usr/bin/env bash
set -Eeuo pipefail
[[ "$1" == compose ]]
shift
if [[ "$1" == version ]]; then
    [[ "${2:-}" != --short ]] || printf 'v2.40.1\n'
else
    printf 'plugin:%s\n' "$*"
fi
"""

STANDALONE = """#!/usr/bin/env bash
set -Eeuo pipefail
if [[ "$1" == version ]]; then
    [[ "${2:-}" != --short ]] || printf '2.39.2\n'
else
    printf 'standalone:%s\n' "$*"
fi
"""


def test_compose_prefers_docker_plugin(tmp_path: Path) -> None:
    result = run_helper(
        tmp_path,
        PLUGIN_DOCKER,
        "#!/usr/bin/env bash\nprintf 'unexpected standalone\\n'\n",
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout == "2.40.1\nplugin:config --format json\n"


def test_compose_falls_back_to_standalone_v2(tmp_path: Path) -> None:
    result = run_helper(tmp_path, "#!/usr/bin/env bash\nexit 1\n", STANDALONE)

    assert result.returncode == 0, result.stderr
    assert result.stdout == "2.39.2\nstandalone:config --format json\n"


def test_compose_rejects_missing_command(tmp_path: Path) -> None:
    result = run_helper(tmp_path, "#!/usr/bin/env bash\nexit 1\n", None)

    assert result.returncode == 2
    assert "Docker Compose v2 is unavailable" in result.stderr


def test_compose_rejects_non_v2_version(tmp_path: Path) -> None:
    standalone = STANDALONE.replace("2.39.2", "1.29.2")
    result = run_helper(tmp_path, "#!/usr/bin/env bash\nexit 1\n", standalone)

    assert result.returncode == 2
    assert "Docker Compose must report a valid v2 version" in result.stderr


def test_container_smoke_retries_zero_exit_non_json_exec(tmp_path: Path) -> None:
    source = tmp_path / "source"
    binary_directory = tmp_path / "bin"
    fake_bin = tmp_path / "fake-bin"
    state_file = tmp_path / "status-calls"
    for relative_path in (
        "packaging/examples/compose.yaml",
        "packaging/examples/modelship-container-entrypoint.sh",
        "tools/phase28/docker-compose.sh",
        "tools/phase28/verify_container_example.py",
    ):
        destination = source / relative_path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPOSITORY_ROOT / relative_path, destination)
    binary_directory.mkdir()
    (binary_directory / "modelship").touch()
    (binary_directory / "modelshipd").touch()
    fake_bin.mkdir()
    write_executable(
        fake_bin / "docker-compose",
        """#!/usr/bin/env bash
set -Eeuo pipefail
if [[ "$1" == version ]]; then
    [[ "${2:-}" != --short ]] || printf '2.39.2\\n'
    exit 0
fi
cat <<'JSON'
{"services":{"modelship":{"command":["server","start","--foreground","--port","8443","--json"],"read_only":true,"init":true,"restart":"unless-stopped","ports":[{"target":8443,"published":8443}],"volumes":[{"type":"bind","target":"/var/lib/modelship/home"},{"type":"bind","target":"/var/lib/modelship/storage"}],"cap_drop":["ALL"]}}}
JSON
""",
    )
    write_executable(
        fake_bin / "docker",
        """#!/usr/bin/env bash
set -Eeuo pipefail
case "$1" in
    compose)
        exit 1
        ;;
    run)
        if [[ "$*" == *"--detach"* ]]; then
            printf 'fake-container\\n'
        elif [[ "$*" == *"server status --json"* ]]; then
            count=0
            [[ ! -f "${FAKE_DOCKER_STATE}" ]] || read -r count < "${FAKE_DOCKER_STATE}"
            count=$((count + 1))
            printf '%s\\n' "${count}" > "${FAKE_DOCKER_STATE}"
            if (( count == 1 )); then
                printf 'OCI runtime exec failed: connection reset by peer\\n'
            else
                printf '%s\\n' '{"schema_version":"2","type":"server_status","data":{"runtime_state":"running","desired_running":true,"host":"0.0.0.0","port":8443}}'
            fi
        elif [[ "$*" == *"config --json"* ]]; then
            printf '%s\\n' '{"schema_version":"2","type":"config","data":{"storage":"/var/lib/modelship/storage"}}'
        else
            exit 2
        fi
        ;;
    exec)
        printf 'docker exec must not be used by the container smoke\\n' >&2
        exit 2
        ;;
    inspect)
        printf '%s\\n' '[{"HostConfig":{"NetworkMode":"none"},"Mounts":[{"Destination":"/var/lib/modelship/home","RW":true},{"Destination":"/var/lib/modelship/storage","RW":true},{"Destination":"/opt/modelship/bin","RW":false}]}]'
        ;;
    logs|stop|rm)
        ;;
    *)
        exit 2
        ;;
esac
""",
    )
    environment = os.environ.copy()
    environment["FAKE_DOCKER_STATE"] = str(state_file)
    environment["PATH"] = f"{fake_bin}:{environment['PATH']}"

    result = subprocess.run(
        [
            str(COMPOSE_SMOKE),
            str(source),
            str(binary_directory),
            "fake-builder",
        ],
        env=environment,
        text=True,
        capture_output=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert state_file.read_text(encoding="utf-8") == "2\n"
    assert "PASS  P28 Compose structure" in result.stdout

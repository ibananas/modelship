#!/usr/bin/env bash
set -Eeuo pipefail

if [[ "$#" -ne 3 ]]; then
    printf 'Usage: %s SOURCE_DIR BIN_DIR BUILDER_IMAGE\n' "${0##*/}" >&2
    exit 2
fi

readonly SOURCE_DIR="$1"
readonly BIN_DIR="$2"
readonly BUILDER_IMAGE="$3"
readonly COMPOSE_FILE="${SOURCE_DIR}/packaging/examples/compose.yaml"
readonly ENTRYPOINT="${SOURCE_DIR}/packaging/examples/modelship-container-entrypoint.sh"
readonly VERIFIER="${SOURCE_DIR}/tools/phase28/verify_container_example.py"
readonly COMPOSE_HELPER="${SOURCE_DIR}/tools/phase28/docker-compose.sh"
readonly TEMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/modelship-container-smoke.XXXXXX")"
readonly CONTAINER="modelship-p28-smoke-$$"
trap 'docker rm -f "${CONTAINER}" >/dev/null 2>&1 || true; rm -rf "${TEMP_ROOT}"' EXIT

for path in \
    "${COMPOSE_FILE}" \
    "${ENTRYPOINT}" \
    "${VERIFIER}" \
    "${COMPOSE_HELPER}" \
    "${BIN_DIR}/modelship" \
    "${BIN_DIR}/modelshipd"; do
    if [[ ! -f "${path}" ]]; then
        printf 'P28 container smoke input is missing: %s\n' "${path}" >&2
        exit 2
    fi
done

# shellcheck source=/dev/null
source "${COMPOSE_HELPER}"
modelship_compose_version >/dev/null
install -d -m 0700 "${TEMP_ROOT}/home" "${TEMP_ROOT}/storage"

MODELSHIP_IMAGE="${BUILDER_IMAGE}" \
MODELSHIP_UID="$(id -u)" \
MODELSHIP_GID="$(id -g)" \
MODELSHIP_HOME_DIR="${TEMP_ROOT}/home" \
MODELSHIP_STORAGE_DIR="${TEMP_ROOT}/storage" \
modelship_compose --file "${COMPOSE_FILE}" config --format json \
    > "${TEMP_ROOT}/compose.json"
PYTHONDONTWRITEBYTECODE=1 python3 "${VERIFIER}" compose "${TEMP_ROOT}/compose.json"

docker run --detach --rm --init \
    --name "${CONTAINER}" \
    --platform linux/amd64 \
    --network none \
    --read-only \
    --user "$(id -u):$(id -g)" \
    --pids-limit 256 \
    --cap-drop ALL \
    --security-opt no-new-privileges \
    --tmpfs /tmp:rw,noexec,nosuid,size=64m,mode=1777 \
    --volume "${TEMP_ROOT}/home:/var/lib/modelship/home" \
    --volume "${TEMP_ROOT}/storage:/var/lib/modelship/storage" \
    --volume "${BIN_DIR}:/opt/modelship/bin:ro" \
    --volume "${ENTRYPOINT}:/opt/modelship/example-entrypoint.sh:ro" \
    --env HOME=/var/lib/modelship \
    --env MODELSHIP_HOME=/var/lib/modelship/home \
    --env MODELSHIP_STORAGE_ROOT=/var/lib/modelship/storage \
    --env MODELSHIP_SERVER_PORT=8443 \
    --env MODELSHIP_DAEMON_PATH=/opt/modelship/bin/modelshipd \
    --env MODELSHIP_WORKER_PYTHON=/bin/false \
    --env PATH=/opt/modelship/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    "${BUILDER_IMAGE}" \
    /opt/modelship/example-entrypoint.sh >/dev/null

modelship_probe() {
    docker run --rm \
        --platform linux/amd64 \
        --network none \
        --read-only \
        --user "$(id -u):$(id -g)" \
        --pids-limit 64 \
        --cap-drop ALL \
        --security-opt no-new-privileges \
        --tmpfs /tmp:rw,noexec,nosuid,size=32m,mode=1777 \
        --volume "${TEMP_ROOT}/home:/var/lib/modelship/home" \
        --volume "${TEMP_ROOT}/storage:/var/lib/modelship/storage" \
        --volume "${BIN_DIR}:/opt/modelship/bin:ro" \
        --env HOME=/var/lib/modelship \
        --env MODELSHIP_HOME=/var/lib/modelship/home \
        --env MODELSHIP_STORAGE_ROOT=/var/lib/modelship/storage \
        --env MODELSHIP_DAEMON_PATH=/bin/false \
        --env MODELSHIP_WORKER_PYTHON=/bin/false \
        --env PATH=/opt/modelship/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
        "${BUILDER_IMAGE}" \
        "$@"
}

for _attempt in $(seq 1 100); do
    if modelship_probe \
        /opt/modelship/bin/modelship server status --json \
        > "${TEMP_ROOT}/status.candidate.json" \
        2> "${TEMP_ROOT}/status.err" && \
        PYTHONDONTWRITEBYTECODE=1 python3 "${VERIFIER}" \
            status "${TEMP_ROOT}/status.candidate.json" \
            >/dev/null 2>&1 && \
        modelship_probe \
            /opt/modelship/bin/modelship config --json \
            > "${TEMP_ROOT}/config.candidate.json" \
            2> "${TEMP_ROOT}/config.err" && \
        PYTHONDONTWRITEBYTECODE=1 python3 "${VERIFIER}" \
            config "${TEMP_ROOT}/config.candidate.json" \
            >/dev/null 2>&1; then
        mv "${TEMP_ROOT}/status.candidate.json" "${TEMP_ROOT}/status.json"
        mv "${TEMP_ROOT}/config.candidate.json" "${TEMP_ROOT}/config.json"
        break
    fi
    sleep 0.05
done
if [[ ! -s "${TEMP_ROOT}/status.json" || \
    ! -s "${TEMP_ROOT}/config.json" ]]; then
    for diagnostic in \
        status.candidate.json status.err \
        config.candidate.json config.err; do
        if [[ -s "${TEMP_ROOT}/${diagnostic}" ]]; then
            printf '%s:\n' "${diagnostic}" >&2
            cat "${TEMP_ROOT}/${diagnostic}" >&2
        fi
    done
    docker logs "${CONTAINER}" >&2 || true
    printf 'P28 container server did not become ready.\n' >&2
    exit 4
fi
docker inspect "${CONTAINER}" > "${TEMP_ROOT}/inspect.json"
PYTHONDONTWRITEBYTECODE=1 python3 "${VERIFIER}" status "${TEMP_ROOT}/status.json"
PYTHONDONTWRITEBYTECODE=1 python3 "${VERIFIER}" config "${TEMP_ROOT}/config.json"
PYTHONDONTWRITEBYTECODE=1 python3 "${VERIFIER}" inspect "${TEMP_ROOT}/inspect.json"
docker stop --time 10 "${CONTAINER}" >/dev/null

printf 'PASS  P28 Compose structure and network=none fixed-port home/storage Docker smoke\n'

#!/usr/bin/env bash

modelship_compose() {
    if docker compose version >/dev/null 2>&1; then
        docker compose "$@"
        return
    fi
    if command -v docker-compose >/dev/null 2>&1 && \
        docker-compose version >/dev/null 2>&1; then
        docker-compose "$@"
        return
    fi
    printf 'Docker Compose v2 is unavailable as a plugin or standalone command.\n' >&2
    return 2
}

modelship_compose_version() {
    local version

    version="$(modelship_compose version --short)" || return
    version="${version#v}"
    if [[ ! "${version}" =~ ^2\.[0-9]+\.[0-9]+([+-][0-9A-Za-z.-]+)?$ ]]; then
        printf 'Docker Compose must report a valid v2 version: %s\n' \
            "${version:-<empty>}" >&2
        return 2
    fi
    printf '%s\n' "${version}"
}

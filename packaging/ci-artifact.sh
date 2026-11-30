#!/usr/bin/env bash
set -Eeuo pipefail

if [[ "$#" != 1 || ( "$1" != x86_64 && "$1" != aarch64 ) ]]; then
    printf 'Usage: %s x86_64|aarch64\n' "${0##*/}" >&2
    exit 2
fi
readonly REPOSITORY_ROOT="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
readonly VERSION="$(sed -n 's/^version = "\([^"]*\)"/\1/p' "${REPOSITORY_ROOT}/Cargo.toml")"
if [[ ! "${VERSION}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    printf 'Cannot determine a unique release version from Cargo.toml.\n' >&2
    exit 2
fi
readonly NAME="modelship-${VERSION}-linux-$1"
cd "${REPOSITORY_ROOT}"
if [[ ! -f "dist/${NAME}.tar.gz" || ! -f dist/SHA256SUMS ]]; then
    printf 'Expected CI release archive or checksum file is missing: %s\n' "${NAME}" >&2
    exit 4
fi
readonly EXPECTED="$(awk -v name="${NAME}.tar.gz" '$2 == name {print $1}' dist/SHA256SUMS)"
if [[ ! "${EXPECTED}" =~ ^[0-9a-f]{64}$ ]]; then
    printf 'Expected CI archive has no unique checksum: %s\n' "${NAME}" >&2
    exit 4
fi
printf '%s  %s\n' "${EXPECTED}" "dist/${NAME}.tar.gz" | sha256sum --check --status
printf 'name=%s\narchive=dist/%s.tar.gz\n' "${NAME}" "${NAME}"

#!/bin/sh
set -eu

VERSION="0.4.7"
BUNDLE_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
INSTALL_PREFIX=${HOME:?HOME is required}/.local
CUSTOM_PREFIX=0
UPDATE_PATH=1

usage() {
    printf '%s\n' "Usage: ./install.sh [--prefix PATH] [--no-path-update]"
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --prefix)
            [ "$#" -ge 2 ] || { usage >&2; exit 2; }
            INSTALL_PREFIX=$2
            CUSTOM_PREFIX=1
            shift 2
            ;;
        --no-path-update)
            UPDATE_PATH=0
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            printf 'Unknown argument: %s\n' "$1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

[ "$(uname -s)" = "Linux" ] || {
    printf '%s\n' "ModelShip V0.4.7 supports Linux only." >&2
    exit 2
}
for required in \
    "$BUNDLE_DIR/bin/modelship" \
    "$BUNDLE_DIR/bin/modelshipd" \
    "$BUNDLE_DIR/MANIFEST.sha256" \
    "$BUNDLE_DIR/PLATFORM" \
    "$BUNDLE_DIR/runtime/PYTHON_RUNTIME" \
    "$BUNDLE_DIR/runtime/python/bin/python3" \
    "$BUNDLE_DIR/worker/pyproject.toml" \
    "$BUNDLE_DIR/worker/requirements-runtime.lock" \
    "$BUNDLE_DIR/wheelhouse/modelship_worker-$VERSION-py3-none-any.whl"
do
    [ -f "$required" ] || {
        printf 'Release package is incomplete: %s is missing.\n' "$required" >&2
        exit 3
    }
done
[ -d "$BUNDLE_DIR/wheelhouse" ] || {
    printf 'Release package is incomplete: %s is missing.\n' \
        "$BUNDLE_DIR/wheelhouse" >&2
    exit 3
}

command -v sha256sum >/dev/null 2>&1 || {
    printf '%s\n' "sha256sum is required to verify the release manifest." >&2
    exit 3
}
(CDPATH= cd -- "$BUNDLE_DIR" && sha256sum --quiet -c MANIFEST.sha256) || {
    printf '%s\n' "Release package manifest verification failed." >&2
    exit 3
}

platform_error() {
    printf 'Invalid release platform metadata: %s\n' "$1" >&2
    exit 3
}

PLATFORM_FORMAT_VERSION=""
PLATFORM_OS=""
PLATFORM_ARCH=""
PLATFORM_LIBC=""
PLATFORM_GLIBC_MIN=""
PLATFORM_RUST_TARGET=""
while IFS='=' read -r key value; do
    case "$key" in
        format_version)
            [ -z "$PLATFORM_FORMAT_VERSION" ] || platform_error "duplicate format_version"
            PLATFORM_FORMAT_VERSION=$value
            ;;
        os)
            [ -z "$PLATFORM_OS" ] || platform_error "duplicate os"
            PLATFORM_OS=$value
            ;;
        arch)
            [ -z "$PLATFORM_ARCH" ] || platform_error "duplicate arch"
            PLATFORM_ARCH=$value
            ;;
        libc)
            [ -z "$PLATFORM_LIBC" ] || platform_error "duplicate libc"
            PLATFORM_LIBC=$value
            ;;
        glibc_min)
            [ -z "$PLATFORM_GLIBC_MIN" ] || platform_error "duplicate glibc_min"
            PLATFORM_GLIBC_MIN=$value
            ;;
        rust_target)
            [ -z "$PLATFORM_RUST_TARGET" ] || platform_error "duplicate rust_target"
            PLATFORM_RUST_TARGET=$value
            ;;
        *)
            platform_error "unknown field $key"
            ;;
    esac
done < "$BUNDLE_DIR/PLATFORM"

[ "$PLATFORM_FORMAT_VERSION" = "1" ] || platform_error "unsupported format version"
[ "$PLATFORM_OS" = "linux" ] || platform_error "unsupported operating system"
[ "$PLATFORM_LIBC" = "glibc" ] || platform_error "unsupported C library"
case "$PLATFORM_ARCH:$PLATFORM_RUST_TARGET" in
    x86_64:x86_64-unknown-linux-gnu|aarch64:aarch64-unknown-linux-gnu) ;;
    *) platform_error "architecture and Rust target do not match" ;;
esac

case "$(uname -m)" in
    x86_64|amd64) HOST_ARCH="x86_64" ;;
    aarch64|arm64) HOST_ARCH="aarch64" ;;
    *)
        printf 'Unsupported Linux architecture: %s\n' "$(uname -m)" >&2
        exit 2
        ;;
esac
[ "$HOST_ARCH" = "$PLATFORM_ARCH" ] || {
    printf 'This package requires Linux %s; this host is %s.\n' \
        "$PLATFORM_ARCH" "$HOST_ARCH" >&2
    exit 2
}

version_at_least() {
    case "$1:$2" in
        *[!0-9.:]*|*:|:*|*.*.*:*) return 1 ;;
    esac
    current_major=${1%%.*}
    current_tail=${1#*.}
    current_minor=${current_tail%%.*}
    required_major=${2%%.*}
    required_tail=${2#*.}
    required_minor=${required_tail%%.*}
    [ "$current_major" -gt "$required_major" ] || {
        [ "$current_major" -eq "$required_major" ] &&
            [ "$current_minor" -ge "$required_minor" ]
    }
}

GLIBC_DESCRIPTION=$(getconf GNU_LIBC_VERSION 2>/dev/null) || {
    printf '%s\n' "GNU libc is required by this release package." >&2
    exit 3
}
case "$GLIBC_DESCRIPTION" in
    "glibc "*) HOST_GLIBC=${GLIBC_DESCRIPTION#glibc } ;;
    *) platform_error "cannot determine the host glibc version" ;;
esac
version_at_least "$HOST_GLIBC" "$PLATFORM_GLIBC_MIN" || {
    printf 'This package requires glibc %s or newer; this host has glibc %s.\n' \
        "$PLATFORM_GLIBC_MIN" "$HOST_GLIBC" >&2
    exit 3
}

mkdir -p "$INSTALL_PREFIX"
INSTALL_PREFIX=$(CDPATH= cd -- "$INSTALL_PREFIX" && pwd)
BIN_DIR="$INSTALL_PREFIX/bin"
LIB_DIR="$INSTALL_PREFIX/lib/modelship"
DOC_DIR="$INSTALL_PREFIX/share/doc/modelship"
RELEASES_DIR="$LIB_DIR/releases"
STAGING_DIR="$RELEASES_DIR/.install-$VERSION-$$"
FINAL_RELEASE="$RELEASES_DIR/$VERSION"
PATH_PROFILE=""
PATH_LINE=""
PATH_PROFILE_CHANGED=0
SHELL_NAME=${SHELL:-}
SHELL_NAME=${SHELL_NAME##*/}
DAEMON_HOME=${MODELSHIP_HOME:-"$HOME/.modelship"}
PREVIOUS_DAEMON_HOME=""
if [ -f "$LIB_DIR/DAEMON_HOME" ]; then
    IFS= read -r PREVIOUS_DAEMON_HOME < "$LIB_DIR/DAEMON_HOME" || true
fi

stop_existing_daemon() {
    daemon_home=$1
    [ -n "$daemon_home" ] || return 0
    "$BUNDLE_DIR/bin/modelshipd" \
        --home "$daemon_home" __shutdown-existing || {
        printf 'Cannot safely replace ModelShip while its daemon for %s is running.\n' \
            "$daemon_home" >&2
        exit 3
    }
}

configure_path() {
    [ "$UPDATE_PATH" -eq 1 ] || return 0
    case ":${PATH:-}:" in
        *:"$BIN_DIR":*) return 0 ;;
    esac

    case "$SHELL_NAME" in
        bash) PATH_PROFILE="$HOME/.bashrc" ;;
        zsh) PATH_PROFILE="$HOME/.zshrc" ;;
        fish)
            PATH_PROFILE="$HOME/.config/fish/config.fish"
            mkdir -p "$HOME/.config/fish"
            ;;
        *) PATH_PROFILE="$HOME/.profile" ;;
    esac

    if [ "$CUSTOM_PREFIX" -eq 0 ]; then
        case "$SHELL_NAME" in
            fish)
                PATH_LINE='fish_add_path "$HOME/.local/bin" # Added by ModelShip installer'
                ;;
            *)
                PATH_LINE='export PATH="$HOME/.local/bin:$PATH" # Added by ModelShip installer'
                ;;
        esac
    else
        case "$BIN_DIR" in
            *[!abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_./:@%+=,-]*)
                printf 'Cannot safely add %s to a shell profile; add it to PATH manually.\n' \
                    "$BIN_DIR" >&2
                PATH_PROFILE=""
                return 0
                ;;
        esac
        case "$SHELL_NAME" in
            fish)
                PATH_LINE="fish_add_path \"$BIN_DIR\" # Added by ModelShip installer"
                ;;
            *)
                PATH_LINE="export PATH=\"$BIN_DIR:\$PATH\" # Added by ModelShip installer"
                ;;
        esac
    fi

    line_present=0
    if [ -f "$PATH_PROFILE" ]; then
        existing_line=""
        while IFS= read -r existing_line || [ -n "$existing_line" ]; do
            if [ "$existing_line" = "$PATH_LINE" ]; then
                line_present=1
                break
            fi
        done < "$PATH_PROFILE"
    fi
    if [ "$line_present" -eq 1 ]; then
        return 0
    fi

    if printf '\n%s\n' "$PATH_LINE" >> "$PATH_PROFILE"; then
        printf '%s\n' "$PATH_PROFILE" > "$LIB_DIR/PATH_PROFILE"
        printf '%s\n' "$PATH_LINE" > "$LIB_DIR/PATH_LINE"
        chmod 0600 "$LIB_DIR/PATH_PROFILE" "$LIB_DIR/PATH_LINE"
        PATH_PROFILE_CHANGED=1
    else
        printf 'Cannot update shell profile %s; add %s to PATH manually.\n' \
            "$PATH_PROFILE" "$BIN_DIR" >&2
        PATH_PROFILE=""
        PATH_LINE=""
    fi
}

cleanup() {
    rm -rf -- "$STAGING_DIR"
}
trap cleanup EXIT HUP INT TERM

mkdir -p "$BIN_DIR" "$RELEASES_DIR" "$DOC_DIR"
mkdir -p "$STAGING_DIR/venv"
RUNTIME_TEMPLATE=${MODELSHIP_INSTALL_RUNTIME_TEMPLATE:-}
if [ -n "$RUNTIME_TEMPLATE" ]; then
    [ -d "$RUNTIME_TEMPLATE" ] || {
        printf 'Prepared runtime template is missing: %s\n' "$RUNTIME_TEMPLATE" >&2
        exit 3
    }
    cp -a "$RUNTIME_TEMPLATE/." "$STAGING_DIR/venv/"
else
    cp -a "$BUNDLE_DIR/runtime/python/." "$STAGING_DIR/venv/"
fi
BUNDLED_PYTHON="$STAGING_DIR/venv/bin/python3"
"$BUNDLED_PYTHON" -I -c \
    'import sys; raise SystemExit(0 if sys.version_info[:3] == (3, 10, 20) else 1)' || {
    printf '%s\n' "The bundled Python 3.10 runtime failed its self-check." >&2
    exit 3
}
if [ -z "$RUNTIME_TEMPLATE" ]; then
    "$BUNDLED_PYTHON" -I -m pip --isolated install \
        --disable-pip-version-check \
        --no-input \
        --no-index \
        --only-binary=:all: \
        --find-links "$BUNDLE_DIR/wheelhouse" \
        --requirement "$BUNDLE_DIR/worker/requirements-runtime.lock" \
        "$BUNDLE_DIR/wheelhouse/modelship_worker-$VERSION-py3-none-any.whl"
fi
"$BUNDLED_PYTHON" -I -c \
    'from modelship_worker import WORKER_PROTOCOL_VERSION; assert WORKER_PROTOCOL_VERSION == 2'

if [ -n "$PREVIOUS_DAEMON_HOME" ] && \
    [ "$PREVIOUS_DAEMON_HOME" != "$DAEMON_HOME" ]; then
    stop_existing_daemon "$PREVIOUS_DAEMON_HOME"
fi
stop_existing_daemon "$DAEMON_HOME"

rm -rf -- "$FINAL_RELEASE"
mv -- "$STAGING_DIR" "$FINAL_RELEASE"
ln -sfn "releases/$VERSION/venv" "$LIB_DIR/venv"

install -m 0755 "$BUNDLE_DIR/bin/modelship" "$BIN_DIR/modelship"
install -m 0755 "$BUNDLE_DIR/bin/modelshipd" "$BIN_DIR/modelshipd"
install -m 0644 "$BUNDLE_DIR/LICENSE" "$DOC_DIR/LICENSE"
install -m 0644 "$BUNDLE_DIR/README.md" "$DOC_DIR/README.md"
install -m 0644 "$BUNDLE_DIR/README.en.md" "$DOC_DIR/README.en.md"
install -m 0644 "$BUNDLE_DIR/THIRD_PARTY_LICENSES.md" "$DOC_DIR/THIRD_PARTY_LICENSES.md"
if [ -d "$BUNDLE_DIR/docs" ]; then
    cp -R "$BUNDLE_DIR/docs/." "$DOC_DIR/"
fi
printf '{"version":"%s","prefix":"%s"}\n' "$VERSION" "$INSTALL_PREFIX" > "$LIB_DIR/INSTALLATION.json"
chmod 0644 "$LIB_DIR/INSTALLATION.json"
printf '%s\n' "$DAEMON_HOME" > "$LIB_DIR/DAEMON_HOME"
chmod 0600 "$LIB_DIR/DAEMON_HOME"
configure_path

"$BIN_DIR/modelship" --version
"$BIN_DIR/modelshipd" --version
printf 'Installed ModelShip %s in %s\n' "$VERSION" "$INSTALL_PREFIX"
case ":${PATH:-}:" in
    *:"$BIN_DIR":*) ;;
    *)
        if [ "$PATH_PROFILE_CHANGED" -eq 1 ]; then
            printf 'Added ModelShip to PATH in %s.\n' "$PATH_PROFILE"
        elif [ -n "$PATH_PROFILE" ] && [ -n "$PATH_LINE" ]; then
            printf 'ModelShip PATH entry is already present in %s.\n' "$PATH_PROFILE"
        else
            printf 'Add %s to PATH to run modelship.\n' "$BIN_DIR"
        fi
        case "$SHELL_NAME" in
            fish) printf 'For this shell, run: set -gx PATH "%s" $PATH\n' "$BIN_DIR" ;;
            *) printf 'For this shell, run: export PATH="%s:$PATH"\n' "$BIN_DIR" ;;
        esac
        printf '%s\n' 'New terminal sessions will use the updated shell profile.'
        ;;
esac

#!/bin/sh
set -eu

BUNDLE_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
INSTALL_PREFIX=${HOME:?HOME is required}/.local

usage() {
    printf '%s\n' "Usage: ./uninstall.sh [--prefix PATH]"
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --prefix)
            [ "$#" -ge 2 ] || { usage >&2; exit 2; }
            INSTALL_PREFIX=$2
            shift 2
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

[ -d "$INSTALL_PREFIX" ] || {
    printf 'Install prefix does not exist: %s\n' "$INSTALL_PREFIX" >&2
    exit 2
}
INSTALL_PREFIX=$(CDPATH= cd -- "$INSTALL_PREFIX" && pwd)
LIB_DIR="$INSTALL_PREFIX/lib/modelship"
[ -f "$LIB_DIR/INSTALLATION.json" ] || {
    printf 'No ModelShip installation marker found under %s.\n' "$INSTALL_PREFIX" >&2
    exit 2
}
DAEMON_HOME=${MODELSHIP_HOME:-"$HOME/.modelship"}
if [ -f "$LIB_DIR/DAEMON_HOME" ]; then
    recorded_daemon_home=""
    IFS= read -r recorded_daemon_home < "$LIB_DIR/DAEMON_HOME" || true
    if [ -n "$recorded_daemon_home" ]; then
        DAEMON_HOME=$recorded_daemon_home
    fi
fi

SHUTDOWN_BINARY="$BUNDLE_DIR/bin/modelshipd"
if [ ! -x "$SHUTDOWN_BINARY" ]; then
    SHUTDOWN_BINARY="$INSTALL_PREFIX/bin/modelshipd"
fi
[ -x "$SHUTDOWN_BINARY" ] || {
    printf '%s\n' \
        'Cannot verify that the ModelShip daemon is stopped; refusing to uninstall.' >&2
    exit 3
}
"$SHUTDOWN_BINARY" --home "$DAEMON_HOME" __shutdown-existing || {
    printf 'Cannot safely uninstall ModelShip while its daemon for %s is running.\n' \
        "$DAEMON_HOME" >&2
    exit 3
}

remove_managed_path_entry() {
    [ -f "$LIB_DIR/PATH_PROFILE" ] && [ -f "$LIB_DIR/PATH_LINE" ] || return 0
    path_profile=""
    path_line=""
    IFS= read -r path_profile < "$LIB_DIR/PATH_PROFILE" || true
    IFS= read -r path_line < "$LIB_DIR/PATH_LINE" || true
    case "$path_profile" in
        "$HOME/.bashrc"|"$HOME/.zshrc"|"$HOME/.profile"|"$HOME/.config/fish/config.fish") ;;
        *)
            printf 'Ignoring invalid managed PATH profile: %s\n' "$path_profile" >&2
            return 0
            ;;
    esac
    case "$path_line" in
        *"# Added by ModelShip installer") ;;
        *)
            printf '%s\n' 'Ignoring invalid managed PATH entry.' >&2
            return 0
            ;;
    esac
    [ -f "$path_profile" ] || return 0

    path_temp="$LIB_DIR/.path-profile-$$"
    : > "$path_temp"
    path_removed=0
    existing_line=""
    while IFS= read -r existing_line || [ -n "$existing_line" ]; do
        if [ "$existing_line" = "$path_line" ]; then
            path_removed=1
        else
            printf '%s\n' "$existing_line" >> "$path_temp"
        fi
    done < "$path_profile"
    if [ "$path_removed" -eq 1 ]; then
        if cp "$path_temp" "$path_profile"; then
            printf 'Removed ModelShip PATH entry from %s.\n' "$path_profile"
        else
            printf 'Could not remove ModelShip PATH entry from %s.\n' \
                "$path_profile" >&2
        fi
    fi
    rm -f -- "$path_temp"
}

remove_managed_path_entry
rm -f -- "$INSTALL_PREFIX/bin/modelship" "$INSTALL_PREFIX/bin/modelshipd"
rm -rf -- "$LIB_DIR" "$INSTALL_PREFIX/share/doc/modelship"
printf 'Uninstalled ModelShip from %s.\n' "$INSTALL_PREFIX"
printf 'Model data and configuration under %s were retained.\n' "$DAEMON_HOME"

#!/bin/sh
set -eu

: "${MODELSHIP_HOME:?MODELSHIP_HOME is required}"
: "${MODELSHIP_STORAGE_ROOT:?MODELSHIP_STORAGE_ROOT is required}"
: "${MODELSHIP_SERVER_PORT:=8443}"

modelship config --storage "$MODELSHIP_STORAGE_ROOT" --json >/tmp/modelship-config.json
exec modelship server start \
    --foreground \
    --host 0.0.0.0 \
    --port "$MODELSHIP_SERVER_PORT" \
    --json

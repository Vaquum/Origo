#!/usr/bin/env bash
# Run offline on the shared Docker host. Never remove the production volume.
set -euo pipefail

volume=tdw-control-plane_arrow
dst=/srv/origo/arrow

require_offline() {
    local attached
    attached=$(docker ps -aq --filter "volume=$volume")
    if [[ -n "$attached" ]]; then
        echo "Containers still reference $volume: $attached" >&2
        return 1
    fi
}

require_space() {
    local directory=$1 required=$2 available
    available=$(df -B1 --output=avail "$directory" | tail -1)
    if (( available < required )); then
        echo "Need $required bytes free at $directory, found $available" >&2
        return 1
    fi
}

verify_copy() {
    local changes
    changes=$(rsync -aHAXnci --numeric-ids --delete "$1/" "$2/")
    if [[ -n "$changes" ]]; then
        echo "Copy differs at $2" >&2
        return 1
    fi
}

probe_mount() (
    probe=$(docker volume create --driver local --opt type=none --opt o=bind --opt "device=$dst")
    [[ "$probe" =~ ^[a-f0-9]{64}$ ]]
    trap 'docker volume rm "$probe" >/dev/null' EXIT
    docker run --rm --network none --mount "type=volume,src=$probe,dst=/opt/arrow,volume-nocopy" \
        --entrypoint python "$APP_IMAGE" -c '
from pathlib import Path
import os
import polars as pl
root = Path("/opt/arrow")
if not os.access(root, os.W_OK):
    raise SystemExit("Writer cannot access store")
files = list(root.glob("*/latest.arrow"))
if not files:
    raise SystemExit("No mounted series")
for path in files:
    pl.read_ipc_schema(path)
'
    docker run --rm --network none --user 10001:10001 \
        --mount "type=bind,src=$dst,dst=/opt/arrow,readonly" \
        --entrypoint python "$APP_IMAGE" -c '
from pathlib import Path
root = Path("/opt/arrow")
directories = [path for path in root.iterdir() if path.is_dir()]
if not directories:
    raise SystemExit("No readable series for Grid")
for directory in directories:
    with (directory / "latest.arrow").open("rb") as stream:
        if stream.read(6) != b"ARROW1":
            raise SystemExit(directory)
'
)

prepare_copy() {
    : "${BACKUP:?Set an absolute path on an independent backup filesystem}"
    : "${APP_IMAGE:?Set the current Dagster image}"
    : "${RESERVE_BYTES:?Set the free space to preserve for capture and growth}"
    [[ "$RESERVE_BYTES" =~ ^[1-9][0-9]{0,17}$ ]]
    local src docker_root source_size parent destination_parent
    require_offline
    src=$(docker volume inspect --format '{{.Mountpoint}}' "$volume")
    test "$(docker volume inspect --format '{{.Driver}}{{if .Options}} configured{{end}}' "$volume")" = local
    test -d "$src"
    docker_root=$(docker info --format '{{.DockerRootDir}}')
    test -d "$docker_root"
    parent=$(dirname "$BACKUP")
    destination_parent=$(dirname "$dst")
    test -d "$parent"
    test "$(realpath -m "$destination_parent")" = "$destination_parent"
    mkdir -p "$destination_parent"
    test "$(realpath -m "$dst")" = "$dst"
    test "$(realpath -m "$BACKUP")" = "$BACKUP"
    [[ "$BACKUP/" != "$docker_root/"* && "$dst/" != "$docker_root/"* ]]
    [[ "$BACKUP/" != "$dst/"* && "$dst/" != "$BACKUP/"* ]]
    local backup_device source_device destination_device
    backup_device=$(stat -c %d "$parent")
    source_device=$(stat -c %d "$src")
    destination_device=$(stat -c %d "$destination_parent")
    [[ "$backup_device" != "$source_device" && "$backup_device" != "$destination_device" ]]
    source_size=$(du -sB1 --apparent-size "$src" | cut -f1)
    require_space "$destination_parent" "$((source_size + RESERVE_BYTES))"
    require_space "$parent" "$((source_size + RESERVE_BYTES))"
    mkdir "$dst" "$BACKUP"
    rsync -aHAX --numeric-ids "$src/" "$BACKUP/"
    require_offline
    require_space "$destination_parent" "$((source_size + RESERVE_BYTES))"
    rsync -aHAX --numeric-ids "$src/" "$dst/"
    python3 - "$dst" <<'PY'
import sys
from pathlib import Path
from check_arrow_volume import check_store

check_store(Path(sys.argv[1]))
PY
    probe_mount
    require_offline
    verify_copy "$src" "$BACKUP"
    verify_copy "$src" "$dst"
    require_space "$destination_parent" "$RESERVE_BYTES"
    require_space "$parent" "$RESERVE_BYTES"
    require_offline
    find "$src" -mindepth 2 -maxdepth 2 -name latest.arrow -printf '%P %l\n' | sort
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    cd "$(dirname "$0")"
    prepare_copy
fi

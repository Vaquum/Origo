# Move the shared Arrow volume

The shared engine keeps the name `tdw-control-plane_arrow` and mounts
`/srv/origo/arrow` through the local volume driver. Grid reads that host
directory directly, read-only, on its separate engine. Leave Furnace in
charge of predictions during this migration. Keep Grid serving disabled.

## Before merging the deployment change

Schedule a maintenance window. Pause deployments and new publications.
Inventory **all** containers using the volume, including stopped ones,
and save the Compose projects, image versions and service names needed
to recreate them. Include consumers outside Origo. Do not proceed if any
container lacks a known restart procedure.

On the TDW host, use the shared Docker engine. Record the existing
volume inspection and the list of series, latest timestamps and link
targets. Confirm that the existing volume is a local Docker volume with
no driver options. If already migrated, run the preflight instead.

```sh
docker volume inspect tdw-control-plane_arrow
docker ps -a --filter volume=tdw-control-plane_arrow
```

Stop the affected services, including the provisional publishers and
Dagster runs. Wait for in-flight writes to finish. Remove only the
affected containers through their owning projects, preserving volumes.
Confirm no container still references this volume. Do not stop unrelated
capture services or run a project-wide volume cleanup.

## Copy and verify

Use a fresh destination and an independent backup outside the destination
and Docker's data directory. Verify space for both copies and enough
remaining room for live updates. Run the following in a root Bash shell
with `BACKUP` set to a new, absolute backup directory. The mountpoint is
only a read source for this one-time offline copy.

```bash
set -euo pipefail
volume=tdw-control-plane_arrow
src=$(docker volume inspect --format '{{.Mountpoint}}' "$volume")
dst=/srv/origo/arrow
test -d "$src"
test -n "${BACKUP:?Set an independent backup directory}"
attached=$(docker ps -aq --filter volume="$volume")
test -z "$attached"
test "$(docker volume inspect --format '{{.Driver}}{{if .Options}} configured{{end}}' "$volume")" = local
test -n "$(find "$src" -mindepth 2 -maxdepth 2 -name latest.arrow -print -quit)"
du -sh "$src"
mkdir -p /srv/origo
test "$(realpath -m "$dst")" = "$dst"
test "$(realpath -m "$BACKUP")" = "$BACKUP"
[[ "$BACKUP/" != "$src/"* && "$BACKUP/" != "$dst/"* ]]
mkdir "$dst" "$BACKUP"
for path in "$dst" "$BACKUP"; do
    rsync -aHAX --numeric-ids "$src/" "$path/"
    changes=$(rsync -aHAXnci --numeric-ids --delete "$src/" "$path/")
    test -z "$changes"
done
```

The second pass is a checksum dry run. Any difference or error stops
the migration. Preserve relative links and their version files. A bar
rebuild alone does not restore all provisional and book publications.
Keep the backup until all consumers have been checked.

## Switch and verify

Only after both copies match, remove the old named volume and recreate
it from the **new** Compose file using the original project name and
deployment environment. This is the destructive boundary. Recheck that
no containers are attached first. Never force removal. Use Compose
`up --no-start --no-deps dagster` on the shared engine to create the volume
with the project's labels before starting any services. If deployment is normally
native-only, arrange a full rollout before taking the workers down.

Before merging, run `python3 deploy/check_arrow_volume.py` on the host
using the new revision. Stop if the command fails. It checks
the driver, path and visible latest files. It cannot detect an entirely
missing series, so retain the full copy comparison above.

Recreate the affected writers and readers from the saved inventory.
Use a full deployment for the transition. A native-only rollout expects
existing workers. Verify that a fresh publication advances in the host
folder and inside the shared volume. Compare the series inventory and
timestamps against the pre-migration record. Check Furnace, Mill,
Crucible, Briefing and Praxis with their existing read-only mounts.
Confirm Grid UID 10001 can read the same files through a read-only bind
before enabling Grid in a separate change.

## Rollback

Before removing the old volume, resume the old deployment if a check
fails. After removal, keep the new directory intact. Stop the affected
writers and readers again. Recreate the original named volume from the
previous Compose revision and restore the verified backup before restarting.
If writers resumed, reconcile newer publications against their source
records before allowing consumers to use the restored store. Verify the
same series and freshness checks. Do not run old and new writers together.

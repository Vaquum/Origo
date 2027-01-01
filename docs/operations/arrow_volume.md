# Move the shared Arrow volume

Keep the name `tdw-control-plane_arrow` on the shared engine and bind it
to `/srv/origo/arrow`. Leave Grid serving disabled. Keep this maintenance
window separate from the prediction cutover. Do not merge until the host
has passed the check below. An existing volume can retain its old options
when Compose runs unattended.

## Prepare

Use a root Bash shell on the TDW host with the **shared** Docker engine.
Stage this revision separately from the running checkout. Save the old
Compose file, environment and image IDs. Set `OLD_COMPOSE` to its absolute
path and `PROJECT_NAME` to the original project. Use the complete deployment
environment with both revisions. Arrange a full rollout for this change.
A native-only rollout requires retained workers.

Pause deployments and scheduling. Record every affected container,
including stopped containers and readers outside Origo, and its owning
project, service and restart command. Stop if any owner is unknown.

```bash
set -euo pipefail
source deploy/prepare_arrow_copy.sh
docker volume inspect "$volume"
docker ps -a --filter "volume=$volume"
docker info --format '{{.DockerRootDir}}'
lsblk -o NAME,PKNAME,SIZE,MOUNTPOINTS
```

Drain in-flight writes. Stop all affected services including provisional
publishers, Dagster runs and external readers. Remove their containers
through their owning projects, preserving volumes. Freeze non-Docker
writers and automatic restarts through the final switch. Leave unrelated
capture running. Do not run a project-wide volume cleanup.

## Copy and rehearse before removal

From the staged checkout export these values.

- `APP_IMAGE` is the deployed Dagster image already present on the host.
- `BACKUP` is a new absolute directory under an existing backup mount,
  outside Docker storage. Use independent storage. Check the backing
  devices with `findmnt` and `lsblk`. The script rejects the same filesystem,
  but separate partitions can still share a physical disk.
- `RESERVE_BYTES` is the positive free-space margin to leave on each
  filesystem. Allow for capture growth throughout the maintenance window,
  metadata and live updates. Monitor space while copying.

```bash
require_offline
src=$(docker volume inspect --format '{{.Mountpoint}}' "$volume")
bash deploy/prepare_arrow_copy.sh
```

Record the final inventory printed by the script, together with the
latest timestamps measured while writers are stopped. The script checks
free space, copies the backup and destination with numeric ownership,
links, ACLs and extended attributes, then exercises a temporary bind
volume using the writer image. It checks Arrow schemas and write access
and reads the bind as UID 10001. Only the temporary volume is removed.
Both copies must pass checksum dry runs including extra-file detection.

Stop on any error. The production volume still exists. Investigate partial
copies rather than reusing them. If the freeze lapses, repeat verification
and refresh the inventory. Do not rely on a bar rebuild to recover book
or provisional publications.

## Switch

The next block removes the original volume. Run only after successful
rehearsal and with the writers still frozen. Keep the verified backup
and the original Compose file available. Never force removal.

```bash
test "$(docker volume inspect --format '{{.Driver}}{{if .Options}} configured{{end}}' "$volume")" = local
require_offline
verify_copy "$src" "$BACKUP"
verify_copy "$src" "$dst"
require_offline
docker volume rm "$volume"
docker compose -p "$PROJECT_NAME" -f docker-compose.deploy.yml up --no-start --no-deps dagster </dev/null
python3 deploy/check_arrow_volume.py
```

The host check requires the correct driver and options and checks each
series, link, file permissions and IPC header and trailer. It cannot
detect an entirely absent series or validate every record. Compare the
frozen inventory and timestamps. Recreate affected publishers and readers
from the inventory using the intended configuration. Confirm a fresh
publication advances through both the named volume and the host folder.
Verify Furnace, Mill, Crucible, Briefing and Praxis each see the same
series. Repeat the preflight before merging. Verify access on Grid's own
engine before its separate cutover.

## Rollback

Before removal, resume the original deployment with the old Compose file.
After removal, stop and remove any newly created affected containers,
including the stopped Dagster container. Keep deployments paused. If
writers have resumed, preserve their newer output and reconcile those
publications before releasing any restored data to consumers.

Use the same root Bash session and the saved variables. Inspect the
volume first. Run the following removal block **only** if the replacement
bind exists. If the name is absent, go straight to recreation. Stop on
any other state. Removing the bind leaves the host directory intact.

```bash
require_offline
docker volume inspect "$volume" | python3 -c '
import json, sys
v, = json.load(sys.stdin)
if v["Driver"] != "local" or v["Options"] != {"type":"none","o":"bind","device":"/srv/origo/arrow"}:
    raise SystemExit("Refusing to remove an unexpected volume")
'
docker volume rm "$volume"
```

Recreate the original local volume and restore the backup before starting
any service. Check for an empty volume before copying.

```bash
test -f "$OLD_COMPOSE"
test -d "$BACKUP"
docker compose -p "$PROJECT_NAME" -f "$OLD_COMPOSE" up --no-start --no-deps dagster </dev/null
test "$(docker volume inspect --format '{{.Driver}}{{if .Options}} configured{{end}}' "$volume")" = local
restored=$(docker volume inspect --format '{{.Mountpoint}}' "$volume")
test -d "$restored"
first=$(find "$restored" -mindepth 1 -print -quit)
test -z "$first"
size=$(du -sB1 --apparent-size "$BACKUP" | cut -f1)
require_space "$restored" "$((size + RESERVE_BYTES))"
rsync -aHAX --numeric-ids "$BACKUP/" "$restored/"
verify_copy "$BACKUP" "$restored"
```

Check the inventory and timestamps again. Restart the original services
from the saved inventory and confirm fresh data before resuming deployments.
Never run both sets of writers together.

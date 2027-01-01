'''Verify the shared Docker engine's Arrow mount before a deployment.'''

from __future__ import annotations

import json
import subprocess
from pathlib import Path

VOLUME = 'tdw-control-plane_arrow'
ROOT = Path('/srv/origo/arrow')
OPTIONS = {'type': 'none', 'o': 'bind', 'device': str(ROOT)}
MAGIC = b'ARROW1'


def check_store(root: Path) -> None:

    '''
    Check each series directory and its readable, local Arrow IPC file.

    Args:
        root (Path): Store on the shared Docker host
    '''

    if root.resolve(strict=True) != root or not root.is_dir():
        raise SystemExit(f"Expected a real directory at {root}")
    series = [path for path in root.iterdir() if path.is_dir() or path.is_symlink()]
    if not series:
        raise SystemExit(f"No Arrow series under {root}")
    for directory in series:
        latest = directory / 'latest.arrow'
        if directory.is_symlink():
            raise SystemExit(f"Redirected series directory: {directory}")
        target = latest
        if latest.is_symlink():
            link = latest.readlink()
            if link.is_absolute() or link.parent != Path('.'):
                raise SystemExit(f"Expected a relative version filename at {latest}")
            target = directory / link
        if target.is_symlink() or not target.is_file() or not (target.stat().st_mode & 0o444):
            raise SystemExit(f"Missing or unreadable Arrow file: {target}")
        with target.open('rb') as stream:
            if stream.read(len(MAGIC)) != MAGIC or stream.seek(-len(MAGIC), 2) <= len(MAGIC):
                raise SystemExit(f"Invalid Arrow header or size: {target}")
            if stream.read() != MAGIC:
                raise SystemExit(f"Invalid Arrow trailer: {target}")


def check_volume(driver: str, options: dict[str, str] | None, root: Path) -> None:

    '''
    Reject an unmigrated Docker volume before inspecting the store.

    Args:
        driver (str): Driver reported by the shared Docker engine
        options (dict[str, str] | None): Volume driver options
        root (Path): Expected directory on the deployment host
    '''

    if driver != 'local' or options != OPTIONS:
        raise SystemExit(f"Check {VOLUME} against docs/operations/arrow_volume.md before deployment")
    check_store(root)


if __name__ == '__main__':
    volume, = json.loads(subprocess.check_output(['docker', 'volume', 'inspect', VOLUME]))
    check_volume(volume['Driver'], volume['Options'], ROOT)

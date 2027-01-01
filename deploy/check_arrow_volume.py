'''Verify the shared Docker engine's Arrow mount before a deployment.'''

from __future__ import annotations

import json
import subprocess
from pathlib import Path

VOLUME = 'tdw-control-plane_arrow'
ROOT = Path('/srv/origo/arrow')
OPTIONS = {'type': 'none', 'o': 'bind', 'device': str(ROOT)}


def check_volume(driver: str, options: dict[str, str] | None, root: Path) -> None:

    '''
    Refuse a legacy volume, a redirected folder or an empty migration.

    Args:
        driver (str): Driver reported by the shared Docker engine
        options (dict[str, str] | None): Volume driver options
        root (Path): Expected directory on the deployment host
    '''

    if driver != 'local' or options != OPTIONS:
        raise SystemExit(f"Check {VOLUME} against docs/operations/arrow_volume.md before deployment")
    if root.resolve(strict=True) != root or not root.is_dir():
        raise SystemExit(f"Expected a real directory at {root}")
    series = list(root.glob('*/latest.arrow'))
    if not series or any(
        not path.is_file() or path.stat().st_size == 0 or root not in path.resolve().parents
        for path in series
    ):
        raise SystemExit(f"Missing or broken Arrow series under {root}")


if __name__ == '__main__':
    volume, = json.loads(subprocess.check_output(['docker', 'volume', 'inspect', VOLUME]))
    check_volume(volume['Driver'], volume['Options'], ROOT)

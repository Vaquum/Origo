'''Check the Arrow storage contract at the deployment boundary.'''

import json
import os
import re
import runpy
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / 'docker-compose.deploy.yml'
GUARD = runpy.run_path(str(ROOT / 'deploy/check_arrow_volume.py'))


def test_rendered_arrow_volume_matches_the_operator_preflight() -> None:

    '''Reject a renamed volume, changed backing or a preflight after upload.'''

    required = re.findall(r'\$\{(\w+):\?', COMPOSE.read_text())
    config = subprocess.check_output(
        ['docker', 'compose', '-p', 'tdw-control-plane', '-f', str(COMPOSE), 'config', '--format', 'json'],
        env={**os.environ, **dict.fromkeys(required, 'validation')},
    )
    volume = json.loads(config)['volumes']['tdw-arrow']
    assert volume['name'] == GUARD['VOLUME'] == 'tdw-control-plane_arrow'
    assert volume['driver'] == 'local'
    assert volume['driver_opts'] == GUARD['OPTIONS'] == {
        'type': 'none', 'o': 'bind', 'device': '/srv/origo/arrow',
    }


def test_arrow_preflight_rejects_legacy_storage_and_incomplete_copies(tmp_path: Path) -> None:

    '''Require a populated bind mount with intact relative latest links.'''

    check = GUARD['check_volume']
    options = GUARD['OPTIONS']
    root = tmp_path.resolve()
    with pytest.raises(SystemExit):
        check('local', options, root)
    latest = root / 'series' / 'latest.arrow'
    latest.parent.mkdir()
    latest.symlink_to('bar.arrow')
    with pytest.raises(SystemExit):
        check('local', options, root)
    fixture = Path(__file__).parent / 'fixtures/depth_arrow_retention/bar.arrow'
    latest.with_name('bar.arrow').write_bytes(fixture.read_bytes())
    check('local', options, root)
    with pytest.raises(SystemExit):
        check('local', None, root)
    with pytest.raises(SystemExit):
        check('local', {**options, 'device': '/wrong'}, root)
    latest.unlink()
    latest.symlink_to(fixture.resolve())
    with pytest.raises(SystemExit):
        check('local', options, root)
    latest.unlink()
    latest.symlink_to('bar.arrow')
    alias = root / 'alias'
    alias.symlink_to(root)
    with pytest.raises(SystemExit):
        check('local', options, alias)

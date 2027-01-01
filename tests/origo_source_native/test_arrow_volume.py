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

    '''Reject a renamed Arrow volume or a backing that differs from the preflight.'''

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


def test_one_valid_series_does_not_hide_a_bad_second_series(tmp_path: Path) -> None:

    '''Refuse missing, corrupt, unreadable or host-only targets beside a good publication.'''

    root = tmp_path.resolve()
    fixture = Path(__file__).parent / 'fixtures/depth_arrow_retention/bar.arrow'
    first = root / 'first'
    first.mkdir()
    (first / 'latest.arrow').write_bytes(fixture.read_bytes())
    second = root / 'second'
    second.mkdir()
    check = GUARD['check_store']
    with pytest.raises(SystemExit):
        check(root)
    latest = second / 'latest.arrow'
    latest.write_bytes(COMPOSE.read_bytes())
    with pytest.raises(SystemExit):
        check(root)
    latest.write_bytes(fixture.read_bytes()[:-1])
    with pytest.raises(SystemExit):
        check(root)
    latest.write_bytes(fixture.read_bytes())
    latest.chmod(0)
    with pytest.raises(SystemExit):
        check(root)
    latest.chmod(0o644)
    target = second / 'version.arrow'
    latest.rename(target)
    for wrong in (target, '../first/latest.arrow', 'latest.arrow'):
        latest.symlink_to(wrong)
        with pytest.raises(SystemExit):
            check(root)
        latest.unlink()
    latest.symlink_to(target.name)
    check(root)


def test_host_command_rejects_an_unbound_volume(monkeypatch: pytest.MonkeyPatch) -> None:

    '''Exercise the deployment entry point with the old local driver options.'''

    def inspect(command: list[str]) -> bytes:
        assert command == ['docker', 'volume', 'inspect', 'tdw-control-plane_arrow']
        return json.dumps([{'Driver': 'local', 'Options': None}]).encode()

    monkeypatch.setattr(subprocess, 'check_output', inspect)
    with pytest.raises(SystemExit, match='tdw-control-plane_arrow'):
        runpy.run_path(str(ROOT / 'deploy/check_arrow_volume.py'), run_name='__main__')


@pytest.mark.parametrize('fault', ['none', 'space', 'writer', 'drift', 'mount', 'reader'])
def test_copy_checks_fail_before_production_volume_removal(tmp_path: Path, fault: str) -> None:

    '''Exercise the offline checks and probe cleanup with deliberate host command failures.'''

    script = ROOT / 'deploy/prepare_arrow_copy.sh'
    harness = r"""
source "$SCRIPT"
dst="$PWD/store"
APP_IMAGE=writer
docker() {
    case "$1 $2" in
        'ps -aq') if [[ "$FAULT" == writer ]]; then echo attached; fi ;;
        'volume create') printf '%064d\n' 0 ;;
        'volume rm') printf '%s\n' "$3" >> removed ;;
        'run --rm')
            if [[ "$FAULT" == mount || ( "$FAULT" == reader && "$*" == *10001:10001* ) ]]; then
                return 1
            fi
            ;;
        *) exit 2 ;;
    esac
}
df() { if [[ "$FAULT" == space ]]; then echo 1; else echo 100; fi; }
rsync() {
    [[ "$1" == -aHAXnci && "$3" == --delete ]]
    if [[ "$FAULT" == drift ]]; then echo changed; fi
}
require_space "$PWD" 50
probe_mount
require_offline
verify_copy "$PWD/source" "$dst"
"""
    result = subprocess.run(
        ['bash', '-c', harness], cwd=tmp_path,
        env={**os.environ, 'SCRIPT': str(script), 'FAULT': fault},
        capture_output=True, text=True,
    )
    assert result.returncode == (0 if fault == 'none' else 1), result.stderr
    removed = tmp_path / 'removed'
    if fault == 'space':
        assert not removed.exists()
    else:
        assert removed.read_text().splitlines() == ['0' * 64]

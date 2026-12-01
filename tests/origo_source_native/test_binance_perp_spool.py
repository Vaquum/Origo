from __future__ import annotations

import base64
import errno
import gzip
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import cast
from uuid import uuid4
from unittest.mock import Mock

import pytest

from origo.assets.create_origo_database import get_clickhouse_settings, make_clickhouse_client
from origo.sources.adapters import binance_perp_spool as spool
from origo.sources.adapters.binance_daily import Response
from origo.sources.adapters.binance_perp_daily import BinancePerpDaily, perp_csv_rows
from origo.sources.adapters.binance_perp_rest import BinancePerpProvisional
from origo.sources.binance_perp_trades import BINANCE_PERP_TRADES_SPEC
from origo.sources.contracts import Partition, Revision, SourceError
from origo.sources.hashing import content_hash
from origo.sources.lifecycle import SourceRuntime
from origo.sources.storage import SourceStore

_FIXTURE = Path(__file__).resolve().parents[1] / 'fixtures/binance/futures/recent_trades/2026-09-21'
_KEY = '2026-09-21T15:11:00Z'


@pytest.fixture(scope='module')
def responses() -> tuple[tuple[datetime, list[dict[str, object]]], ...]:
    provenance = json.loads((_FIXTURE / 'provenance.json').read_text())
    bundle = (_FIXTURE / 'responses.jsonl.gz').read_bytes()
    assert hashlib.sha256(bundle).hexdigest() == provenance['sha256']
    result: list[tuple[datetime, list[dict[str, object]]]] = []
    for line in gzip.decompress(bundle).splitlines():
        record = json.loads(line)
        body = base64.b64decode(record['body_base64'])
        assert hashlib.sha256(body).hexdigest() == record['body_sha256']
        assert record['url'].endswith('/fapi/v1/trades') and record['status'] == 200
        result.append((datetime.fromisoformat(record['completed_at']), json.loads(body)))
    return tuple(result)


def _append(root: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...]) -> None:
    for received_at, rows in responses:
        spool.append_capture(root, rows, received_at=received_at)


def _partition(key: str = _KEY) -> Partition:
    return BinancePerpProvisional().partition(key)


def _actual_rows(responses: tuple[tuple[datetime, list[dict[str, object]]], ...]) -> tuple[dict[str, object], ...]:
    unique = {cast(int, row['id']): row for _, rows in responses for row in rows}
    return tuple(unique[key] for key in sorted(unique))


def _repair_from_actual(root: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...],
                        monkeypatch: pytest.MonkeyPatch, *, cap: int = 500) -> list[int]:
    actual = _actual_rows(responses)
    starts: list[int] = []
    monkeypatch.setenv('BINANCE_API_KEY', 'recorded-response-replay')
    def recorded(url: str, *, params: dict[str, str | int], headers: dict[str, str],
                 weight: int, egress_ip: str) -> Response:
        assert url.endswith('/fapi/v1/historicalTrades')
        assert params['limit'] == 500 and weight == 200 and egress_ip == '37.27.112.144'
        assert headers == {'X-MBX-APIKEY': 'recorded-response-replay'}
        first_id = cast(int, params['fromId'])
        starts.append(first_id)
        # Transport fault replay: actual recorded raw trades, not a historical provenance claim.
        page = [row for row in actual if cast(int, row['id']) >= first_id][:cap]
        return Response(json.dumps(page).encode(), {}, 200, egress_ip=egress_ip)
    monkeypatch.setattr(spool, 'get_response', recorded)
    return starts


def test_only_proven_closed_minutes_can_activate(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    partition = _partition()
    before_right = tuple(response for response in responses if cast(int, response[1][-1]['time']) < int(partition.end.timestamp() * 1000))
    _append(tmp_path, before_right)
    monkeypatch.setattr(spool, 'now_utc', lambda: partition.end + timedelta(seconds=1))
    assert spool.classify_spooled_partition(tmp_path, partition) == 'pending'
    assert spool.read_spooled_revision(tmp_path, partition) is None
    _append(tmp_path, responses[len(before_right):])
    revision = spool.read_spooled_revision(tmp_path, partition)
    assert revision is not None and revision.row_count == 9948 and revision.complete
    proof = json.loads(revision.evidence_json)['capture_proof']
    assert proof['before_start_trade_id'] < proof['first_trade_id']
    assert proof['last_trade_id'] < proof['at_or_after_end_trade_id']
    expected = tuple(spool.historical_row(row) for row in _actual_rows(responses)
                     if partition.start.timestamp() * 1000 <= cast(int, row['time']) < partition.end.timestamp() * 1000)
    assert tuple(revision.rows()) == expected
    assert revision.content_hash == content_hash(expected, schema_version=1)
    assert spool.classify_spooled_partition(tmp_path, _partition('2026-09-21T15:10:00Z')) == 'fallback'
    monkeypatch.setattr(spool, 'now_utc', lambda: responses[-1][0] + timedelta(minutes=3))
    assert spool.classify_spooled_partition(tmp_path, _partition('2026-09-21T15:13:00Z')) == 'fallback'


def test_restart_recovers_only_durable_capture(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...]) -> None:
    _append(tmp_path, responses)
    revision = spool.read_spooled_revision(tmp_path, _partition())
    assert revision is not None
    checkpoint = spool.capture_state(tmp_path)
    code = "import os,sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.execute('BEGIN IMMEDIATE');c.execute('DELETE FROM trades');c.execute('DELETE FROM state');os._exit(19)"
    crash = subprocess.run([sys.executable, '-c', code, str(tmp_path / 'capture.sqlite3')], check=False)
    assert crash.returncode == 19
    restarted = spool.read_spooled_revision(tmp_path, _partition())
    assert restarted is not None and restarted.content_hash == revision.content_hash
    recovered = spool.capture_state(tmp_path)
    assert recovered is not None and checkpoint is not None
    assert recovered.last_durable_capture_at == checkpoint.last_durable_capture_at
    assert recovered.segment_id == checkpoint.segment_id


def test_bounds_and_cleanup_preserve_unacknowledged_data(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    _append(tmp_path, responses)
    revision = spool.read_spooled_revision(tmp_path, _partition())
    assert revision is not None
    spool.cleanup_spool(tmp_path)
    still = spool.read_spooled_revision(tmp_path, _partition())
    assert still is not None and still.content_hash == revision.content_hash
    with closing(sqlite3.connect(tmp_path / 'capture.sqlite3')) as connection:
        before = connection.execute('SELECT count(*) FROM trades').fetchone()[0]
    day = Partition('2026-09-21', datetime(2026, 9, 21, tzinfo=UTC), datetime(2026, 9, 22, tzinfo=UTC))
    spool.acknowledge_spooled_revision(tmp_path, day)
    spool.acknowledge_spooled_revision(tmp_path, day)
    with closing(sqlite3.connect(tmp_path / 'capture.sqlite3')) as connection:
        after = connection.execute('SELECT count(*) FROM trades').fetchone()[0]
    assert 0 < after < before
    durable = spool.capture_state(tmp_path)
    assert durable is not None and durable.segment_id
    # The genuine repeated response adds a poll but no trade payloads.
    spool.append_capture(tmp_path, responses[-1][1], received_at=responses[-1][0])
    with spool._database(tmp_path, 'capture') as connection:
        retained = connection.execute('SELECT * FROM trades ORDER BY id').fetchall()
        polls = connection.execute('SELECT * FROM polls ORDER BY seq').fetchall()
    assert polls
    writer = sqlite3.connect(tmp_path / 'capture.sqlite3')
    writer.execute('BEGIN IMMEDIATE')
    try:
        spool.cleanup_spool(tmp_path)
        with spool._database(tmp_path, 'capture') as connection:
            assert connection.execute('SELECT * FROM trades ORDER BY id').fetchall() == retained
            assert connection.execute('SELECT * FROM polls ORDER BY seq').fetchall() == polls
        assert any(record.name == spool.__name__ and record.levelname == 'WARNING'
                   and 'SQLITE_BUSY' in record.getMessage() for record in caplog.records)
        with pytest.raises(SourceError) as capture_error:
            spool.append_capture(tmp_path, responses[-1][1], received_at=responses[-1][0])
        assert capture_error.value.code == 'CAPTURE_STORAGE'
        cause = capture_error.value.__cause__
        assert isinstance(cause, sqlite3.OperationalError) and cause.sqlite_errorcode == sqlite3.SQLITE_BUSY
    finally:
        writer.rollback()
        writer.close()
    before_contention = spool.classify_spooled_partition(tmp_path, _partition())
    # Deliberate lock fault: an exclusive SQLite reader outage must remain retryable.
    writer = sqlite3.connect(tmp_path / 'capture.sqlite3')
    try:
        writer.execute('PRAGMA journal_mode=DELETE')
        writer.execute('BEGIN EXCLUSIVE')
        with pytest.raises(SourceError) as read_error:
            spool.classify_spooled_partition(tmp_path, _partition())
        assert isinstance(read_error.value.__cause__, sqlite3.OperationalError)
        assert read_error.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_BUSY
        assert not (tmp_path / 'quarantine.json').exists()
    finally:
        writer.rollback()
        writer.close()
    assert spool.classify_spooled_partition(tmp_path, _partition()) == before_contention
    spool.cleanup_spool(tmp_path)
    with spool._database(tmp_path, 'capture') as connection:
        assert connection.execute('SELECT * FROM trades ORDER BY id').fetchall() == retained
        assert connection.execute('SELECT count(*) FROM polls').fetchone()[0] < len(polls)

    def invalid_reclaim(connection: sqlite3.Connection) -> None:
        # Deliberate SQL protocol fault: a nonbusy storage error must still fail.
        connection.execute('SELECT missing_column FROM identity')

    with monkeypatch.context() as patch:
        patch.setattr(spool, '_reclaim', invalid_reclaim)
        with pytest.raises(SourceError) as storage_error:
            spool.cleanup_spool(tmp_path)
        assert storage_error.value.code == 'CAPTURE_STORAGE'
        cause = storage_error.value.__cause__
        assert isinstance(cause, sqlite3.OperationalError) and cause.sqlite_errorcode == sqlite3.SQLITE_ERROR
    (tmp_path / 'partial.bin').write_bytes(b'partial transaction delivery fault')
    monkeypatch.setattr(spool, 'SPOOL_LIMIT_BYTES', spool.spool_bytes(tmp_path))
    with pytest.raises(SourceError, match='capacity'):
        spool.append_capture(tmp_path, responses[-1][1], received_at=responses[-1][0])
    assert (tmp_path / 'partial.bin').exists()
    assert spool.capture_state(tmp_path) is not None


def test_spool_repair_and_canonical_replacement_preserve_outputs(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch, origo_test_env: dict[str, str]) -> None:
    # Isolated source builds use genuine complete-minute excerpts. The canonical
    # adapter is a fixture delivery seam; it does not claim a full-day acquisition.
    dropped = tuple(response for index, response in enumerate(responses) if not 60 <= index < 80)
    _append(tmp_path, dropped)
    starts = _repair_from_actual(tmp_path, responses, monkeypatch)
    for tick in range(20):
        monkeypatch.setattr(spool, 'now_utc', lambda tick=tick: _partition().end + timedelta(minutes=3 + tick))
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
        if spool.classify_spooled_partition(tmp_path, _partition()) == 'ready':
            break
    revision = spool.read_spooled_revision(tmp_path, _partition())
    assert starts and revision is not None and revision.row_count == 9948
    actual = tuple(spool.historical_row(row) for row in _actual_rows(responses)
                   if _partition().start.timestamp() * 1000 <= cast(int, row['time']) < _partition().end.timestamp() * 1000)
    assert tuple(revision.rows()) == actual and revision.key == content_hash(actual, schema_version=1)
    archive_bytes = (_FIXTURE / 'minutes-15-11-15-12.csv').read_bytes()
    archive_provenance = json.loads((_FIXTURE / 'archive.provenance.json').read_text())
    assert hashlib.sha256(archive_bytes).hexdigest() == archive_provenance['extract_sha256']
    canonical_rows = tuple(perp_csv_rows(archive_bytes, BinancePerpDaily().partition('2026-09-21')))
    minute_archive = tuple(row for row in canonical_rows if _partition().start <= cast(datetime, row[-1]) < _partition().end)
    assert tuple(revision.rows()) == minute_archive

    class RecordedMinute(BinancePerpProvisional):
        def fetch(self, partition: Partition, previous_evidence: str | None = None) -> Revision:
            assert partition == _partition()
            digest = content_hash(minute_archive, schema_version=1)
            return Revision(digest, digest, '{}', len(minute_archive), lambda: iter(minute_archive))

    class RecordedArchive(BinancePerpDaily):
        def fetch(self, partition: Partition) -> Revision:
            assert partition.key == '2026-09-21'
            digest = content_hash(canonical_rows, schema_version=1)
            return Revision(digest, digest, json.dumps(archive_provenance), len(canonical_rows), lambda: iter(canonical_rows))

        def revalidate(self, partition: Partition, revision: Revision) -> None:
            assert partition.key == '2026-09-21' and revision.key == content_hash(canonical_rows, schema_version=1)

    import polars as pl
    component_hashes: list[tuple[tuple[str, str], ...]] = []
    mount_hashes: list[dict[str, str]] = []
    coverage: list[tuple[Partition, ...]] = []
    for mode in ('capture', 'whole_minute'):
        database = f'origo_spool_{mode}'
        case_root = tmp_path / mode
        monkeypatch.setenv('CLICKHOUSE_DATABASE', database)
        monkeypatch.setenv('LOCAL_PARQUET_DIR', str(case_root / 'parquet'))
        monkeypatch.setenv('LOCAL_ARROW_DIR', str(case_root / 'arrow'))
        monkeypatch.setenv('ORIGO_PERP_CAPTURE_ROOT', str(tmp_path))
        spec = replace(BINANCE_PERP_TRADES_SPEC, canonical=RecordedArchive(),
                       provisional=BinancePerpProvisional() if mode == 'capture' else RecordedMinute())
        client = make_clickhouse_client(get_clickhouse_settings())
        store = SourceStore(client, database, spec)
        runtime = SourceRuntime(spec, store, case_root / 'locks', str(uuid4()))
        try:
            runtime.setup(anchor=_partition().start)
            record = runtime.build(_KEY, provisional=True)
            component_hashes.append(record.component_hashes)
            coverage.append(store.active_intervals())
            for component in ('raw', 'time', 'dollar'):
                assert client.execute(f'SELECT count() FROM {database}.binance_perp_trades_{component}_current')[0][0] > 0
            destination = case_root / spec.key / 'mount'
            snapshot = runtime.publish('mount', str(destination))
            manifest = json.loads((destination / 'latest.json').read_text())
            assert manifest['state_token'] == snapshot.token
            assert manifest['pinned_token'] == store.snapshot().token
            mount_hashes.append({str(path.relative_to(case_root / 'parquet')): content_hash(tuple(pl.read_parquet(path).rows()), schema_version=1)
                                 for path in (case_root / 'parquet').rglob('*.parquet')})
            assert mount_hashes[-1]
            runtime.build('2026-09-21')
            assert client.execute(f'SELECT count() FROM {database}.binance_perp_trades_raw_current') == [(len(canonical_rows),)]
            canonical_snapshot = runtime.publish('mount', str(destination))
            canonical_manifest = json.loads((destination / 'latest.json').read_text())
            assert canonical_manifest['pinned_token'] == canonical_snapshot.token
            assert canonical_manifest['state_token'] == store.snapshot(canonical_only=True).token
            assert all(not item.partition.provisional for item in store.snapshot().records)
        finally:
            client.execute(f'DROP DATABASE IF EXISTS {database} SYNC')
            client.disconnect()
    assert component_hashes[0] == component_hashes[1]
    assert mount_hashes[0] == mount_hashes[1] and coverage[0] == coverage[1]
    spool.acknowledge_spooled_revision(tmp_path, Partition('2026-09-21', datetime(2026, 9, 21, tzinfo=UTC), datetime(2026, 9, 22, tzinfo=UTC)))
    assert tuple(revision.rows()) == actual  # Revision owns its copied rows during cleanup.
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'
    state = spool.capture_state(tmp_path)
    assert state is not None and state.pending_gaps == 0


def test_spool_rejects_wrong_identity_and_open_partitions(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses)
    monkeypatch.setenv('BINANCE_PERP_LATEST_SYMBOL', 'ETHUSDT')
    with pytest.raises(ValueError, match='BTCUSDT'):
        spool.read_spooled_revision(tmp_path, _partition())
    monkeypatch.delenv('BINANCE_PERP_LATEST_SYMBOL')
    with pytest.raises(ValueError, match='closed UTC'):
        spool.read_spooled_revision(tmp_path, Partition(_KEY, _partition().start, _partition().end))
    future = datetime.now(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
    with pytest.raises(ValueError, match='closed UTC'):
        spool.read_spooled_revision(tmp_path, _partition(future.strftime('%Y-%m-%dT%H:%M:%SZ')))
    with sqlite3.connect(tmp_path / 'capture.sqlite3') as connection:
        connection.execute("UPDATE identity SET symbol='ETHUSDT'")
    with pytest.raises(SourceError, match='source or symbol'):
        spool.read_spooled_revision(tmp_path, _partition())
    with sqlite3.connect(tmp_path / 'capture.sqlite3') as connection:
        connection.execute("UPDATE identity SET symbol='BTCUSDT'")
        connection.execute('PRAGMA user_version=99')
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'
    assert json.loads((tmp_path / 'quarantine.json').read_text())['code'] == 'CAPTURE_SCHEMA'
    assert (tmp_path / 'capture.sqlite3').exists()


def test_verified_bridge_repairs_only_missing_rows(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    left, right = 60, 80
    _append(tmp_path, responses[:left] + responses[right:])
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'pending'
    starts = _repair_from_actual(tmp_path, responses, monkeypatch, cap=200)
    for tick in range(20):
        monkeypatch.setattr(spool, 'now_utc', lambda tick=tick: _partition().end + timedelta(minutes=3 + tick))
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
        if spool.classify_spooled_partition(tmp_path, _partition()) == 'ready':
            break
    assert starts[0] == responses[left - 1][1][-1]['id']
    assert all(a < b for a, b in pairwise(starts))
    assert spool.read_spooled_revision(tmp_path, _partition()) is not None
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        ids = [row[0] for row in connection.execute('SELECT id FROM trades ORDER BY id')]
    assert ids[0] == responses[left - 1][1][-1]['id']
    assert ids[-1] == responses[right][1][0]['id']
    assert len(ids) < 9948
    state = spool.capture_state(tmp_path)
    assert state is not None and state.pending_gaps == 0


def test_bridge_restart_and_cross_minute_reuse(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses[:60] + responses[140:])
    starts = _repair_from_actual(tmp_path, responses, monkeypatch)
    monkeypatch.setattr(spool, 'now_utc', lambda: _partition().end + timedelta(minutes=3))
    spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    assert len(starts) == 7
    assert spool.read_spooled_revision(tmp_path, _partition()) is None
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        next_id = connection.execute('SELECT next_id FROM gaps').fetchone()[0]
    spool.repair_spooled_gaps(tmp_path, _partition('2026-09-21T15:12:00Z'), egress_ip='37.27.112.144')
    assert len(starts) == 7, 'a restarted caller shares the rolling page budget'
    monkeypatch.setattr(spool, 'now_utc', lambda: _partition().end + timedelta(minutes=4))
    spool.repair_spooled_gaps(tmp_path, _partition('2026-09-21T15:12:00Z'), egress_ip='37.27.112.144')
    assert starts[7] == next_id and len(starts) == 14
    for tick in range(20):
        monkeypatch.setattr(spool, 'now_utc', lambda tick=tick: _partition().end + timedelta(minutes=5 + tick))
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
        if spool.classify_spooled_partition(tmp_path, _partition()) == 'ready':
            break
    before = len(starts)
    spool.repair_spooled_gaps(tmp_path, _partition('2026-09-21T15:12:00Z'), egress_ip='37.27.112.144')
    assert len(starts) == before and len(starts) == len(set(starts))
    assert spool.read_spooled_revision(tmp_path, _partition()) is not None
    assert spool.read_spooled_revision(tmp_path, _partition('2026-09-21T15:12:00Z')) is not None
    spool.acknowledge_spooled_revision(tmp_path, _partition())
    reused = spool.read_spooled_revision(tmp_path, _partition('2026-09-21T15:12:00Z'))
    assert reused is not None and reused.row_count == 6647



def test_rejected_bridge_revalidation_preserves_proof(
    tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Execution fault over unchanged recorded response bytes; the historical mismatch is unknown.
    _append(tmp_path, responses[:60] + responses[80:])
    starts = _repair_from_actual(tmp_path, responses, monkeypatch)
    original_rows = spool._rows
    clock = [_partition().end + timedelta(minutes=3)]
    monkeypatch.setattr(spool, 'now_utc', lambda: clock[0])

    def reject(rows: list[dict[str, object]]) -> tuple[tuple[int, int, str], ...]:
        raise SourceError('CAPTURE_BRIDGE_SCHEMA', 'Injected validator interruption over genuine bytes.')

    monkeypatch.setattr(spool, '_rows', reject)
    for attempt in range(10):
        with pytest.raises(SourceError, match='Injected validator interruption'):
            spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
        assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
        assert len(starts) == attempt + 1, 'rejection cooldown survives a fresh caller'
        clock[0] += timedelta(seconds=61)
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        retained = connection.execute('SELECT outcome FROM attempts').fetchall()
        assert len(retained) == spool.REJECTION_RESPONSE_LIMIT
        assert connection.execute('SELECT count(*) FROM pages').fetchone() == (0,)
        witness = connection.execute('SELECT left_payload,right_payload FROM gaps').fetchone()
    for outcome, in retained:
        evidence = json.loads(outcome)
        body = base64.b64decode(evidence['body_base64'])
        assert len(body) <= spool.REJECTION_RESPONSE_BYTES
        assert hashlib.sha256(body).hexdigest() == evidence['body_sha256']
        assert evidence['reason'].startswith('Injected validator interruption')
        assert (evidence['left_payload'], evidence['right_payload']) == witness
    # Legacy worker control flow: a rejected (fallback-classified) bridge must
    # reach minute work without retrying the rejected proof ahead of it.
    from origo.workers import provisional

    with monkeypatch.context() as legacy:
        legacy.setenv('ORIGO_TRADE_MAINTENANCE', '0')
        legacy.setenv('ORIGO_PERP_CAPTURE_ROOT', str(tmp_path))
        reader = Mock(spec=SourceStore)
        reader.database = 'origo'
        reader.active_intervals.return_value = ()
        reader.anchor.return_value = _partition().start
        reader.enabled_groups.return_value = ()
        feed = provisional.ProvisionalFeed(
            [BINANCE_PERP_TRADES_SPEC], publication_root=tmp_path, reporter=Mock(), dagster=Mock(),
        )
        legacy.setattr(feed, '_frontier_gap_key', lambda *args: _KEY)
        legacy.setattr(feed, '_may_attempt', lambda *args, **kwargs: True)
        build = Mock(return_value=(_KEY, None))
        legacy.setattr(feed, '_build_one', build)
        repair = Mock(side_effect=AssertionError('Rejected bridge retried before fallback.'))
        legacy.setattr(BinancePerpProvisional, 'repair_pending', repair)
        legacy.setattr(provisional, 'make_clickhouse_client', lambda *args: Mock())
        legacy.setattr(provisional, 'get_clickhouse_settings', lambda: Mock())
        assert feed._build_intervals(reader, BINANCE_PERP_TRADES_SPEC, _partition().end)[0]
        assert build.called and not repair.called
        build.reset_mock()
        feed.role, feed.name = 'repair', 'perp_repair'
        assert feed._build_intervals(
            reader, BINANCE_PERP_TRADES_SPEC, _partition().end + timedelta(minutes=4),
        )[0]
        assert build.call_count > 1, 'repair retains the current-plus-five catch-up window'
        assert not repair.called, 'fallback catch-up never repeats inline bridge work'
    monkeypatch.setattr(spool, '_rows', original_rows)
    for _ in range(20):
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
        if spool.classify_spooled_partition(tmp_path, _partition()) == 'ready':
            break
        clock[0] += timedelta(seconds=61)
    revision = spool.read_spooled_revision(tmp_path, _partition())
    assert revision is not None
    expected = tuple(spool.historical_row(row) for row in _actual_rows(responses)
                     if _partition().start.timestamp() * 1000 <= cast(int, row['time']) < _partition().end.timestamp() * 1000)
    assert tuple(revision.rows()) == expected
    assert revision.content_hash == content_hash(expected, schema_version=1)
    before = len(starts)
    spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    assert len(starts) == before, 'completed proof is immutable'

def test_modified_committed_payload_is_quarantined(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...]) -> None:
    _append(tmp_path, responses)
    with sqlite3.connect(tmp_path / 'capture.sqlite3') as connection:
        # Delivery/storage fault: omit an actual recorded row from an immutable page.
        connection.execute('DELETE FROM trades WHERE id=(SELECT min(id) FROM trades WHERE time>=?)', (int(_partition().start.timestamp() * 1000),))
    with pytest.raises(SourceError, match='page hash'):
        spool.read_spooled_revision(tmp_path, _partition())
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'
    assert json.loads((tmp_path / 'quarantine.json').read_text())['code'] == 'CAPTURE_PAYLOAD_HASH'


def test_spool_bytes_never_stats_sqlite_sidecars(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / 'capture.sqlite3').write_bytes(b'x' * 10)
    (tmp_path / 'partial.bin').write_bytes(b'y' * 3)
    (tmp_path / 'repair.sqlite3-wal').write_bytes(b'w' * 7)
    (tmp_path / 'repair.sqlite3-shm').write_bytes(b's' * 5)
    real_stat = os.stat
    sidecar_stats: dict[str, int] = {}

    def vanishing_stat(path: str | os.PathLike[str], *, follow_symlinks: bool = True) -> os.stat_result:
        name = os.fspath(path)
        if name.endswith(('-wal', '-shm')):
            sidecar_stats[name] = sidecar_stats.get(name, 0) + 1
            if sidecar_stats[name] > 1:
                raise FileNotFoundError(errno.ENOENT, 'The repair process deleted the sidecar mid-walk.', name)
        return real_stat(path, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(os, 'stat', vanishing_stat)
    assert spool.spool_bytes(tmp_path) == 13
    assert sidecar_stats == {}


def test_capacity_recovers_after_acknowledged_reclamation(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses)
    ceiling = spool.spool_bytes(tmp_path) + 8 * 1024**2 + 100
    monkeypatch.setattr(spool, 'SPOOL_LIMIT_BYTES', ceiling)
    with pytest.raises(SourceError, match='capacity'):
        spool.append_capture(tmp_path, responses[-1][1], received_at=responses[-1][0])
    spool.acknowledge_spooled_revision(tmp_path, Partition('2026-09-21', datetime(2026, 9, 21, tzinfo=UTC), datetime(2026, 9, 22, tzinfo=UTC)))
    # Repeating an authentic response must remain admissible after physical reclamation.
    result = spool.append_capture(tmp_path, responses[-1][1], received_at=responses[-1][0])
    assert result.spool_bytes < ceiling and not result.advanced


def test_deleted_bridge_page_cannot_seal_minute(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses[:60] + responses[80:])
    _repair_from_actual(tmp_path, responses, monkeypatch, cap=200)
    for tick in range(20):
        monkeypatch.setattr(spool, 'now_utc', lambda tick=tick: _partition().end + timedelta(minutes=3 + tick))
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
        if spool.classify_spooled_partition(tmp_path, _partition()) == 'ready':
            break
    assert spool.read_spooled_revision(tmp_path, _partition()) is not None
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        gap, first, last = connection.execute('SELECT gap,first_id,last_id FROM pages ORDER BY first_id LIMIT 1 OFFSET 2').fetchone()
        connection.execute('DELETE FROM pages WHERE gap=? AND first_id=?', (gap, first))
        connection.execute('DELETE FROM trades WHERE gap=? AND id BETWEEN ? AND ?', (gap, first, last))
    with pytest.raises(SourceError, match='missing request range'):
        spool.read_spooled_revision(tmp_path, _partition())
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'


def test_failed_and_empty_repairs_retain_attempt_cost(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses[:60] + responses[80:])
    monkeypatch.setenv('BINANCE_API_KEY', 'recorded-response-replay')
    def empty(url: str, *, params: dict[str, str | int], headers: dict[str, str], weight: int, egress_ip: str) -> Response:
        return Response(b'[]', {}, 200, egress_ip=egress_ip)
    monkeypatch.setattr(spool, 'get_response', empty)
    spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    def failed(url: str, *, params: dict[str, str | int], headers: dict[str, str], weight: int, egress_ip: str) -> Response:
        raise OSError('injected replay transport interruption')
    monkeypatch.setattr(spool, 'get_response', failed)
    with pytest.raises(OSError, match='injected'):
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        attempts = connection.execute('SELECT params,outcome FROM attempts ORDER BY seq').fetchall()
        assert connection.execute('SELECT count(*) FROM pages').fetchone() == (0,)
    assert len(attempts) == 2 and sum(json.loads(row[0])['weight'] for row in attempts) == 400
    assert json.loads(attempts[0][1])['body_sha256'] == hashlib.sha256(b'[]').hexdigest()
    assert json.loads(attempts[1][1])['error_code'] == 'OSError'


@pytest.mark.parametrize('capture_end', [90, 181])
def test_bridge_rejects_time_regression_across_pages(capture_end: int, tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses[:60] + responses[80:capture_end])
    monkeypatch.setattr(spool, 'now_utc', lambda: responses[capture_end - 1][0] + timedelta(seconds=80))
    _repair_from_actual(tmp_path, responses, monkeypatch, cap=200)
    genuine_replay = spool.get_response
    calls = 0
    def reordered_time(url: str, *, params: dict[str, str | int], headers: dict[str, str], weight: int, egress_ip: str) -> Response:
        nonlocal calls
        calls += 1
        response = genuine_replay(url, params=params, headers=headers, weight=weight, egress_ip=egress_ip)
        if calls == 2:
            rows = json.loads(response.body)
            # Field corruption fault: use an earlier genuine timestamp, never a fabricated trade.
            rows[0]['time'] = responses[59][1][-1]['time']
            return Response(json.dumps(rows).encode(), {}, 200, egress_ip=egress_ip)
        return response
    monkeypatch.setattr(spool, 'get_response', reordered_time)
    with pytest.raises(SourceError, match='decreasing_time'):
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    assert spool.read_spooled_revision(tmp_path, _partition()) is None
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'
    calls_before = calls
    spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    assert calls == calls_before


def test_stale_conflict_quarantines_the_disputed_segment(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...]) -> None:
    _append(tmp_path, responses[:120] + responses[150:])
    assert spool.read_spooled_revision(tmp_path, _partition()) is not None
    damaged = [dict(row) for row in responses[60][1]]
    # Deliberate stale-response corruption: the recorded trade gets another recorded price.
    damaged[0]['price'] = responses[0][1][0]['price']
    assert damaged[0]['price'] != responses[60][1][0]['price']
    with pytest.raises(SourceError, match='conflicts'):
        spool.append_capture(tmp_path, damaged, received_at=responses[-1][0])
    with sqlite3.connect(tmp_path / 'capture.sqlite3') as connection:
        assert connection.execute('SELECT quarantined FROM segments ORDER BY seq').fetchall() == [(1,), (0,)]
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'
    assert spool.read_spooled_revision(tmp_path, _partition()) is None


def test_deleted_interior_segment_cannot_seal_minute(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses[:60] + responses[80:90] + responses[110:])
    _repair_from_actual(tmp_path, responses, monkeypatch)
    for tick in range(20):
        monkeypatch.setattr(spool, 'now_utc', lambda tick=tick: _partition().end + timedelta(minutes=3 + tick))
        spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
        if spool.classify_spooled_partition(tmp_path, _partition()) == 'ready':
            break
    revision = spool.read_spooled_revision(tmp_path, _partition())
    assert revision is not None and revision.row_count == 9948
    with sqlite3.connect(tmp_path / 'capture.sqlite3') as connection:
        middle = connection.execute('SELECT identity FROM segments ORDER BY seq LIMIT 1 OFFSET 1').fetchone()[0]
        connection.execute('DELETE FROM pages WHERE segment=?', (middle,))
        connection.execute('DELETE FROM trades WHERE segment=?', (middle,))
    with pytest.raises(SourceError, match='lost its committed page chain'):
        spool.read_spooled_revision(tmp_path, _partition())
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'


def test_canonical_ack_retires_unfinished_bridge(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses[:30] + responses[140:])
    starts = _repair_from_actual(tmp_path, responses, monkeypatch, cap=100)
    spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    assert len(starts) == 7
    with sqlite3.connect(tmp_path / 'capture.sqlite3') as connection:
        before = connection.execute('SELECT count(*) FROM trades').fetchone()[0]
    day = Partition('2026-09-21', datetime(2026, 9, 21, tzinfo=UTC), datetime(2026, 9, 22, tzinfo=UTC))
    spool.acknowledge_spooled_revision(tmp_path, day)
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        assert connection.execute('SELECT complete,retired FROM gaps').fetchall() == [(0, 1)]
        assert connection.execute('SELECT count(*) FROM pages').fetchone() == (0,)
    with sqlite3.connect(tmp_path / 'capture.sqlite3') as connection:
        assert 0 < connection.execute('SELECT count(*) FROM trades').fetchone()[0] < before
    state = spool.capture_state(tmp_path)
    assert state is not None and state.pending_gaps == 0
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'


def test_attempt_cleanup_does_not_depend_on_payload_pages(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    left = 59
    right = next(index for index in range(left + 1, len(responses)) if cast(int, responses[index][1][0]['id']) > cast(int, responses[left][1][-1]['id']))
    _append(tmp_path, responses[:left + 1] + responses[right:])
    monkeypatch.setenv('BINANCE_API_KEY', 'recorded-response-replay')
    def failed(url: str, *, params: dict[str, str | int], headers: dict[str, str], weight: int, egress_ip: str) -> Response:
        raise OSError('injected replay transport interruption')
    monkeypatch.setattr(spool, 'get_response', failed)
    attempt_clock = datetime.now(UTC)
    for tick in range(110):
        monkeypatch.setattr(spool, 'now_utc', lambda tick=tick: attempt_clock + timedelta(seconds=61 * tick))
        with pytest.raises(OSError, match='injected'):
            spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    _repair_from_actual(tmp_path, responses, monkeypatch)
    monkeypatch.setattr(spool, 'now_utc', lambda: attempt_clock + timedelta(seconds=61 * 110))
    spool.repair_spooled_gaps(tmp_path, _partition(), egress_ip='37.27.112.144')
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        assert connection.execute('SELECT count(*) FROM pages').fetchone() == (1,)
        assert connection.execute('SELECT count(*) FROM attempts').fetchone() == (111,)
    with monkeypatch.context() as recorded_clock:
        recorded_clock.setattr(spool, 'now_utc', lambda: responses[0][0])
        for _ in range(110):
            attempt = spool.begin_capture_attempt(tmp_path, {'request_weight': 5})
            spool.finish_capture_attempt(tmp_path, attempt, {'completed_at': responses[0][0].isoformat(), 'error_code': 'OSError'})
        unfinished = spool.begin_capture_attempt(tmp_path, {'request_weight': 5})
    day = Partition('2026-09-21', datetime(2026, 9, 21, tzinfo=UTC), datetime(2026, 9, 22, tzinfo=UTC))
    spool.acknowledge_spooled_revision(tmp_path, day)
    for _ in range(3):
        spool.cleanup_spool(tmp_path)
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        assert connection.execute('SELECT count(*) FROM attempts').fetchone() == (0,)
    with sqlite3.connect(tmp_path / 'capture.sqlite3') as connection:
        assert connection.execute('SELECT seq FROM polls').fetchall() == [(unfinished,)]


def test_covered_outage_uses_fallback_without_redownloading_gap(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    _append(tmp_path, responses[:30] + responses[140:])
    accepted = Partition('accepted-outage', datetime(2026, 9, 21, 15, 10, tzinfo=UTC), datetime(2026, 9, 21, 15, 12, tzinfo=UTC))
    spool.acknowledge_spooled_revision(tmp_path, accepted)
    starts = _repair_from_actual(tmp_path, responses, monkeypatch)
    resumed = _partition('2026-09-21T15:12:00Z')
    assert spool.classify_spooled_partition(tmp_path, resumed) == 'fallback'
    spool.repair_spooled_gaps(tmp_path, resumed, egress_ip='37.27.112.144')
    assert starts == []
    spool.acknowledge_spooled_revision(tmp_path, resumed)
    state = spool.capture_state(tmp_path)
    assert state is not None and state.pending_gaps == 0


def test_previously_covered_gap_does_not_leave_capture_unhealthy(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...]) -> None:
    _append(tmp_path, responses[:30])
    accepted = Partition('accepted-outage', datetime(2026, 9, 21, 15, 10, tzinfo=UTC), datetime(2026, 9, 21, 15, 13, tzinfo=UTC))
    spool.acknowledge_spooled_revision(tmp_path, accepted)
    _append(tmp_path, responses[140:])
    for _ in range(3):
        spool.cleanup_spool(tmp_path)
    state = spool.capture_state(tmp_path)
    assert state is not None and state.pending_gaps == 0
    with sqlite3.connect(tmp_path / 'repair.sqlite3') as connection:
        assert connection.execute('SELECT complete,retired FROM gaps').fetchall() == [(0, 1)]
        assert connection.execute('SELECT count(*) FROM attempts').fetchone() == (0,)


def test_schema_initialization_cannot_quarantine_concurrent_reader(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...], monkeypatch: pytest.MonkeyPatch) -> None:
    from concurrent.futures import ThreadPoolExecutor, TimeoutError
    from threading import Event

    schema_created, release = Event(), Event()
    original_connect = sqlite3.connect

    class PausedSchema(sqlite3.Connection):
        def executescript(self, sql_script: str, /) -> sqlite3.Cursor:
            result = super().executescript(sql_script)
            if 'CREATE TABLE segments' in sql_script:
                schema_created.set()
                assert release.wait(5)
            return result

    def connect(database: Path, *, timeout: float) -> sqlite3.Connection:
        return original_connect(database, timeout=timeout, factory=PausedSchema)

    monkeypatch.setattr(spool.sqlite3, 'connect', connect)
    with ThreadPoolExecutor(max_workers=2) as executor:
        writer = executor.submit(spool.append_capture, tmp_path, responses[0][1], received_at=responses[0][0])
        assert schema_created.wait(5)
        reader = executor.submit(spool.classify_spooled_partition, tmp_path, _partition())
        try:
            with pytest.raises(TimeoutError):
                reader.result(timeout=0.05)
        finally:
            release.set()
        assert writer.result(timeout=5).advanced
        assert reader.result(timeout=5) == 'fallback'
    assert not (tmp_path / 'quarantine.json').exists()


def test_interrupted_schema_initialization_can_restart(tmp_path: Path, responses: tuple[tuple[datetime, list[dict[str, object]]], ...]) -> None:
    code = "import os,sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.execute('PRAGMA journal_mode=WAL');c.execute('BEGIN IMMEDIATE');c.execute('CREATE TABLE identity(source TEXT)');os._exit(19)"
    crash = subprocess.run([sys.executable, '-c', code, str(tmp_path / 'capture.sqlite3')], check=False)
    assert crash.returncode == 19
    assert spool.classify_spooled_partition(tmp_path, _partition()) == 'fallback'
    assert not (tmp_path / 'quarantine.json').exists()
    assert spool.capture_state(tmp_path) is None
    restarted = spool.append_capture(tmp_path, responses[0][1], received_at=responses[0][0])
    assert restarted.advanced

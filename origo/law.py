"""Bounded observations of the partitions and rows current readers actually select."""
from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING, Literal, TypedDict, cast

from origo.sources.contracts import Client, RevisionedSourceSpec, RolloutStage, Row, identifier
from origo.sources.profiles.market_state import BASE_TIME_US, CUBE_START
from origo.sources.registry import SOURCE_REGISTRY
from origo.sources.storage import SourceStore

if TYPE_CHECKING:
    from origo.law_catalog import GateEvaluation, ProjectionObservation, ProjectionStatus

LAW_SCHEMA_VERSION = 1
LAW_TAPE_ROOT = Path('/var/lib/origo-law')
LAW_SAMPLE_NAME = 'samples-%Y-%m-%d.jsonl'
LAW_INVENTORY = (
    'binance_spot_trades', 'binance_spot_aggtrades',
    'binance_perp_trades', 'binance_perp_aggtrades',
    *(spec.key for spec in SOURCE_REGISTRY
      if spec.key.endswith('_top20_v1') and spec.rollout_stage != RolloutStage.DORMANT),
)
LAW_ANCHORS = {
    'binance_spot_trades': date(2017, 8, 17),
    'binance_spot_aggtrades': date(2017, 8, 17),
    'binance_perp_trades': date(2019, 9, 8),
    'binance_perp_aggtrades': date(2019, 12, 31),
    **{spec.key: spec.partitions.start for spec in SOURCE_REGISTRY if spec.key.endswith('_top20_v1')},
}
BOOK_MINUTE_GRIDS = {
    **{f'binance_{market}_top20_v1': (('depth20', 60), ('depth20_1m', 1))
       for market in ('spot', 'perp')},
}
R1_SPOT_BUDGET_SECONDS = 180
R1_PERP_BUDGET_SECONDS = 300
C1_SPOT_DEADLINE = (4, 30)
C1_PERP_DEADLINE = (10, 30)
CANONICAL_COMPONENTS = ('raw', 'time', 'dollar', 'volume', 'tick', 'imbalance', 'aligned')
PROVISIONAL_COMPONENTS = ('raw_latest', 'time_latest', 'dollar_latest')
MARKET_STATE_SOURCE = 'binance_spot_trades'
LAW_QUERY_SETTINGS = {
    'max_memory_usage': 536870912,
    'max_execution_time': 5,
    'max_threads': 1,
    'read_overflow_mode': 'throw',
    'timeout_overflow_mode': 'throw',
}
LAW_EVALUATION_TIMEOUT_SECONDS = 20
LawStatus = Literal['PASS', 'FAIL', 'UNKNOWN', 'NOT_DUE']
OverallStatus = Literal['PASS', 'FAIL', 'UNKNOWN']
LawPredicate = Literal['R1', 'C1', 'C2', 'D1', 'M1', 'M2', 'inventory']
Scalar = str | int | float | bool | None


class PredicateReport(TypedDict):
    status: LawStatus
    reason: str
    evidence: dict[str, Scalar]


class FeedReport(TypedDict):
    source_key: str
    predicates: dict[LawPredicate, PredicateReport]


class LawReport(TypedDict):
    schema_version: int
    application_version: str
    sampling_slot: str
    evaluation_start: str
    evaluation_end: str
    inventory: list[str]
    status: OverallStatus
    feeds: list[FeedReport]
    catalog_version: str
    deployed_sha: str
    projections: list[ProjectionObservation]
    gates: list[GateEvaluation]


def _utc(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError('Expected an evidence timestamp.')
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _result(status: LawStatus, reason: str, **evidence: Scalar) -> PredicateReport:
    return {'status': status, 'reason': reason, 'evidence': evidence}


class _Queries:
    def __init__(self, client: Client) -> None:
        self.client = client
        self.deadline = time.monotonic() + LAW_EVALUATION_TIMEOUT_SECONDS

    def __call__(self, query: str, params: dict[str, object]) -> list[Row]:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('Law evaluation deadline exhausted.')
        rows = self.client.execute(query, params, settings={
            **LAW_QUERY_SETTINGS, 'max_execution_time': min(5.0, remaining),
        })
        if time.monotonic() >= self.deadline:
            raise TimeoutError('Law evaluation deadline exhausted.')
        return rows


@dataclass(frozen=True)
class _Proof:
    source: str
    key: str
    provisional: bool
    start: datetime
    end: datetime
    revision: str
    build: str
    hashes: dict[str, str]
    components: tuple[tuple[str, int, str, datetime], ...]
    second_masks: tuple[int, ...] = ()
    coverage_verified: bool = False

    @classmethod
    def read(cls, row: Row, source: str) -> _Proof:
        raw: object = json.loads(str(row[6]))
        if not isinstance(raw, list):
            raise ValueError('Invalid activation hashes.')
        values = cast(list[object], raw)
        for pair in values:
            if not isinstance(pair, list):
                raise ValueError('Invalid activation hash pair.')
            items = cast(list[object], pair)
            if len(items) != 2 or not all(isinstance(value, str) for value in items):
                raise ValueError('Invalid activation hash pair.')
        pairs = cast(list[list[str]], raw)
        hashes = dict(pairs)
        if len(hashes) != len(pairs):
            raise ValueError('Duplicate activation hashes.')
        proofs = cast(list[tuple[object, ...]], row[7])
        return cls(source, str(row[0]), bool(row[1]), _utc(row[2]), _utc(row[3]), str(row[4]),
                   str(row[5]), hashes, tuple(
                       (str(p[0]), int(str(p[1])), str(p[2]), _utc(p[3])) for p in proofs
                   ), tuple(int(str(mask)) for mask in cast(list[object], row[8])), bool(row[9]))

    def component(self, key: str) -> tuple[str, int, str, datetime] | None:
        matches = [item for item in self.components if item[0] == key]
        return matches[0] if len(matches) == 1 and matches[0][2] == self.hashes.get(key) else None

    def verdict(self) -> PredicateReport:
        grid = BOOK_MINUTE_GRIDS.get(self.source)
        expected = tuple(key + ('_latest' if self.provisional else '') for key, _ in grid) if grid else PROVISIONAL_COMPONENTS if self.provisional else CANONICAL_COMPONENTS
        extra: set[str] = (
            {'market_state_latest', 'market_state_detail_latest'} if self.provisional
            else {'market_state', 'market_state_detail'}
        ) if self.source == MARKET_STATE_SOURCE and self.end > CUBE_START else set()
        activated = set(self.hashes)
        if (not set(expected) <= activated or activated - set(expected) - extra
                or any(item[0] not in set(expected) | extra for item in self.components)):
            return _result('UNKNOWN', 'proof_inventory_invalid')
        if any(self.component(key) is None for key in expected):
            return _result('UNKNOWN', 'proof_identity_or_hash_invalid')
        raw = self.component(('depth20' if grid else 'raw') + ('_latest' if self.provisional else ''))
        if raw is None:
            raise ValueError('Validated proof lost its raw component.')
        minutes = int((self.end - self.start).total_seconds() // 60)
        if grid:
            if self.second_masks and (not self.coverage_verified or len(self.second_masks) != minutes
                                      or any(mask < 0 or mask >= 1 << 60 for mask in self.second_masks)):
                return _result('UNKNOWN', 'book_coverage_invalid')
            counts = {'depth20': sum(mask.bit_count() for mask in self.second_masks),
                      'depth20_1m': sum(bool(mask) for mask in self.second_masks)}
            for key, count in grid:
                component = self.component(key + ('_latest' if self.provisional else ''))
                expected_count = counts[key] if self.second_masks else minutes * count
                if component is None or component[1] != expected_count:
                    return _result('FAIL', 'book_component_grid_incomplete', component=key, expected_rows=expected_count, actual_rows=component[1] if component else None)
        empty = next((item[0] for item in self.components if item[0] in expected and item[1] == 0), None)
        if raw[1] > 0 and empty is not None:
            return _result('FAIL', 'component_proof_empty', empty_component=empty, raw_proof_rows=raw[1])
        observed = raw[1] > 0 or bool(grid and self.second_masks and self.coverage_verified)
        coverage: dict[str, Scalar] = ({'expected_seconds': minutes * 60,
                                      'observed_seconds': raw[1], 'missing_seconds': minutes * 60 - raw[1]}
                                     if grid else {})
        if self.second_masks:
            missing = next((index * 60 + second for index, mask in enumerate(self.second_masks)
                            for second in range(60) if not mask & (1 << second)), None)
            coverage['first_missing_second'] = (self.start + timedelta(seconds=missing)).isoformat() if missing is not None else None
            coverage['observed_second_masks_hex'] = ','.join(f'{mask:015x}' for mask in self.second_masks)
        return _result('PASS' if observed else 'FAIL', 'active_proof' if observed else 'raw_proof_empty',
                       raw_proof_rows=raw[1], **coverage,
                       **{f'hash_{key}': value for key, value in self.hashes.items() if key in expected})


def _proofs(query: _Queries, database: str, source: str, build: str,
            tail_start: datetime | None = None) -> list[_Proof]:
    selected = '(NOT provisional OR toString(build_id)=%(build)s'
    if tail_start is not None:
        selected += ' OR partition_start>=%(tail)s'
    selected += ')'
    component_selected = selected.replace('partition_start>=%(tail)s', 'partition_key>=%(tail_key)s')
    masks = ("anyIf(JSONExtract(evidence_json, 'second_masks', 'Array(UInt64)'), component IN ('depth20','depth20_latest'))"
             if source in BOOK_MINUTE_GRIDS else "CAST([], 'Array(UInt64)')")
    verified = ("anyIf(revision=concat('render-top20-v1:', lower(hex(SHA256(evidence_json)))) "
                "AND JSONHas(evidence_json, 'closure'), component IN ('depth20','depth20_latest'))"
                if source in BOOK_MINUTE_GRIDS else '0')
    rows = query(f"""SELECT a.partition_key, a.provisional, a.partition_start, a.partition_end,
        a.revision, a.build_id, a.component_hashes, p.proofs, p.second_masks, p.coverage_verified
        FROM {database}.source_active_partitions a LEFT JOIN (
            SELECT source_key, partition_key, provisional, revision, build_id,
                groupArray((component, row_count, content_hash, completed_at)) AS proofs,
                {masks} AS second_masks, {verified} AS coverage_verified
            FROM {database}.source_component_log
            WHERE source_key=%(source)s AND {component_selected}
            GROUP BY source_key, partition_key, provisional, revision, build_id
        ) p USING (source_key, partition_key, provisional, revision, build_id)
        WHERE source_key=%(source)s AND {selected}""",
        {'source': source, 'build': build, 'tail': tail_start,
         'tail_key': tail_start.strftime('%Y-%m-%dT%H:%M:%SZ') if tail_start is not None else ''})
    return [_Proof.read(row, source) for row in rows]


def _edge(query: _Queries, database: str, source: str, now: datetime) -> list[Row]:
    spec = next(spec for spec in SOURCE_REGISTRY if spec.key == source)
    current = SourceStore(query.client, database, spec).current_partitions_select(source)
    return query(f"""WITH current AS (
            {current}
        ), edge AS (SELECT max(partition_end) AS reader_end FROM current)
        SELECT c.partition_key, c.provisional, c.revision, c.build_id, edge.reader_end,
            least(toStartOfMinute(edge.reader_end), toStartOfMinute(toDateTime(%(now)s, 'UTC'))) - INTERVAL 1 MINUTE AS minute
        FROM current c CROSS JOIN edge
        WHERE c.partition_start <= minute AND c.partition_end >= minute + INTERVAL 1 MINUTE""",
        {'now': now})


def _r1(query: _Queries, database: str, spec: RevisionedSourceSpec, now: datetime,
        edges: list[Row], proofs: list[_Proof]) -> PredicateReport:
    budget = R1_PERP_BUDGET_SECONDS if '_perp_' in spec.key else R1_SPOT_BUDGET_SECONDS
    if not edges:
        return _result('FAIL', 'reader_empty', reader_end=None, budget_seconds=budget)
    if len(edges) != 1:
        return _result('UNKNOWN', 'reader_identity_ambiguous', budget_seconds=budget)
    key, provisional, revision, build, end, minute = edges[0]
    selected = [p for p in proofs if (p.key, p.provisional, p.revision, p.build) ==
                (str(key), bool(provisional), str(revision), str(build))]
    evidence: dict[str, Scalar] = dict(
        reader_end=_utc(end).isoformat(), age_seconds=max(0.0, (now - _utc(end)).total_seconds()),
        budget_seconds=budget, selected_minute=_utc(minute).isoformat(), partition_key=str(key),
        provisional=bool(provisional), revision=str(revision), build_id=str(build), row_count=None,
    )
    if len(selected) != 1:
        return _result('UNKNOWN', 'active_proof_missing', **evidence)
    proof = selected[0].verdict()
    evidence.update(proof['evidence'])
    if proof['status'] != 'PASS':
        return _result(proof['status'], proof['reason'], **evidence)
    grid = BOOK_MINUTE_GRIDS.get(spec.key)
    keys = tuple(key for key, _ in grid) if grid else ('raw',)
    counts: dict[str, int] = {}
    observed_mask = 0
    for component_key in keys:
        raw = next(component for component in spec.components
                   if component.key == component_key + ('_latest' if provisional else ''))
        mask_sql = ', groupBitOr(bitShiftLeft(toUInt64(1), toSecond(datetime))), max(exchange_time_us)' if grid and component_key == 'depth20' else ''
        rows = query(f"""SELECT count(){mask_sql} FROM {database}.{identifier(spec.names.prefix)}_{identifier(raw.key)}_revisions
            WHERE source_date=%(date)s AND partition_key=%(key)s AND revision=%(revision)s
              AND build_id=%(build)s AND {identifier(raw.time_column)}>=%(minute)s
              AND {identifier(raw.time_column)}<%(end)s""", {
            'date': _utc(minute).date(), 'key': str(key), 'revision': str(revision), 'build': build,
            'minute': _utc(minute), 'end': _utc(minute) + timedelta(minutes=1),
        })
        counts[component_key] = int(str(rows[0][0]))
        if grid and component_key == 'depth20':
            observed_mask = int(str(rows[0][1]))
            if counts[component_key]:
                observed = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=int(str(rows[0][2])))
                evidence.update(last_exchange_time=observed.isoformat(),
                                age_seconds=max(0.0, (now - observed).total_seconds()))
        if grid:
            evidence['rows_' + component_key] = counts[component_key]
    evidence['row_count'] = counts[keys[0]]
    if grid:
        index = int((_utc(minute) - selected[0].start).total_seconds() // 60)
        expected_mask = selected[0].second_masks[index] if selected[0].second_masks else (1 << 60) - 1
        evidence.update(expected_seconds=60, observed_seconds=counts['depth20'],
                        missing_seconds=60 - counts['depth20'])
        if observed_mask != expected_mask or counts['depth20'] != observed_mask.bit_count():
            return _result('FAIL', 'reader_book_grid_incomplete', component='depth20', **evidence)
        for component_key, expected in grid:
            expected = expected_mask.bit_count() if component_key == 'depth20' else int(bool(expected_mask))
            if counts[component_key] != expected:
                return _result('FAIL', 'reader_book_grid_incomplete', component=component_key, **evidence)
        if not counts['depth20']:
            return _result('FAIL', 'reader_minute_empty', **evidence)
    elif not evidence['row_count']:
        return _result('FAIL', 'reader_minute_empty', **evidence)
    if grid:
        canonical_end = max((p.end for p in proofs if not p.provisional and p.verdict()['status'] == 'PASS'),
                            default=spec.partitions.start)
        tail_start = max(canonical_end, now.replace(second=0, microsecond=0) - timedelta(days=1))
        expected_minutes = max(0, int((_utc(end) - tail_start).total_seconds() // 60))
        accepted = {p.start for p in proofs if p.provisional and p.end == p.start + timedelta(minutes=1)
                    and tail_start <= p.start < _utc(end) and p.verdict()['status'] == 'PASS'}
        evidence.update(tail_start=tail_start.isoformat(), expected_minutes=expected_minutes,
                        covered_minutes=len(accepted), missing_minutes=expected_minutes - len(accepted))
        if len(accepted) != expected_minutes:
            return _result('FAIL', 'reader_book_minutes_missing', **evidence)
    stale = float(str(evidence['age_seconds'])) > budget
    return _result('FAIL' if stale else 'PASS', 'reader_stale' if stale else 'reader_current', **evidence)


def _interval(source: str) -> timedelta:
    spec = next(item for item in SOURCE_REGISTRY if item.key == source)
    return timedelta(hours=1) if spec.partitions.interval == 'hour' else timedelta(days=1)


def _floor(now: datetime, source: str) -> datetime:
    return now.replace(minute=0, second=0, microsecond=0) if _interval(source) == timedelta(hours=1) else now.replace(hour=0, minute=0, second=0, microsecond=0)


def _calendar(proofs: list[_Proof], slot: date | datetime, source: str | None = None) -> PredicateReport:
    start = slot if isinstance(slot, datetime) else datetime.combine(slot, datetime.min.time(), UTC)
    hourly = source is not None and _interval(source) == timedelta(hours=1)
    key = start.strftime('%Y-%m-%dT%HZ') if hourly else start.date().isoformat()
    unit = 'hour' if hourly else 'day'
    matches = [p for p in proofs if not p.provisional and (p.key == key or p.start == start)]
    if not matches:
        return _result('FAIL', f'canonical_{unit}_missing')
    if len(matches) != 1 or matches[0].key != key or matches[0].start != start or matches[0].end != start + (timedelta(hours=1) if hourly else timedelta(days=1)):
        return _result('UNKNOWN', f'canonical_{unit}_bounds_invalid')
    return matches[0].verdict()


def _history_anchor(source: str) -> datetime:
    anchor = LAW_ANCHORS[source]
    return anchor if isinstance(anchor, datetime) else datetime.combine(anchor, datetime.min.time(), UTC)


def _canonical_slot(source: str, now: datetime) -> datetime:
    if _interval(source) == timedelta(hours=1):
        return next(spec for spec in SOURCE_REGISTRY if spec.key == source).canonical.candidate(now).start
    return _floor(now, source) - _interval(source)


def _c1(proofs: list[_Proof], source: str, now: datetime) -> PredicateReport:
    slot = _canonical_slot(source, now)
    if _interval(source) == timedelta(hours=1):
        first_due = _history_anchor(source) + timedelta(hours=1, minutes=5)
        if now < first_due:
            return _result('NOT_DUE', 'hour_not_due', deadline=first_due.isoformat(), canonical_interval='hour')
        report = _calendar(proofs, slot, source)
        report['evidence'].update(hour=slot.strftime('%Y-%m-%dT%HZ'),
                                  deadline=(slot + timedelta(hours=1, minutes=5)).isoformat(),
                                  canonical_interval='hour')
        return report
    hour, minute = C1_PERP_DEADLINE if '_perp_' in source else C1_SPOT_DEADLINE
    deadline = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    report = _calendar(proofs, slot, source)
    if report['reason'] == 'canonical_day_missing' and now < deadline:
        report = _result('NOT_DUE', 'archive_not_due')
    report['evidence'].update(day=slot.date().isoformat(), deadline=deadline.isoformat(), canonical_interval='day')
    return report


def _c2(query: _Queries, database: str, proofs: list[_Proof], source: str, now: datetime) -> PredicateReport:
    anchor = LAW_ANCHORS[source]
    start = _history_anchor(source)
    interval = _interval(source)
    hourly = interval == timedelta(hours=1)
    unit = 'hour' if hourly else 'day'
    rows = query(f'SELECT anchor FROM {database}.source_anchor_log WHERE source_key=%(source)s', {'source': source})
    stored = _utc(rows[0][0]) if len(rows) == 1 else None
    expected = max(0, int((_canonical_slot(source, now) - start) / interval))
    evidence: dict[str, Scalar] = dict(anchor=anchor.isoformat(), stored_anchor=stored.isoformat() if stored else None)
    evidence.update({f'expected_{unit}s': expected, f'valid_{unit}s': 0, f'first_invalid_{unit}': None})
    if stored != start:
        return _result('UNKNOWN', 'anchor_mismatch', **evidence)
    valid = 0
    missing_seconds = 0
    first_gap: str | None = None
    first: PredicateReport | None = None
    by_slot: dict[datetime, list[_Proof]] = {}
    for proof in proofs:
        if not proof.provisional:
            by_slot.setdefault(proof.start, []).append(proof)
    for offset in range(expected):
        slot = start + interval * offset
        result = _calendar(by_slot.get(slot, []), slot, source)
        if result['status'] == 'PASS':
            valid += 1
            if hourly:
                missing = int(str(result['evidence'].get('missing_seconds', 0)))
                missing_seconds += missing
                if missing and first_gap is None:
                    first_gap = slot.strftime('%Y-%m-%dT%HZ')
                    evidence.update(first_missing_second=result['evidence'].get('first_missing_second'),
                                    first_gap_observed_second_masks_hex=result['evidence'].get('observed_second_masks_hex'))
        elif first is None:
            first = result
            evidence[f'first_invalid_{unit}'] = slot.strftime('%Y-%m-%dT%HZ') if hourly else slot.date().isoformat()
        elif result['status'] == 'FAIL' and first['status'] != 'FAIL':
            first = result
    evidence[f'valid_{unit}s'] = valid
    if hourly:
        evidence['missing_hours'] = expected - valid
        evidence.update(missing_seconds=missing_seconds, first_gap_hour=first_gap)
    return _result(first['status'] if first else 'PASS', first['reason'] if first else 'canonical_calendar_complete', **evidence)


def _projections(spec: RevisionedSourceSpec, proofs: list[_Proof], now: datetime, r1: PredicateReport,
                 c1: PredicateReport) -> list[ProjectionObservation]:
    observations: list[ProjectionObservation] = []
    for component in spec.components:
        record = max((p for p in proofs if p.provisional == component.provisional), key=lambda p: p.end, default=None)
        proof = record.component(component.key) if record else None
        budget = R1_PERP_BUDGET_SECONDS if '_perp_' in spec.key else R1_SPOT_BUDGET_SECONDS
        current = record is not None and (
            (now - record.end).total_seconds() <= budget if component.provisional
            else record.end >= _canonical_slot(spec.key, now) + _interval(spec.key)
        )
        waiting = (not component.provisional and record is not None
                   and record.end == _canonical_slot(spec.key, now)
                   and c1['status'] == 'NOT_DUE')
        observation: ProjectionObservation = {
            'id': f'{spec.key}:{component.key}', 'status': 'UNKNOWN' if proof is None else 'FAILED' if proof[1] == 0 else 'CURRENT' if current else 'WAITING' if waiting else 'STALE',
            'observed_at': now.isoformat(), 'evidence_at': proof[3].isoformat() if proof else None,
            'evidence_id': f'{record.build}:{component.key}:{proof[2]}' if record and proof else None,
            'data_through': record.end.isoformat() if record and proof else None,
            'reason': 'validated_activation' if proof else 'component_proof_missing',
            'gate_ids': [], 'dagit_url': None,
        }
        grid = BOOK_MINUTE_GRIDS.get(spec.key)
        reader_components = tuple(key + suffix for key, _ in grid for suffix in ('', '_latest')) if grid else ('raw', 'raw_latest')
        if (record is not None and component.key in reader_components
                and record.build == r1['evidence'].get('build_id')
                and r1['evidence'].get('row_count') is not None):
            observation.update(
                status='CURRENT' if r1['status'] == 'PASS' else 'STALE' if r1['reason'] == 'reader_stale' else 'FAILED',
                reason='physical_reader_edge' if r1['status'] == 'PASS' else r1['reason'],
                evidence_at=now.isoformat(),
                evidence_id=f"{record.build}:reader:{r1['evidence']['selected_minute']}:{now.isoformat()}",
                gate_ids=[f'law.R1:{spec.key}'],
            )
        observations.append(observation)
    return observations


def _cube_proof(record: _Proof) -> PredicateReport:
    key = 'market_state_latest' if record.provisional else 'market_state'
    if key not in record.hashes:
        return _result('FAIL', 'cube_not_activated')
    proof = record.component(key)
    if proof is None:
        return _result('UNKNOWN', 'cube_proof_invalid')
    if proof[1] <= 0:
        return _result('FAIL', 'cube_proof_empty')
    return _result('PASS', 'cube_activated', cube_proof_rows=proof[1], cube_hash=proof[2])


def _m1(query: _Queries, database: str, spec: RevisionedSourceSpec, now: datetime,
        proofs: list[_Proof], r1: PredicateReport) -> PredicateReport:
    evidence = dict(r1['evidence'])
    if r1['status'] != 'PASS':
        return _result(r1['status'], r1['reason'], **evidence)
    records = [p for p in proofs if p.build == evidence.get('build_id')
               and p.key == evidence.get('partition_key')]
    if len(records) != 1:
        return _result('UNKNOWN', 'cube_reader_identity_ambiguous', **evidence)
    record = records[0]
    if record.end <= CUBE_START:
        return _result('PASS', 'cube_not_applicable', **evidence)
    proof = _cube_proof(record)
    evidence.update(proof['evidence'])
    if proof['status'] != 'PASS':
        return _result(proof['status'], proof['reason'], **evidence)
    minute = datetime.fromisoformat(str(evidence['selected_minute']))
    unit = timedelta(microseconds=BASE_TIME_US)
    left = (minute - CUBE_START) // unit
    right = (minute + timedelta(minutes=1) - CUBE_START + unit - timedelta(microseconds=1)) // unit
    start, end = max(record.start, CUBE_START + left * unit), min(record.end, CUBE_START + right * unit)
    suffix = '_latest' if record.provisional else ''
    prefix = identifier(spec.names.prefix)
    rows = query(f"""SELECT 'raw', count(), countIf(is_buyer_maker=0)
        FROM {database}.{prefix}_raw{suffix}_revisions
        WHERE source_date=%(date)s AND partition_key=%(key)s AND revision=%(revision)s
          AND build_id=%(build)s AND datetime>=toDateTime64(%(start)s, 6, 'UTC')
          AND datetime<toDateTime64(%(end)s, 6, 'UTC')
        UNION ALL
        SELECT 'cube', sum(toUInt64(trade_count)), sum(toUInt64(taker_buy_trade_count))
        FROM {database}.{prefix}_market_state{suffix}_revisions
        WHERE source_date=%(date)s AND partition_key=%(key)s AND revision=%(revision)s
          AND build_id=%(build)s AND time_index>=%(left)s AND time_index<%(right)s""", {
        'date': record.start.date(), 'key': record.key, 'revision': record.revision,
        'build': record.build, 'start': start.strftime('%Y-%m-%d %H:%M:%S.%f'),
        'end': end.strftime('%Y-%m-%d %H:%M:%S.%f'), 'left': left, 'right': right,
    })
    counts = {str(row[0]): (int(str(row[1])), int(str(row[2]))) for row in rows}
    if len(rows) != 2 or set(counts) != {'raw', 'cube'}:
        return _result('UNKNOWN', 'cube_count_evidence_invalid', **evidence)
    evidence.update(checked_start=start.isoformat(), checked_end=end.isoformat(),
                    raw_trade_count=counts['raw'][0], raw_taker_buy_trade_count=counts['raw'][1],
                    cube_trade_count=counts['cube'][0], cube_taker_buy_trade_count=counts['cube'][1])
    valid = counts['raw'] == counts['cube'] and counts['cube'][0] > 0
    return _result('PASS' if valid else 'FAIL', 'cube_reader_current' if valid else 'cube_counts_mismatch', **evidence)


def _cube_calendar(proofs: list[_Proof], day: date) -> PredicateReport:
    base = _calendar(proofs, day)
    if base['status'] != 'PASS':
        return base
    record = next(p for p in proofs if not p.provisional and p.key == day.isoformat())
    return _cube_proof(record)


def _m2(proofs: list[_Proof], now: datetime) -> PredicateReport:
    anchor = CUBE_START.date()
    yesterday = now.date() - timedelta(days=1)
    deadline = now.replace(hour=C1_SPOT_DEADLINE[0], minute=C1_SPOT_DEADLINE[1], second=0, microsecond=0)
    include_yesterday = now >= deadline or any(not p.provisional and p.start.date() == yesterday for p in proofs)
    end = now.date() if include_yesterday else yesterday
    expected = max(0, (end - anchor).days)
    evidence: dict[str, Scalar] = dict(anchor=anchor.isoformat(), expected_days=expected,
        valid_days=0, missing_days=0, unknown_days=0, first_invalid_day=None,
        checked_through=datetime.combine(end, datetime.min.time(), UTC).isoformat())
    by_day: dict[date, list[_Proof]] = {}
    for proof in proofs:
        if not proof.provisional and proof.end > CUBE_START:
            by_day.setdefault(proof.start.date(), []).append(proof)
    first: PredicateReport | None = None
    valid, missing, unknown = 0, 0, 0
    for offset in range(expected):
        day = anchor + timedelta(days=offset)
        result = _cube_calendar(by_day.get(day, []), day)
        if result['status'] == 'PASS':
            valid += 1
        else:
            missing += int(result['status'] == 'FAIL')
            unknown += int(result['status'] == 'UNKNOWN')
            if first is None:
                first = result
                evidence['first_invalid_day'] = day.isoformat()
    evidence.update(valid_days=valid, missing_days=missing, unknown_days=unknown)
    if first is not None:
        evidence['first_invalid_reason'] = first['reason']
    # Missing days fail as incomplete history; the first day's own reason stays in evidence.
    return _result('FAIL' if missing else 'UNKNOWN' if unknown else 'PASS',
                   'cube_history_incomplete' if missing else first['reason'] if first else 'cube_calendar_complete',
                   **evidence)


CUBE_NODE_RANK = {'CURRENT': 0, 'UNKNOWN': 1, 'STALE': 2, 'FAILED': 3}


def _cube_status(result: PredicateReport) -> ProjectionStatus:
    return ('CURRENT' if result['status'] == 'PASS' else 'UNKNOWN' if result['status'] == 'UNKNOWN'
            else 'STALE' if result['reason'] == 'reader_stale' else 'FAILED')


def _cube_applicable(name: LawPredicate, result: PredicateReport) -> bool:
    return result['reason'] != 'cube_not_applicable' and not (
        name == 'M2' and result['evidence'].get('expected_days') == 0)


def _cube_observations(observations: list[ProjectionObservation], predicates: dict[LawPredicate, PredicateReport],
                       now: datetime) -> None:
    canonical = predicates['R1']['evidence'].get('provisional') is False
    for observation in observations:
        component = observation['id'].partition(':')[2]
        if component not in ('market_state', 'market_state_latest'):
            continue
        latest = component.endswith('_latest')
        # The canonical node judges the selected reader (M1) with the day history (M2) when the reader
        # selected a canonical partition; otherwise each node keeps its own predicate.
        names: tuple[LawPredicate, ...] = ('M1',) if latest else ('M1', 'M2') if canonical else ('M2',)
        applicable = [name for name in names if _cube_applicable(name, predicates[name])]
        worst = max((CUBE_NODE_RANK[_cube_status(predicates[name])] for name in applicable), default=0)
        decisive = [name for name in applicable if CUBE_NODE_RANK[_cube_status(predicates[name])] == worst]
        source = 'M2' if 'M2' in decisive else decisive[0] if decisive else names[-1]
        result = predicates[source]
        observation.update(status=_cube_status(result), reason=result['reason'],
            observed_at=now.isoformat(), evidence_at=now.isoformat(),
            evidence_id=f'law.{source}:{MARKET_STATE_SOURCE}:{now.isoformat()}',
            gate_ids=[f'law.{name}:{MARKET_STATE_SOURCE}' for name in decisive or [source]])
        if now <= CUBE_START or not applicable:
            observation.update(status='INACTIVE', reason='cube_not_applicable')
        elif latest and canonical:
            observation.update(status='INACTIVE', reason='cube_provisional_not_selected')


def _trade(query: _Queries, database: str, spec: RevisionedSourceSpec, now: datetime) -> tuple[FeedReport, list[ProjectionObservation]]:
    declared = {c.key for c in spec.components}
    cube: set[str] = {'market_state', 'market_state_latest'} if spec.key == MARKET_STATE_SOURCE else set()
    # The cube's detail components (PRD-0023) are optional; M1 and M2 judge only the cube.
    optional: set[str] = cube | ({'market_state_detail', 'market_state_detail_latest'} if cube else set[str]())
    canonical = {c.key for c in spec.components if not c.provisional}
    provisional = declared - canonical
    grid = BOOK_MINUTE_GRIDS.get(spec.key)
    expected_canonical = {key for key, _ in grid} if grid else set(CANONICAL_COMPONENTS)
    expected_provisional = {key + '_latest' for key, _ in grid} if grid else set(PROVISIONAL_COMPONENTS)
    if (not expected_canonical <= canonical or not expected_provisional <= provisional
            or canonical - expected_canonical - {key for key in optional if not key.endswith('_latest')}
            or provisional - expected_provisional - {key for key in optional if key.endswith('_latest')}):
        names: tuple[LawPredicate, ...] = ('R1', 'C1', 'C2', 'M1', 'M2') if cube else ('R1', 'C1', 'C2')
        return {'source_key': spec.key, 'predicates': {name: _result('UNKNOWN', 'profile_mismatch') for name in names}}, []
    edges = _edge(query, database, spec.key, now)
    tail_start = now.replace(second=0, microsecond=0) - timedelta(days=1) if grid else None
    proofs = _proofs(query, database, spec.key, str(edges[0][3]) if len(edges) == 1 else '', tail_start)
    def observed(call: Callable[[], PredicateReport]) -> PredicateReport:
        try:
            return call()
        except Exception as error:
            logging.getLogger(__name__).exception('Law predicate failed for %s', spec.key)
            return _result('UNKNOWN', 'evaluation_timeout' if isinstance(error, TimeoutError) else 'evidence_unavailable')

    predicates: dict[LawPredicate, PredicateReport] = {
        'C1': _c1(proofs, spec.key, now),
        'R1': observed(lambda: _r1(query, database, spec, now, edges, proofs)),
        'C2': observed(lambda: _c2(query, database, proofs, spec.key, now)),
    }
    if cube:
        if cube <= declared and all(c.start_at == CUBE_START and c.activation_group == 'market_state'
                                    for c in spec.components if c.key in cube):
            predicates['M1'] = observed(lambda: _m1(query, database, spec, now, proofs, predicates['R1']))
            predicates['M2'] = _m2(proofs, now)
        else:
            predicates['M1'] = _result('UNKNOWN', 'cube_profile_mismatch')
            predicates['M2'] = _result('UNKNOWN', 'cube_profile_mismatch')
    observations = _projections(spec, proofs, now, predicates['R1'], predicates['C1'])
    if cube:
        _cube_observations(observations, predicates, now)
    return {'source_key': spec.key, 'predicates': predicates}, observations




def evaluate(client: Client, database: str, now: datetime) -> LawReport:
    now = _utc(now)
    database = identifier(database)
    query = _Queries(client)
    specs = {spec.key: spec for spec in SOURCE_REGISTRY}
    enabled = {spec.key for spec in SOURCE_REGISTRY if spec.rollout_stage != RolloutStage.DORMANT}
    inventory = list(LAW_INVENTORY) + sorted(enabled - set(LAW_INVENTORY))
    feeds: list[FeedReport] = []
    projections: list[ProjectionObservation] = []
    feed: FeedReport
    for source in inventory:
        names: tuple[LawPredicate, ...] = ('R1', 'C1', 'C2', 'M1', 'M2') if source == MARKET_STATE_SOURCE else ('R1', 'C1', 'C2') if source in LAW_ANCHORS else ('D1',)
        try:
            if source in LAW_ANCHORS and source in specs:
                feed, observations = _trade(query, database, specs[source], now)
                projections.extend(observations)
            else:
                feed = {'source_key': source, 'predicates': {'inventory': _result('UNKNOWN', 'inventory_uncovered')}}
        except Exception as error:
            logging.getLogger(__name__).exception('Law observation failed for %s', source)
            reason = 'evaluation_timeout' if isinstance(error, TimeoutError) or time.monotonic() >= query.deadline else 'evidence_unavailable'
            feed = {'source_key': source, 'predicates': {name: _result('UNKNOWN', reason) for name in names}}
        feeds.append(feed)
    statuses = {predicate['status'] for feed in feeds for predicate in feed['predicates'].values()}
    status: OverallStatus = 'FAIL' if 'FAIL' in statuses else 'UNKNOWN' if 'UNKNOWN' in statuses else 'PASS'
    return {
        'schema_version': LAW_SCHEMA_VERSION, 'application_version': version('origo'),
        'sampling_slot': now.replace(second=0, microsecond=0).isoformat(),
        'evaluation_start': now.isoformat(), 'evaluation_end': (now + timedelta(seconds=max(0, LAW_EVALUATION_TIMEOUT_SECONDS - (query.deadline - time.monotonic())))).isoformat(),
        'inventory': inventory, 'status': status, 'feeds': feeds,
        'catalog_version': '', 'deployed_sha': '', 'projections': projections, 'gates': [],
    }

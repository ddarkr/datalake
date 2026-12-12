#!/usr/bin/env python3
"""Paired native AI and log summary proof, called by benchmark_greptime_egress.

prove_summary_cases(c, restart=callable, grpc_url='grpc://...') uses the
existing owned S3/meter context. restart must restart that same instance and
volumes and return only when SQL is ready. No services are created here.
Every output cell is compared; SQL/Flight failures are fatal, not skipped.
"""
import base64
import datetime as dt
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import urllib.parse
import urllib.request
from unittest.mock import patch

from scripts.analytics import aggregate as agg
from scripts.database import db_init, greptime_flight
from tools import benchmark_ai_incremental as ai
from tools import benchmark_greptime_storage as bench

ROOT = Path(__file__).resolve().parents[1]
TABLES = ('ai_session_summary', 'ai_activity_daily', 'ai_daily_summary',
          'ai_tool_daily', 'ai_log_daily')
ORIGIN = dt.datetime(2026, 9, 20)
NOW = ORIGIN + dt.timedelta(days=2, hours=6)
EPOCH = dt.datetime(1970, 1, 1)


def fixture_module(name):
    spec = importlib.util.spec_from_file_location('p4_fixture_' + name,
                                                  ROOT / 'tests' / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def ns(value):
    elapsed = value - EPOCH
    return ((elapsed.days * 86400 + elapsed.seconds) * 1_000_000
            + elapsed.microseconds) * 1000


def literal(value):
    if value is None:
        return 'NULL'
    if isinstance(value, bool):
        return 'true' if value else 'false'
    return ai._q(value)


def prove_summary_cases(c, *, restart, grpc_url):
    """Return per-phase meter evidence and full paired result digests.

    Context keys: base, auth=(user,password), snap_port, project, query_costs,
    comparison_costs, mirror_fault.
    Native OTLP metrics protobuf support and a real Flight endpoint required.
    Caller owns cleanup of this already isolated harness instance.
    """
    from tools.benchmark_greptime_egress import meter_delta, proven_zero_payload
    auth = base64.b64encode(('%s:%s' % c['auth']).encode()).decode()
    prefix = 'p4_summary_' + hashlib.sha256(c['project'].encode()).hexdigest()[:10]
    dbs = {'baseline': prefix + '_ordinary', 'strict': prefix + '_strict'}
    report = c.setdefault('summary_report', {})
    report.update(schema='greptime-summary-local-sst/2', phases={},
                  comparisons={}, databases=dbs, tables=TABLES,
                  clock=NOW.isoformat(), flight={}, checkpoints={})
    report['price_fixture'] = 'tests.test_ai_incremental.PRICE_P1; no external registry'
    strict_ctx = (c['base'], auth, dbs['strict'])

    def sql(db, statement):
        return ai.sql(c['base'], auth, db, statement)[0]

    def records(db, statement):
        payload = sql(db, statement)
        rec = payload['output'][0]['records']
        return [dict(zip([x['name'] for x in rec['schema']['column_schemas']], row))
                for row in rec['rows']]

    def measure(label, action, kind):
        before = bench.snap_get(c['snap_port'])
        entry = report['phases'][label] = {'kind': kind, 'status': 'running'}
        try:
            result = action()
            entry['status'] = 'success'
            return result
        except Exception as error:
            entry.update(status='failure', error=bench._redact(str(error)))
            raise
        finally:
            after = bench.snap_get(c['snap_port'])
            cost = meter_delta(before, after)
            entry.update(cost)
            bench.validate_meter_errors(after)
            if kind == 'verification_user_query':
                c['query_costs'].append(cost)
            elif kind == 'baseline_analytics_verification':
                c['comparison_costs'].append(cost)
            if kind == 'strict_analytics' and not proven_zero_payload(cost):
                entry['status'] = 'failure'
                raise AssertionError('strict analytics downloaded payload/unknown: ' + label)

    def insert(db, table, cols, rows):
        for start in range(0, len(rows), 150):
            chunk = rows[start:start + 150]
            sql(db, 'INSERT INTO "' + table + '" (' + ','.join('"' + x + '"' for x in cols)
                + ') VALUES ' + ','.join('(' + ','.join(literal(v) for v in row) + ')'
                                         for row in chunk))

    ai_fixture = fixture_module('test_ai_incremental')

    def ai_rows(db, late=False):
        traces, logs = ai_fixture.late_rows() if late else ai_fixture.base_history()
        for table, rows in (('opentelemetry_traces', traces), ('opentelemetry_logs', logs)):
            for row in rows:
                insert(db, table, list(row), [list(row.values())])

    settings = {'AGG_LOOKBACK_HOURS': '72', 'OTEL_TTL': '',
                'GREPTIME_GRPC_URL': grpc_url, 'GREPTIME_USER': c['auth'][0],
                'GREPTIME_PASSWORD': c['auth'][1], 'AGG_AI_FULL_REBUILD': '0'}

    def metrics(db, late=False, instrument='coding_agent.lines_of_code.count'):
        from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
        request = ExportMetricsServiceRequest()
        group = request.resource_metrics.add().scope_metrics.add()
        group.scope.name = 'p4-native-fixture'
        for tempo in (1, 2):
            metric = group.metrics.add(name=instrument)
            metric.sum.aggregation_temporality = tempo
            metric.sum.is_monotonic = True
            for minute, value in ((1, 3), (2, 8)):
                point = metric.sum.data_points.add(
                    time_unix_nano=ns(ORIGIN + dt.timedelta(hours=10, minutes=minute + int(late) * 5)),
                    start_time_unix_nano=ns(ORIGIN + dt.timedelta(hours=10)), as_int=value)
                for key, val in {'coding_agent.client': 'codex',
                                 'coding_agent.session.id': 'hist-0', 'type': 'added',
                                 'decision': 'accept', 'stream': str(tempo)}.items():
                    point.attributes.add(key=key).value.string_value = val
                point.attributes.add(key='datalake_temporality').value.int_value = tempo
                point.attributes.add(key='datalake_start_time_unix_nano').value.int_value = ns(ORIGIN + dt.timedelta(hours=10))
        req = urllib.request.Request(c['base'].rstrip('/') + '/v1/otlp/v1/metrics?db='
                                     + urllib.parse.quote(db), data=request.SerializeToString(),
                                     headers={'Content-Type': 'application/x-protobuf',
                                              'Authorization': 'Basic ' + auth}, method='POST')
        with urllib.request.urlopen(req, timeout=120) as response:
            response.read()

    def missing_capability():
        real_open = urllib.request.urlopen
        attempts = []
        def absent_endpoint(req, *args, **kwargs):
            attempts.append(req.full_url)
            if '/v1/sql' in req.full_url:
                raise AssertionError('strict capability absence retried ordinary SQL')
            req.full_url = req.full_url.replace('/v1/local-sql', '/v1/p4-missing-local-sql')
            return real_open(req, *args, **kwargs)
        with patch.dict(os.environ, dict(settings, AGG_LOCAL_SST_ONLY='1')), \
             patch.object(urllib.request, 'urlopen', absent_endpoint), \
             patch.object(agg, 'utcnow', return_value=NOW):
            cfg = agg.load_cfg()
            for section in (agg.ai_section, agg.log_section):
                previous = len(attempts)
                try:
                    section((c['base'], auth, dbs['strict']), cfg)
                except agg.SqlError:
                    pass
                else:
                    raise AssertionError('absent strict endpoint did not fail ' + section.__name__)
                if len(attempts) != previous + 1:
                    raise AssertionError(('strict capability retry', attempts))
        report['missing_capability'] = {'failed_closed': True, 'attempts': len(attempts)}


    def fixture(db):
        sql('public', 'CREATE DATABASE "' + db + '"')
        fixture_tables = set(TABLES) | {'opentelemetry_traces', 'opentelemetry_logs',
                                        'ai_aggregate_state', 'raw_retention_watermark'}
        for table, ddl in db_init.ddl_statements(''):
            if table in fixture_tables:
                sql(db, ddl)
        ai_rows(db)
        tool = {'event.name': 'codex.tool_result', 'session.id': 'sA',
                'gen_ai.tool.call.id': 'p4-tool', 'tool_name': 'shell'}
        insert(db, 'opentelemetry_logs', ['timestamp', 'severity_text', 'severity_number',
               'scope_name', 'log_attributes', 'resource_attributes'],
               [[ORIGIN.isoformat(' '), 'ERROR', 17, 'p4-tool', json.dumps(tool), '{}'],
                [(ORIGIN + dt.timedelta(days=1)).isoformat(' '), 'INFO', 9, 'p4-log', '{}', '{}']])
        metrics(db)
        for row in records(db, "SELECT table_name FROM information_schema.tables WHERE table_schema=" + literal(db)):
            sql(db, "ADMIN flush_table('" + row['table_name'] + "')")

    for side, db in dbs.items():
        measure(side + '_fixture_flush', lambda db=db: fixture(db), 'fixture_nonquery')

    def snapshot(db):
        return {table: sorted(records(db, 'SELECT * FROM "' + table + '"'),
                              key=lambda r: json.dumps(r, sort_keys=True)) for table in TABLES}

    def compare(label):
        sides = {side: measure(label + '_' + side + '_snapshot',
                              lambda db=db: snapshot(db), 'verification_user_query')
                 for side, db in dbs.items()}
        for table in TABLES:
            if sides['baseline'][table] != sides['strict'][table]:
                raise AssertionError(json.dumps({'phase': label, 'table': table,
                                                'baseline': sides['baseline'][table],
                                                'strict': sides['strict'][table]}, sort_keys=True))
        report['comparisons'][label] = {table: {'rows': len(rows),
            'sha256': hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()}
            for table, rows in sides['strict'].items()}
        return sides['strict']

    def run(side, label):
        db = dbs[side]
        strict = side == 'strict'
        with patch.dict(os.environ, dict(settings, AGG_LOCAL_SST_ONLY=str(int(strict)))):
            cfg = agg.load_cfg()
            real_flight = greptime_flight.flight_query
            calls = []
            def flight(*args, **kwargs):
                calls.append({'lower': bool(kwargs.get('lower')),
                              'strict': kwargs.get('local_sst_only', os.environ.get('AGG_LOCAL_SST_ONLY') == '1')})
                return real_flight(*args, **kwargs)
            real_urlopen = urllib.request.urlopen
            def guarded_urlopen(req, *args, **kwargs):
                url = req.full_url if isinstance(req, urllib.request.Request) else str(req)
                if strict and '/v1/sql' in url:
                    raise AssertionError('ordinary SQL retry during strict analytics')
                return real_urlopen(req, *args, **kwargs)
            def action():
                with patch.object(agg, 'utcnow', return_value=NOW), \
                     patch.object(agg, 'load_price_table', return_value=ai_fixture.PRICE_P1), \
                     patch.object(greptime_flight, 'flight_query', flight), \
                     patch.object(urllib.request, 'urlopen', guarded_urlopen):
                    counts, failed, _ = agg.run_all((c['base'], auth, db), cfg)
                    if failed:
                        raise AssertionError('failed native sections: ' + repr(failed))
                    return counts
            counts = measure(label + '_' + side, action,
                             'strict_analytics' if strict else 'baseline_analytics_verification')
            if not calls or (strict and not all(x['strict'] for x in calls)):
                raise AssertionError('native typed Flight path not exercised: ' + repr(calls))
            report['flight'][label + '_' + side] = calls
            return counts

    def both(label):
        counts = {side: run(side, label) for side in dbs}
        snap = compare(label)
        report['checkpoints'][label] = counts
        for side, db in dbs.items():
            state = measure(label + '_' + side + '_fence', lambda db=db:
                            records(db, 'SELECT fence FROM ai_aggregate_state'),
                            'verification_user_query')
            if not state or not all(row.get('fence') and json.loads(row['fence']) for row in state):
                raise AssertionError('native AI fence absent; full-scan fallback is not proof')
        return snap

    measure('flushed_fixture_same_volume_reopen', restart, 'restart_nonquery')
    first = both('sst_initial')
    if both('cached_sst_repeat') != first:
        raise AssertionError('cached repeat changed full user output cells')

    def state_snapshot():
        return sorted(records(dbs['strict'], 'SELECT * FROM ai_aggregate_state'),
                      key=lambda row: json.dumps(row, sort_keys=True))

    before_failure = measure('failure_before_state', state_snapshot, 'verification_user_query')
    measure('missing_capability_no_retry', missing_capability, 'capability_probe')
    after_failure = measure('failure_after_state', state_snapshot, 'verification_user_query')
    if before_failure != after_failure:
        raise AssertionError('strict capability failure advanced AI state')
    report['missing_capability']['state_unchanged'] = True
    if sum(r.get('lines_added') or 0 for r in first['ai_activity_daily']) != 19:
        raise AssertionError('native delta(3+8) + cumulative(8) activity oracle failed')
    if not any(r['tool_name'] == 'shell' for r in first['ai_tool_daily']):
        raise AssertionError('native tool log output missing')
    if not any(r['session_id'] == 'sA' for r in first['ai_session_summary']):
        raise AssertionError('cross-day native AI session fixture missing')
    if not any(r['severity_text'] == 'ERROR' for r in first['ai_log_daily']):
        raise AssertionError('native ERROR log daily output missing')

    def late(db):
        ai_rows(db, late=True)
        metrics(db, late=True)

    for side, db in dbs.items():
        measure(side + '_late_memtable', lambda db=db: late(db), 'fixture_nonquery')
    corrected = both('late_memtable')
    if corrected == first:
        raise AssertionError('late usage and activity did not change summary output')
    if both('unchanged_inputs') != corrected:
        raise AssertionError('unchanged inputs changed summary output')

    for side, db in dbs.items():
        measure(side + '_new_metric', lambda db=db: metrics(
            db, instrument='coding_agent.commit.count'), 'fixture_nonquery')
    before_restart = both('new_metric_registry')
    if before_restart['ai_activity_daily'] == corrected['ai_activity_daily']:
        raise AssertionError('new commit metric did not change activity output')
    measure('same_volume_restart', restart, 'restart_nonquery')
    if both('same_volume_restart') != before_restart:
        raise AssertionError('same-volume restart changed summary output')

    def trace_manifest():
        return sorted(records(dbs['strict'],
            "SELECT file_id,file_size,index_file_path,index_file_size FROM "
            "information_schema.ssts_manifest WHERE visible=true AND table_id IN "
            "(SELECT table_id FROM information_schema.tables WHERE table_schema="
            + literal(dbs['strict']) + " AND table_name='opentelemetry_traces')"),
            key=lambda row: row['file_id'])
    sources = measure('missing_input_manifest', trace_manifest, 'metadata_nonquery')
    if not sources:
        raise AssertionError('missing-input summary proof requires flushed native SSTs')

    def strict_source_rows():
        with patch.dict(os.environ, dict(settings, AGG_LOCAL_SST_ONLY='1')):
            _, rows = agg.guarded_fetch(*strict_ctx, agg._ai_table_sql('opentelemetry_traces'),
                                        agg.load_cfg()['max_rows'])
        return sorted(json.dumps(row, default=str) for row in rows)

    source_rows = measure('missing_input_source_rows', strict_source_rows, 'strict_analytics')
    if not source_rows:
        raise AssertionError('missing-input summary proof requires visible native trace rows')
    before_failure = measure('missing_input_before_state', state_snapshot, 'verification_user_query')
    ids = [row['file_id'] for row in sources]
    measure('summary_input_offline_hold', lambda: c['mirror_fault'](ids, False), 'fault_nonquery')
    try:
        def reject_missing_input():
            with patch.dict(os.environ, dict(settings, AGG_LOCAL_SST_ONLY='1',
                                             AGG_AI_FULL_REBUILD='1')), \
                 patch.object(agg, 'utcnow', return_value=NOW):
                try:
                    agg.ai_section(strict_ctx, agg.load_cfg())
                except agg.SqlError as error:
                    if 'SST_MIRROR_MISS' not in str(error):
                        raise
                    return
                raise AssertionError('missing local trace SST did not reject AI rebuild')
        measure('missing_input_strict_analytics', reject_missing_input, 'strict_analytics')
        if measure('missing_input_after_state', state_snapshot, 'verification_user_query') != before_failure:
            raise AssertionError('missing local SST advanced durable summary checkpoints')
        if measure('missing_input_after_manifest', trace_manifest, 'metadata_nonquery') != sources:
            raise AssertionError('missing local SST changed canonical input manifest')
    finally:
        measure('summary_input_offline_restore', lambda: c['mirror_fault'](ids, True), 'fault_nonquery')
    if measure('missing_input_repaired_source_rows', strict_source_rows, 'strict_analytics') != source_rows:
        raise AssertionError('repaired local input changed trace rows')
    if both('missing_input_repaired') != before_restart:
        raise AssertionError('repaired local input changed summary output cells')
    report['missing_input'] = {'failed_closed': True, 'state_unchanged': True,
                               'manifest_unchanged': True, 'repair_completed': True}
    return report

"""Internal S3 service proof for tools/demo.py; not a second benchmark CLI."""
import json
from pathlib import Path
import secrets
import time


def configure(state, env):
    state.update(s3_access='demo' + secrets.token_hex(8), s3_secret=secrets.token_hex(24))
    env.update(GREPTIME_STORAGE_TYPE='S3', S3_ENDPOINT_URL='https://s3meter:9000',
               S3_BUCKET='demo-data', S3_REGION='us-east-1', S3_ROOT='greptime',
               S3_ACCESS_KEY_ID=state['s3_access'], S3_SECRET_ACCESS_KEY=state['s3_secret'],
               S3_BACKUP_PREFIX='backups', STORAGE_METRICS_INTERVAL_SEC='0')


def extend_override(state, env, override):
    from tools import demo as d
    from tools import benchmark_greptime_storage as b
    directory = Path(state['directory'])
    b.fetch_minio_binary(str(directory))
    image = env.get('PYTHON_IMAGE', b.PYTHON_IMAGE_DEFAULT)
    services = {}
    services['minio'] = dict(image=image, profiles=['proof-storage'],
        entrypoint=['/minio-bin'], command=['server', '/data', '--address', ':9000'],
        environment={'MINIO_ROOT_USER': state['s3_access'], 'MINIO_ROOT_PASSWORD': state['s3_secret']},
        ports=['127.0.0.1::9000'], volumes=['minio-data:/data', str(directory / 'minio-bin') + ':/minio-bin:ro'])
    services['s3meter'] = dict(image=image, profiles=['proof-storage'],
        command=['python', '/meter.py', '--target', 'http://minio:9000', '--bind', '0.0.0.0',
                 '--port', '9000', '--status-bind', '0.0.0.0', '--status-port', '8080', '--allow-non-loopback'],
        ports=['127.0.0.1::8080'], volumes=[str(d.ROOT / 'tools/s3_meter.py') + ':/meter.py:ro'])
    # Same explicitly recorded, local-only endpoint substitution as the core harness.
    init = ('from scripts.database import greptime_preflight as p; p.main(); '
            'from pathlib import Path; f=Path("/out/greptimedb.toml"); '
            'f.write_text(f.read_text().replace("https://s3meter:9000", "http://s3meter:9000"))')
    services['db-init'] = {'command': ['python', '-c', init]}
    # The HTTP exception is confined to this owned synthetic project, not production source.
    backup = ('import sys; from scripts.storage import backup as b; '
              'b.require_https_endpoint=lambda value,name: value if value == "http://s3meter:9000" '
              'else (_ for _ in ()).throw(ValueError("not owned endpoint")); '
              'raise SystemExit(b.main(["backup",sys.argv[1]]))')
    services['backup'] = {'entrypoint': ['/opt/venv/bin/python', '-c', backup],
                          'environment': {'S3_ENDPOINT_URL': 'http://s3meter:9000'}}
    # Insert mappings into the existing YAML sections, retaining native !override tags.
    service_overrides = ''.join(f'  {name}: {json.dumps(config)}\n' for name, config in services.items())
    override = override.replace('services:\n', 'services:\n' + service_overrides, 1)
    override = override.replace('\nvolumes:\n', '\nvolumes:\n  minio-data: {}\n', 1)
    d.private_write(directory / 'restore-s3.yaml', json.dumps({'networks': {'default':
        {'external': True, 'name': state['project'] + '_default'}}}))
    d.save_state(state)
    return override


def start_storage(state):
    from tools import demo as d
    from tools import benchmark_greptime_storage as b
    d.compose(state, 'up', '-d', 'minio', 's3meter')
    port = d.compose(state, 'port', 'minio', '9000', capture=True).strip()
    endpoint = 'http://' + port
    b.wait_minio(endpoint, state['s3_access'], state['s3_secret'])
    status, _ = b.s3_request(endpoint, 'PUT', '/demo-data', state['s3_access'], state['s3_secret'])
    assert status in (200, 204), status
    state['meter_urls'] = {'s3meter': 'http://' + d.compose(
        state, 'port', 's3meter', '8080', capture=True).strip()}
    d.wait_for(lambda: meters(state), 'S3 response meters')
    state['startup_meter'] = meters(state)
    d.save_state(state)


def meters(state):
    from tools import demo as d
    return {name: d.request(url + '/snapshot') for name,url in state['meter_urls'].items()}


def cost(before, after):
    from tools.benchmark_greptime_egress import meter_delta, combine_costs
    parts = {name: meter_delta(before[name], after[name]) for name in before}
    operations = {name: {op: count - before[name].get('op_requests', {}).get(op, 0)
                         for op, count in after[name].get('op_requests', {}).items()} for name in before}
    return {'clients': parts, 'operations': operations, 'all_clients': combine_costs(list(parts.values()))}


def check(state):
    from tools import demo as d
    phases = {}
    previous = state['startup_meter']
    def phase(name, action):
        nonlocal previous
        before = meters(state)
        phases[name + '_preceding_gap'] = cost(previous, before)
        result = action()
        after = meters(state)
        phases[name] = cost(before, after)
        previous = after
        return result
    d.discover(state)
    running = d.compose(state, 'ps', '--services', '--status', 'running', capture=True).splitlines()
    assert 'aggregate' in running, running
    def idle():
        # Scheduled aggregation, exporter and Alloy scrapes run throughout; no dashboard queries here.
        for _ in range(4):
            d.compose(state, 'exec', '-T', 'storage-metrics', 'python', '-c',
                      'import urllib.request; r=urllib.request.urlopen("http://127.0.0.1:9105/metrics"); assert r.read()')
            time.sleep(15)
    phase('scheduled_aggregation_idle_and_metrics_60s', idle)
    def restart():
        d.compose(state, 'restart', 'greptimedb', 'storage-metrics')
        d.discover(state)
        # Health probe contains no table scan.
        d.wait_for(lambda: d.sql(state, 'SELECT 1'), 'restart health')
        time.sleep(15)
    phase('scheduled_aggregation_restart', restart)
    def summaries():
        d.wait_for(lambda: d.summaries_ready(state, queued=state.get('queued_verified', False)),
                   'scheduled aggregation summaries')
    # Existing demo oracles include durable queue ACK, privacy, dashboard and backup/restore.
    # Restore keeps the owned S3 service online; only the database/collectors are frozen.
    state['_service_oracles'] = True
    try:
        phase('scheduled_aggregation_summaries', summaries)
        phase('scheduled_service_oracles_and_backup_restore', lambda: d.check(state))
    finally:
        state.pop('_service_oracles', None)
        d.save_state(state)
    running = d.compose(state, 'ps', '--services', '--status', 'running', capture=True).splitlines()
    assert 'aggregate' in running, running
    final = meters(state)
    phases['final_gap'] = cost(previous, final)
    result = {'phases': phases, 'lifetime': cost(state['startup_meter'], final),
              'service_oracles': state['last_check'],
              'grafana_url': state['grafana_url'],
              'scope': 'All response bodies including unknowns; scheduled aggregation, dashboard and backup/restore costs are included, not zero claims.'}
    state['s3_proof'] = result
    d.private_write(Path(state['directory']) / 'proof.json', json.dumps(result, indent=2) + '\n')
    d.save_state(state)
    print(json.dumps(result, indent=2))
    return state


def stop(state):
    from tools import demo as d
    before = meters(state)
    services = d.compose(state, 'ps', '--services', '--status', 'running', capture=True).splitlines()
    clients = [service for service in services if service not in ('minio', 's3meter')]
    if clients:
        d.compose(state, 'stop', *clients)
    after = meters(state)
    result = {'shutdown': cost(before, after),
              'lifetime_through_client_shutdown': cost(state['startup_meter'], after)}
    state.setdefault('s3_proof', {}).update(result)
    d.private_write(Path(state['directory']) / 'proof.json', json.dumps(state['s3_proof'], indent=2) + '\n')
    d.save_state(state)
    print(json.dumps(result))

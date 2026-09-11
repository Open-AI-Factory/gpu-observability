from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app.repositories.resources import ResourceStore
from app.services.quality import QualityCache, quality_row
from app import settings
from app.main import app
from app.schemas.errors import ApiError
from tests.test_lifecycle import condition
from tests.test_workloads import workload_api
from tests.test_observations import observation_api


@pytest.mark.parametrize('reason', ['Preempted', 'Evicted', 'OOMKilled'])
def test_controller_retry_recovers_terminal_pod(workload_api, reason):
    client, admin, _, save, db, now = workload_api
    owner = save('Job', 'retry-job', 'retry')
    save('Pod', 'attempt-1', 'attempt-1', owner=owner, status={'phase':'Failed', 'reason':reason,
        'conditions':[condition('PodScheduled', now-timedelta(minutes=20))],
        'containerStatuses':[{'name':'main', 'state':{'terminated':{'reason':reason}}}]})
    row = client.get('/api/v1/runs/retry-job', headers=admin).json()['data']
    assert row['status'] == 'Pending'
    # Repair data persisted by the original lifecycle.v1 rule as well.
    with db.transaction() as conn:
        conn.execute(text("UPDATE workload_runs SET status='Evicted' WHERE run_id='retry-job'"))
    save('Pod', 'attempt-2', 'attempt-2', owner=owner, status={'phase':'Running',
        'containerStatuses':[{'name':'main','state':{'running':{'startedAt':(now-timedelta(seconds=5)).isoformat()}}}]})
    row = client.get('/api/v1/runs/retry-job', headers=admin).json()['data']
    assert (row['status'], row['reason']) == ('Running', None)
    save('Job', 'retry-job', 'retry', status={'conditions':[condition('Complete', datetime.now(timezone.utc))]})
    row = client.get('/api/v1/runs/retry-job', headers=admin).json()['data']
    assert row['status'] == 'Completed' and row['jct']['jct_seconds'] is not None


def test_new_attempt_supersedes_estimated_retry_timestamp(workload_api):
    client, admin, _, save, _, now = workload_api
    owner = save('Job', 'late-start-job', 'late-start')
    save('Pod', 'failed-at-unknown-time', 'failed-at-unknown-time', owner=owner, status={'phase':'Failed','reason':'Evicted'})
    save('Pod', 'known-retry', 'known-retry', owner=owner, status={'phase':'Running',
        'containerStatuses':[{'name':'main','state':{'running':{'startedAt':(now-timedelta(seconds=5)).isoformat()}}}]})
    assert client.get('/api/v1/runs/late-start-job',headers=admin).json()['data']['status'] == 'Running'
    save('Pod', 'known-retry', 'known-retry', owner=owner, status={'phase':'Pending',
        'conditions':[condition('PodScheduled',now-timedelta(seconds=10))]})
    assert client.get('/api/v1/runs/late-start-job',headers=admin).json()['data']['status'] == 'Running'


@pytest.mark.parametrize('retry,legacy_rejected', [(False, False), (True, False), (True, True)])
def test_confirmed_running_supersedes_estimated_initializing(workload_api, retry, legacy_rejected):
    from uuid import NAMESPACE_URL, uuid5
    from app.repositories.workloads import project_workloads
    client, admin, _, save, db, now = workload_api
    owner = save('Job', 'initializing-job', 'initializing-job')
    if retry:
        save('Pod', 'failed-attempt', 'failed-attempt', owner=owner, status={'phase':'Failed', 'reason':'Evicted'})
    save('Pod', 'current-attempt', 'current-attempt', owner=owner, spec={'nodeName':'node-a'},
        status={'phase':'Pending', 'containerStatuses':[{'name':'main', 'state':{'waiting':{'reason':'ContainerCreating'}}}]})
    assert client.get('/api/v1/runs/initializing-job', headers=admin).json()['data']['status'] == 'Initializing'
    save('Pod', 'current-attempt', 'current-attempt', owner=owner, spec={'nodeName':'node-a'},
        status={'phase':'Running', 'containerStatuses':[{'name':'main',
            'state':{'running':{'startedAt':(now-timedelta(seconds=5)).isoformat()}}}]})
    if legacy_rejected:
        with db.transaction() as conn:
            row = conn.execute(text("SELECT * FROM workload_status_history WHERE run_id='initializing-job' AND status='Running'")).mappings().one()
            legacy_id = str(uuid5(NAMESPACE_URL, '/'.join(['cluster-test', row['run_id'], row['source_uid'],
                row['resource_version'], row['status'], row['reason'] or '', 'lifecycle.v1'])))
            # Recreate the previously persisted OUT_OF_ORDER rejection without changing the raw Pod.
            conn.execute(text("UPDATE workload_status_history SET event_id=:legacy,quality=jsonb_set(quality,'{applied_to_current}','false') WHERE event_id=:id"),
                {'legacy':legacy_id, 'id':row['event_id']})
            conn.execute(text("UPDATE workload_runs SET status='Initializing' WHERE run_id='initializing-job'"))
            conn.execute(text("UPDATE workloads SET status='Initializing' WHERE latest_run_id='initializing-job'"))
            project_workloads(conn, 'cluster-test', ['ns-a'], datetime.now(timezone.utc))
            assert conn.scalar(text("SELECT count(*) FROM workload_status_history WHERE run_id='initializing-job' AND status='Running'")) == 2
            assert conn.scalar(text("SELECT quality->>'applied_to_current' FROM workload_status_history WHERE event_id=:id"), {'id':legacy_id}) == 'false'
    response = client.get('/api/v1/runs/initializing-job', headers=admin).json()['data']
    assert response['status'] == 'Running' and response['reason'] is None
    assert 'OUT_OF_ORDER' in response['reason_codes']
    with db.transaction() as conn:
        applied = conn.execute(text("SELECT status,quality FROM workload_status_history WHERE run_id='initializing-job' AND (quality->>'applied_to_current')::boolean ORDER BY observed_at DESC,sequence DESC LIMIT 1")).mappings().one()
        assert applied['status'] == 'Running' and applied['quality']['previous_status'] == 'Initializing'
        count = conn.scalar(text('SELECT count(*) FROM workload_status_history'))
        project_workloads(conn, 'cluster-test', ['ns-a'], datetime.now(timezone.utc))
        assert conn.scalar(text('SELECT count(*) FROM workload_status_history')) == count
    save('Pod', 'current-attempt', 'current-attempt', owner=owner,
        status={'phase':'Pending', 'conditions':[condition('PodScheduled', now-timedelta(seconds=10))]})
    assert client.get('/api/v1/runs/initializing-job', headers=admin).json()['data']['status'] == 'Running'


@pytest.mark.parametrize('phase,expected', [('Pending', 'Scheduled'), ('Running', 'Running')])
def test_confirmed_scheduling_advances_only_estimated_earlier_phase(workload_api, phase, expected):
    client, admin, _, save, _, now = workload_api
    save('Pod', 'scheduled-pod', 'scheduled-pod', status={'phase':phase})
    save('Pod', 'scheduled-pod', 'scheduled-pod', status={'phase':'Pending',
        'conditions':[condition('PodScheduled', now-timedelta(seconds=5))]})
    assert client.get('/api/v1/runs/scheduled-pod', headers=admin).json()['data']['status'] == expected


def test_capability_uses_capture_time_and_target_cadence(monkeypatch):
    cache = QualityCache(None, None, None, None)
    at = 1000
    labels = {'job':'vllm', 'instance':'pod'}
    cache.saved = {'at':at, 'rows':[quality_row(source, at, True, observed=at) for source in ('kubernetes','metadata-snapshot')],
        'objects':[{'resource':'pods','namespace_uid':'ns','data':{'metadata':{'name':'pod','namespace':'ns'},
            'spec':{'containers':[{'image':'vllm/vllm:0.9.0'}]}}}],
        'metrics':[{'metric':{'__name__':'vllm:request_success_total', **labels}, 'value':[at,'1'],
            'source_timestamp':at-5, 'valid_sample':True}],
        'up':[{'metric':labels,'value':[at,'1']}],
        'targets':[{'labels':labels,'health':'up','scrapeInterval':'30s'}]}
    for age in (0, 20, 26, 40, 100):
        monkeypatch.setattr('app.services.quality.time.time', lambda:at+age)
        assert cache.capabilities(SimpleNamespace(admin=True), 'vllm')[0]['verification_level']=='L2_telemetry'
    cache.saved['metrics'][0]['source_timestamp'] = at-50
    assert cache.capabilities(SimpleNamespace(admin=True), 'vllm')[0]['verification_level']=='L2_telemetry'
    cache.saved['metrics'][0]['source_timestamp'] = at-61
    assert cache.capabilities(SimpleNamespace(admin=True), 'vllm')[0]['verification_level']=='L1_installed'
    cache.saved['metrics'][0]['source_timestamp'] = at-5
    monkeypatch.setattr('app.services.quality.time.time', lambda:at+121)
    assert cache.capabilities(SimpleNamespace(admin=True), 'vllm')[0]['verification_level']=='L1_installed'


def test_late_namespace_resolves_only_its_lifetime(workload_api):
    client, admin, _, save, db, now = workload_api
    save('Pod', 'early', 'early', namespace='late', status={'phase':'Running'})
    save('Pod', 'old-incarnation', 'old', namespace='late', created=now-timedelta(days=4))
    save('Namespace', 'ns-late', 'late', namespace=None, created=now-timedelta(days=1))
    with db.transaction() as conn:
        rows = dict(conn.execute(text("SELECT uid,namespace_uid FROM resource_objects WHERE namespace='late'")).all())
    assert rows == {'early':'ns-late', 'old-incarnation':None}
    assert client.get('/api/v1/runs/early', headers=admin).status_code == 200


def test_projection_failure_advances_checkpoint_and_other_namespace(workload_api, monkeypatch):
    from app.repositories import workloads
    client, admin, _, save, db, _ = workload_api
    project = workloads.project_workloads
    def fail_one(conn, cluster, namespaces, observed):
        if 'ns-a' in namespaces:
            raise ValueError('test projection bound')
        return project(conn, cluster, namespaces, observed)
    monkeypatch.setattr(workloads, 'project_workloads', fail_one)
    save('Pod', 'bad', 'bad', status={'phase':'Running'})
    save('Pod', 'good', 'good', namespace='beta', status={'phase':'Running'})
    with db.transaction() as conn:
        assert conn.scalar(text("SELECT available FROM source_checkpoints WHERE source='pods'"))
        assert conn.scalar(text("SELECT count(*) FROM resource_objects WHERE uid IN ('bad','good')")) == 2
        assert conn.scalar(text("SELECT count(*) FROM metadata_consistency_findings WHERE code='PROJECTION_FAILED' AND closed_at IS NULL")) == 1
        conn.execute(text("UPDATE metadata_consistency_findings SET observed_at=now()-interval '31 seconds' WHERE code='PROJECTION_FAILED'"))
    assert client.get('/api/v1/runs/good', headers=admin).status_code == 200
    monkeypatch.setattr(workloads, 'project_workloads', project)
    ResourceStore(db, 'cluster-test').retry_projections()
    response = client.get('/api/v1/runs/bad', headers=admin)
    assert response.status_code == 200 and 'HISTORY_GAP' in response.json()['quality']['reason_codes']
    with db.transaction() as conn:
        assert conn.scalar(text("SELECT closed_at IS NOT NULL FROM metadata_consistency_findings WHERE code='PROJECTION_FAILED'"))


def test_postgresql_timeout_rolls_back_only_projection(workload_api, monkeypatch):
    from app.repositories import workloads
    client, admin, _, save, db, _ = workload_api
    project = workloads.project_workloads
    def timeout_one(conn, cluster, namespaces, observed):
        if namespaces == ['ns-a']:
            conn.execute(text("SET LOCAL statement_timeout='50ms'"))
            conn.execute(text('SELECT pg_sleep(0.2)'))
        return project(conn, cluster, namespaces, observed)
    monkeypatch.setattr(workloads, 'project_workloads', timeout_one)
    save('Pod', 'timeout', 'timeout', status={'phase':'Running'})
    save('Pod', 'unaffected', 'unaffected', namespace='beta', status={'phase':'Running'})
    with db.transaction() as conn:
        assert conn.scalar(text("SELECT count(*) FROM resource_objects WHERE uid='timeout'")) == 1
        assert conn.scalar(text("SELECT details->>'error_type' FROM metadata_consistency_findings WHERE code='PROJECTION_FAILED'")) == 'OperationalError'
    assert client.get('/api/v1/runs/unaffected', headers=admin).status_code == 200


def test_leadership_generation_fences_old_writer(database):
    first, second = ResourceStore(database, 'fenced-cluster'), ResourceStore(database, 'fenced-cluster')
    try:
        assert first.acquire() and not second.acquire()
        first.leader.invalidate()
        assert second.acquire()
        with pytest.raises(ApiError, match='leadership was lost'):
            first.checkpoint('pods', True)
        with pytest.raises(ApiError, match='leadership was lost'):
            first.save('pods', [], 'old-writer')
        with pytest.raises(ApiError, match='leadership was lost'):
            first.acquire()
        second.save('pods', [], 'new-writer')
        assert second.read('pods')[1]['resource_version'] == 'new-writer'
    finally:
        first.release()
        second.release()


def test_leader_handoff_waits_for_inflight_save(database):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from sqlalchemy import event
    first, second = ResourceStore(database, 'inflight-cluster'), ResourceStore(database, 'inflight-cluster', 'new-name')
    acquiring = Event()
    def generation_started(conn, cursor, statement, params, context, executemany):
        if 'RETURNING generation' in statement:
            acquiring.set()
    try:
        assert first.acquire()
        event.listen(database.engine, 'before_cursor_execute', generation_started)
        with ThreadPoolExecutor(max_workers=1) as executor:
            with database.transaction() as conn:
                first._fence(conn)
                conn.execute(text("SET LOCAL lock_timeout='2s'"))
                first.leader.invalidate()
                next_leader = executor.submit(second.acquire)
                assert acquiring.wait(2)
                assert not next_leader.done()
                first._cluster(conn)
                conn.execute(text("UPDATE clusters SET name='old-inflight' WHERE cluster_uid='inflight-cluster'"))
            assert next_leader.result(timeout=5)
        with database.transaction() as conn:
            assert conn.scalar(text("SELECT name FROM clusters WHERE cluster_uid='inflight-cluster'")) == 'new-name'
        with pytest.raises(ApiError):
            first.checkpoint('pods', True)
    finally:
        event.remove(database.engine, 'before_cursor_execute', generation_started)
        first.release()
        second.release()


def test_unchanged_projection_writes_no_workload_rows(workload_api):
    from app.repositories.workloads import project_workloads
    _, _, _, save, db, _ = workload_api
    owner = save('Job', 'stable', 'stable')
    save('Pod', 'stable-pod', 'stable-pod', owner=owner, status={'phase':'Running'})
    # Settle INITIAL_SNAPSHOT once; subsequent identical inputs must not write rows.
    for _ in range(2):
        with db.transaction() as conn:
            project_workloads(conn, 'cluster-test', ['ns-a'], datetime.now(timezone.utc))
    from sqlalchemy import event
    writes = []
    def changed_rows(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().startswith(('INSERT INTO workload_runs(', 'INSERT INTO workloads(', 'UPDATE workload_runs ', 'UPDATE workloads ')):
            writes.append((statement, cursor.rowcount))
    with db.transaction() as conn:
        event.listen(conn, 'after_cursor_execute', changed_rows)
        project_workloads(conn, 'cluster-test', ['ns-a'], datetime.now(timezone.utc))
        event.remove(conn, 'after_cursor_execute', changed_rows)
    assert writes and all(count == 0 for _, count in writes), writes


def test_default_workload_list_keeps_tenant_creation_boundary(workload_api):
    client, admin, viewer, save, _, now = workload_api
    save('Pod','long-running','long-running',created=now-timedelta(hours=3),status={'phase':'Running'})
    save('Pod','before-grant','before-grant',created=now-timedelta(hours=30),status={'phase':'Running'})
    assert client.get('/api/v1/workloads',headers=admin).json()['meta']['total'] == 2
    rows = client.get('/api/v1/workloads',headers=viewer).json()['data']
    assert [r['name'] for r in rows] == ['long-running']
    assert client.get('/api/v1/runs/before-grant',headers=viewer).status_code == 403
    assert client.get('/api/v1/workloads',params={'start':(now-timedelta(hours=1)).isoformat()},headers=admin).json()['meta']['total'] == 0


def test_readiness_roles_and_metadata_bound(observation_api, monkeypatch):
    client, admin, _, save, _, _, control, _ = observation_api
    save('Pod','large','large',spec={'containers':[{'name':'main','image':'vllm/vllm:0.9.0'}]})
    monkeypatch.setattr(settings, 'READY_REQUIRED_SOURCES', frozenset({'postgresql','tsdb'}))
    monkeypatch.setattr(settings, 'BACKEND_MAX_BYTES', 1)
    # Exercise the PG limit independently of HTTP response limits.
    checkpoints, objects, findings, limited = app.state.quality.metadata()
    assert limited and not objects and checkpoints
    monkeypatch.setattr(app.state.quality, 'metadata', lambda:(checkpoints, objects, findings, limited))
    monkeypatch.setattr(settings, 'BACKEND_MAX_BYTES', 16777216)
    control['ready'] = False
    client.portal.call(app.state.quality.refresh)
    quality = {r['source']:r for r in app.state.quality.read()['rows']}
    assert quality['postgresql']['availability'] == 'available'
    assert 'METADATA_LIMIT_EXCEEDED' in quality['metadata-snapshot']['reason_codes']
    assert client.get('/readyz').status_code == 200
    assert client.get('/api/v1/ai-platforms/capabilities?platform_type=vllm',headers=admin).json()['data'][0]['collection_status'] == 'stale'
    monkeypatch.setattr(settings, 'READY_REQUIRED_SOURCES', frozenset({'postgresql','tsdb','kubernetes'}))
    assert client.get('/readyz').status_code == 503
    app.state.quality.saved = None
    assert client.get('/readyz').status_code == 503


def test_quality_read_copies_rows_without_copying_payload():
    cache = QualityCache(None, None, None, None)
    cache.saved = {'at':datetime.now(timezone.utc).timestamp(), 'rows':[quality_row('postgresql',0,True)],
        'objects':[{'data':'immutable cached payload'}]}
    read = cache.read()
    read['rows'][0]['reason_codes'].append('response-only')
    assert cache.saved['rows'][0]['reason_codes'] == []
    assert read['objects'] is cache.saved['objects']


def test_eight_short_queries_queue_with_one_leader_connection(database):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from sqlalchemy import create_engine
    from app.repositories.database import Database
    with database.transaction() as conn:
        schema = conn.scalar(text('SELECT current_schema()'))
    bounded = Database('')
    bounded.engine = create_engine(database.engine.url, hide_parameters=True, pool_size=5, max_overflow=0,
        pool_timeout=5, connect_args={'options':f'-c search_path={schema},public'})
    leader = ResourceStore(bounded, 'parallel-cluster')
    barrier = Barrier(8)
    def query(_):
        barrier.wait(timeout=5)
        with bounded.transaction() as conn:
            conn.execute(text('SELECT pg_sleep(0.05)'))
            return conn.scalar(text('SELECT 1'))
    try:
        assert leader.acquire()
        with ThreadPoolExecutor(max_workers=8) as executor:
            assert list(executor.map(query, range(8))) == [1]*8
    finally:
        leader.release()
        bounded.close()


def test_catalog_covers_errors_and_shared_lifecycle_codes():
    import ast
    from pathlib import Path
    from app.schemas.catalog import ERROR_CODES, REASON_CODES, IDENTITY_SOURCE, WORKLOAD_REASON, WORKLOAD_STATUS
    from app.services.lifecycle import REASONS
    from app.repositories.workloads import STATES
    used = set()
    for path in Path('app').rglob('*.py'):
        for node in ast.walk(ast.parse(path.read_text(encoding='utf-8'))):
            if isinstance(node,ast.Call) and isinstance(node.func,ast.Name) and node.func.id=='ApiError' and len(node.args)>1:
                for code in ast.walk(node.args[1]):
                    if isinstance(code,ast.Constant) and isinstance(code.value,str):
                        used.add(code.value)
    assert used <= set(ERROR_CODES)
    assert REASONS == set(WORKLOAD_REASON) and STATES == set(WORKLOAD_STATUS)
    assert {'owner_uid','revision_uid'} <= set(IDENTITY_SOURCE)
    assert {'PROJECTION_FAILED','METADATA_LIMIT_EXCEEDED','RETRY_PENDING','JCT_INCOMPLETE','SESSION_NOT_INSTRUMENTED'} <= set(REASON_CODES)

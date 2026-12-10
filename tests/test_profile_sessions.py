from datetime import datetime, timedelta, timezone
from uuid import uuid5

import httpx
import pytest
from kubernetes_asyncio.client.exceptions import ApiException
from sqlalchemy import text

from app import settings
from app.main import app
from app.repositories import profile_sessions as ledger
from app.repositories.profile_sessions import new_session_id
from app.repositories.workloads import NS_GPUORC
from app.services.profiling import ProfileController, hot_path
from tests.test_smoke import bearer, login
from tests.test_workloads import workload_api, window


class FakeKube:
    """Pod GET/JSON Patch with RFC 6902 test semantics for the operations the controller sends."""

    def __init__(self, pods):
        self.pods, self.calls, self.fail = pods, [], set()

    async def pod(self, namespace, name, operations=None):
        self.calls.append((namespace, name, operations))
        pod = self.pods.get((namespace, name))
        if pod is None:
            raise ApiException(status=404)
        if operations is None:
            return {'metadata': {'uid': pod['uid'], 'labels': dict(pod['labels'])}}
        if name in self.fail:
            raise ApiException(status=500)
        labels = dict(pod['labels'])
        for op in operations:
            key = op['path'].removeprefix('/metadata/labels/').replace('~1', '/').replace('~0', '~')
            if op['op'] == 'test':
                actual = pod['uid'] if op['path'] == '/metadata/uid' else labels.get(key)
                if actual != op['value']:
                    raise ApiException(status=422)
            elif op['path'] == '/metadata/labels':
                labels = {}
            elif op['op'] in {'add', 'replace'}:
                labels[key] = op['value']
            elif op['op'] == 'remove':
                labels.pop(key)
        pod['labels'] = labels
        return {'metadata': {'uid': pod['uid'], 'labels': labels}}


def flame(numTicks=10):
    # names: total, main, hot ; levels: [offset,total,self,name]
    return {'flamebearer': {'names': ['total', 'main', 'hot'], 'numTicks': numTicks, 'maxSelf': 7,
                            'levels': [[0, 10, 0, 0], [0, 10, 3, 1], [0, 7, 7, 2]]}}


@pytest.fixture
def profile_api(workload_api, monkeypatch):
    client, admin, viewer, save, database, now = workload_api
    monkeypatch.setattr(settings, 'PROFILE_ACTUATION', 'pod_label')
    monkeypatch.setattr(settings, 'PROFILE_POD_LABELS', {'gpuorc.io/collect-mode': 'detailed', 'example.com/ebpf-profile': 'true'})
    monkeypatch.setattr(settings, 'NODE_CAPABILITY_PROFILES', {'node-b': 'mig_dcp_off'})
    monkeypatch.setattr(settings, 'DEV_USERS', settings.DEV_USERS + ';writer:writer:obs.read obs.profile.write')
    kube = FakeKube({})

    def running(uid, name, node, owner, labels=None):
        kube.pods[('alpha', name)] = {'uid': uid, 'labels': dict(labels or {'app': 'train'})}
        return save('Pod', uid, name, owner=owner, spec={'nodeName': node, 'containers': [{'name': 'main', 'image': 'vllm/vllm-openai:v0.6.0'}]},
                    status={'phase': 'Running', 'conditions': [{'type': 'Ready', 'status': 'True', 'lastTransitionTime': (now - timedelta(minutes=9)).isoformat()}],
                            'containerStatuses': [{'name': 'main', 'ready': True, 'state': {'running': {'startedAt': (now - timedelta(minutes=9)).isoformat()}}}]})

    pyro = {'calls': [], 'body': flame()}

    def respond(request):
        pyro['calls'].append(request)
        return httpx.Response(200, json=pyro['body'])

    app.state.pyroscope = httpx.AsyncClient(base_url='https://pyroscope.test/', transport=httpx.MockTransport(respond))
    app.state.profiles = ProfileController(database, kube)
    yield client, admin, viewer, save, database, now, kube, running, pyro
    client.portal.call(app.state.pyroscope.aclose)


def train(save, running, name='train', node='node-a'):
    job = save('Job', 'job-' + name, name)
    running('pod-' + name, name + '-0', node, job)
    return str(uuid5(NS_GPUORC, f'cluster-test/ns-a/Job/{name}'))


def test_session_ids_are_ulid_shaped():
    first, second = new_session_id(1_700_000_000), new_session_id(1_700_000_001)
    assert len(first) == 29 and first.startswith('ps-') and first < second and first[3] <= '7'


def test_hot_path_ranks_self_samples():
    path = hot_path(flame()['flamebearer'])
    assert [row['function'] for row in path] == ['hot', 'main'] and path[0]['self_ratio'] == 0.7
    with pytest.raises(ValueError):
        hot_path({'names': ['a'], 'numTicks': 1, 'levels': [[0, 1, 1]]})


def test_session_lifecycle_labels_limits_and_history(profile_api, audit_log):
    client, admin, viewer, save, database, now, kube, running, pyro = profile_api
    wid = train(save, running)
    body = {'workload_id': wid, 'mode': 'diagnostic', 'trigger_source': 'user_api', 'signal_allowlist': ['gpu_sm_active_ratio']}
    created = client.post('/api/v1/profile-sessions', json=body, headers={**admin, 'Idempotency-Key': 'k1'})
    assert created.status_code == 201, created.text
    session = created.json()['data']
    sid = session['profiling_session_id']
    assert session['state'] == 'active' and session['collect_mode'] == 'M3' and session['target']['pod_uids'] == ['pod-train']
    assert session['accepted_fields'] == ['gpu_sm_active_ratio'] and session['upload_endpoint'] is None
    assert 'BUDGET_GUARD_NOT_INSTRUMENTED' in created.json()['quality']['reason_codes']
    assert kube.pods[('alpha', 'train-0')]['labels'] == {'app': 'train', 'gpuorc.io/collect-mode': 'detailed',
                                                          'example.com/ebpf-profile': 'true', 'gpuorc.io/profile-session': sid}
    # Same key and body replays; another body with the key is a conflict.
    replay = client.post('/api/v1/profile-sessions', json=body, headers={**admin, 'Idempotency-Key': 'k1'})
    assert replay.status_code == 200 and replay.json()['data']['profiling_session_id'] == sid
    assert client.post('/api/v1/profile-sessions', json={**body, 'mode': 'detailed'}, headers={**admin, 'Idempotency-Key': 'k1'}).status_code == 409
    # One session per node.
    busy = client.post('/api/v1/profile-sessions', json={**body, 'mode': 'detailed'}, headers=admin)
    assert busy.status_code == 429 and busy.json()['code'] == 'SESSION_LIMIT_EXCEEDED' and 1 <= int(busy.headers['Retry-After']) <= 120
    status = client.get(f'/api/v1/workloads/{wid}/status', headers=admin).json()['data']
    assert status['status'] == 'Profiling' and status['active_profile_session_id'] == sid
    detail = client.get(f'/api/v1/profile-sessions/{sid}', headers=admin).json()
    assert detail['data']['profile_summary']['availability'] == 'available' and detail['data']['profile_summary']['hot_path'][0]['function'] == 'hot'
    assert 'pod_uid=~"pod-train"' in pyro['calls'][-1].url.params['query']
    assert detail['data']['overhead_observed']['availability'] == 'absent'
    listed = client.get('/api/v1/profile-sessions', params={'workload_id': wid, 'state': 'active'}, headers=admin).json()
    assert listed['meta']['total'] == 1
    stopped = client.post(f'/api/v1/profile-sessions/{sid}:stop', headers=admin)
    assert stopped.status_code == 200 and stopped.json()['data']['state'] == 'stopped' and stopped.json()['data']['stop_reason'] == 'user_request'
    assert kube.pods[('alpha', 'train-0')]['labels'] == {'app': 'train'}
    again = client.post(f'/api/v1/profile-sessions/{sid}:stop', headers=admin).json()['data']
    assert again['state'] == 'stopped' and client.get(f'/api/v1/profile-sessions/{sid}', headers=admin).json()['data']['actuation']['state'] == 'removed'
    assert client.get(f'/api/v1/workloads/{wid}/status', headers=admin).json()['data']['status'] == 'Running'
    timeline = client.get(f'/api/v1/workloads/{wid}/timeline', params={**window(datetime.now(timezone.utc)), 'signals': 'session'}, headers=admin).json()
    assert [(i['payload']['transition'], i['payload']['stop_reason']) for i in timeline['data']] == [('requested', None), ('active', None), ('stopped', 'user_request')]
    # Collection changes leave an audit trail: who asked, for which session, and every Pod label change.
    trail = [e for e in audit_log if e['event'].startswith('profile_session.')]
    assert [(e['event'], e['outcome'], e.get('action')) for e in trail] == [
        ('profile_session.create', 'success', None), ('profile_session.labels', 'success', 'apply'),
        ('profile_session.create', 'replayed', None), ('profile_session.stop', 'success', None),
        ('profile_session.labels', 'success', 'remove'), ('profile_session.stop', 'success', None)]
    assert {e['session_id'] for e in trail} == {sid} and trail[0]['sub'] == 'admin' and trail[1]['pods'] == ['train-0']


def test_stop_during_actuation_still_restores_labels(profile_api):
    client, admin, viewer, save, database, now, kube, running, _ = profile_api
    wid = train(save, running)
    patch = kube.pod

    async def stop_mid_apply(namespace, name, operations=None):
        result = await patch(namespace, name, operations)
        if operations and operations[-1]['op'] == 'add':  # the label patch, not a restore
            # A concurrent :stop (or TTL expiry) lands after admission but before the actuation is recorded.
            with database.transaction() as connection:
                sid = connection.scalar(text("SELECT session_id FROM profile_sessions WHERE state='requested'"))
                ledger.transition(connection, sid, 'stopped', datetime.now(timezone.utc), stop_reason='user_request')
        return result

    kube.pod = stop_mid_apply
    created = client.post('/api/v1/profile-sessions', json={'workload_id': wid, 'mode': 'detailed', 'trigger_source': 'user_api'}, headers=admin)
    assert created.status_code == 201, created.text
    sid = created.json()['data']['profiling_session_id']
    assert created.json()['data']['state'] == 'stopped'
    assert kube.pods[('alpha', 'train-0')]['labels'] == {'app': 'train'}
    assert client.get(f'/api/v1/profile-sessions/{sid}', headers=admin).json()['data']['actuation']['state'] == 'removed'


def test_session_ttl_finished_target_and_prior_labels(profile_api):
    client, admin, viewer, save, database, now, kube, running, _ = profile_api
    wid = train(save, running)
    kube.pods[('alpha', 'train-0')]['labels']['gpuorc.io/collect-mode'] = 'detailed'  # registered detailed-collection target before the session
    sid = client.post('/api/v1/profile-sessions', json={'workload_id': wid, 'mode': 'detailed', 'trigger_source': 'aiops'}, headers=admin).json()['data']['profiling_session_id']
    with database.transaction() as connection:
        connection.execute(text("UPDATE profile_sessions SET expires_at=created_at+interval '1 millisecond' WHERE session_id=:id"), {'id': sid})
    expired = client.get(f'/api/v1/profile-sessions/{sid}', headers=admin).json()['data']
    assert expired['state'] == 'expired' and expired['stop_reason'] == 'ttl' and expired['actuation']['state'] == 'removed'
    assert kube.pods[('alpha', 'train-0')]['labels'] == {'app': 'train', 'gpuorc.io/collect-mode': 'detailed'}
    other = train(save, running, 'other', 'node-b')
    created = client.post('/api/v1/profile-sessions', json={'workload_id': other, 'mode': 'detailed', 'trigger_source': 'aiops'}, headers=admin).json()
    assert 'DCP_DISABLED_BY_POLICY' in created['quality']['reason_codes'] and created['data']['capability_profile'] == 'mig_dcp_off'
    save('Pod', 'pod-other', 'other-0', owner={'uid': 'job-other', 'name': 'other', 'kind': 'Job', 'apiVersion': 'batch/v1', 'controller': True},
         status={'phase': 'Running'}, deleted=True)
    finished = client.get(f"/api/v1/profile-sessions/{created['data']['profiling_session_id']}", headers=admin).json()['data']
    assert finished['state'] == 'completed' and finished['stop_reason'] == 'workload_finished'


def test_one_namespace_cannot_hold_every_cluster_slot(profile_api, monkeypatch):
    client, admin, viewer, save, database, now, kube, running, _ = profile_api
    first, second = train(save, running), train(save, running, 'other', 'node-b')
    body = {'mode': 'detailed', 'trigger_source': 'aiops'}
    assert client.post('/api/v1/profile-sessions', json={**body, 'workload_id': first}, headers=admin).status_code == 201
    # Cluster (2) and node (1 per node) limits allow this one; the namespace limit does not.
    limited = client.post('/api/v1/profile-sessions', json={**body, 'workload_id': second}, headers=admin)
    assert limited.status_code == 429 and limited.json()['details'] == {'scope': 'namespace', 'limit': 1}
    monkeypatch.setattr(settings, 'PROFILE_MAX_SESSIONS_PER_NAMESPACE', 2)
    assert client.post('/api/v1/profile-sessions', json={**body, 'workload_id': second}, headers=admin).status_code == 201


def test_session_list_filters_paging_and_tenant_visibility(profile_api):
    client, admin, viewer, save, database, now, kube, running, _ = profile_api
    session = client.post('/api/v1/profile-sessions', json={'workload_id': train(save, running), 'mode': 'detailed', 'trigger_source': 'aiops'},
                          headers=admin).json()['data']
    sid, target = session['profiling_session_id'], session['target']

    def listed(headers, **params):
        body = client.get('/api/v1/profile-sessions', params=params, headers=headers).json()
        return body['meta']['total'], [row['profiling_session_id'] for row in body['data']]

    every = {'workload_id': target['workload_id'], 'run_id': target['run_id'], 'state': 'active', 'mode': 'detailed', 'trigger_source': 'aiops'}
    assert listed(admin) == listed(admin, **every) == (1, [sid])
    for name, other in [('workload_id', 'other'), ('run_id', 'other'), ('state', 'stopped'), ('mode', 'diagnostic'), ('trigger_source', 'user_api')]:
        assert listed(admin, **{**every, name: other}) == (0, []), name
    assert listed(admin, page=2, limit=1) == (1, [])  # an empty page still reports the total
    # The fixture grants viewer ns-a from a day before the session.
    assert listed(viewer, **every) == (1, [sid]) and client.get(f'/api/v1/profile-sessions/{sid}', headers=viewer).status_code == 200
    # A grant that starts after the session was created does not reveal it.
    with database.transaction() as connection:
        connection.execute(text("UPDATE tenant_bindings SET valid_time=tstzrange(now(),NULL,'[)') WHERE binding_id='grant'"))
    assert listed(viewer) == (0, [])
    assert client.get(f'/api/v1/profile-sessions/{sid}', headers=viewer).json()['code'] == 'TENANT_ACCESS_DENIED'


def test_session_admission_rejects_wrong_targets_and_scope(profile_api, monkeypatch):
    client, admin, viewer, save, database, now, kube, running, _ = profile_api
    job = save('Job', 'job-wait', 'wait')
    save('Pod', 'pod-wait', 'wait-0', owner=job, status={'phase': 'Pending'})
    waiting = str(uuid5(NS_GPUORC, 'cluster-test/ns-a/Job/wait'))
    body = {'workload_id': waiting, 'mode': 'detailed', 'trigger_source': 'aiops'}
    assert client.post('/api/v1/profile-sessions', json=body, headers=admin).json()['code'] == 'WORKLOAD_NOT_RUNNING'
    assert client.post('/api/v1/profile-sessions', json={**body, 'mode': 'basic'}, headers=admin).status_code == 422
    assert client.post('/api/v1/profile-sessions', json={**body, 'signal_allowlist': ['unknown']}, headers=admin).json()['code'] == 'UNKNOWN_STANDARD_NAME'
    assert client.post('/api/v1/profile-sessions', json={**body, 'workload_id': 'missing'}, headers=admin).status_code == 404
    assert client.post('/api/v1/profile-sessions', json=body, headers=viewer).json()['code'] == 'INSUFFICIENT_SCOPE'
    wid = train(save, running)
    writer = bearer(login('writer', 'writer'))
    with database.transaction() as connection:
        connection.execute(text('''INSERT INTO tenant_bindings(binding_id,cluster_uid,issuer,principal_sub,tenant_id,namespace_uid,access_scopes,valid_time,source)
            VALUES ('w','cluster-test',:issuer,'writer','tenant-a','ns-a',ARRAY['obs.read'],tstzrange(now()-interval '1 day',NULL,'[)'),'test')'''), {'issuer': settings.DEV_ISSUER})
    # A read binding never authorizes a collection change.
    assert client.post('/api/v1/profile-sessions', json={**body, 'workload_id': wid}, headers=writer).json()['code'] == 'TENANT_ACCESS_DENIED'
    with database.transaction() as connection:
        connection.execute(text("UPDATE tenant_bindings SET access_scopes=ARRAY['obs.read','obs.profile.write'] WHERE binding_id='w'"))
    created = client.post('/api/v1/profile-sessions', json={**body, 'workload_id': wid}, headers=writer)
    assert created.status_code == 201, created.text
    sid = created.json()['data']['profiling_session_id']
    assert client.get(f'/api/v1/profile-sessions/{sid}', headers=writer).status_code == 200
    assert client.post(f'/api/v1/profile-sessions/{sid}:stop', headers=viewer).json()['code'] == 'INSUFFICIENT_SCOPE'
    assert client.post('/api/v1/profile-sessions/ps-missing:stop', headers=writer).json()['code'] == 'TENANT_ACCESS_DENIED'
    with database.transaction() as connection:
        connection.execute(text("UPDATE source_checkpoints SET observed_at=now()-interval '10 minutes' WHERE source='pods'"))
    stale = client.post('/api/v1/profile-sessions', json={**body, 'workload_id': wid}, headers=admin)
    assert stale.status_code == 503 and stale.headers['Retry-After'] == '5'


def test_actuation_failure_rolls_back_and_disabled_mode_only_records(profile_api, monkeypatch):
    client, admin, viewer, save, database, now, kube, running, _ = profile_api
    job = save('Job', 'job-pair', 'pair')
    running('pod-a', 'pair-0', 'node-a', job)
    running('pod-b', 'pair-1', 'node-a', job)
    kube.fail.add('pair-1')
    wid = str(uuid5(NS_GPUORC, 'cluster-test/ns-a/Job/pair'))
    failed = client.post('/api/v1/profile-sessions', json={'workload_id': wid, 'mode': 'detailed', 'trigger_source': 'aiops'}, headers=admin).json()['data']
    assert failed['state'] == 'failed' and failed['stop_reason'] == 'controller_error' and failed['actuation']['error'] == 'ApiException'
    assert kube.pods[('alpha', 'pair-0')]['labels'] == {'app': 'train'}
    monkeypatch.setattr(settings, 'PROFILE_ACTUATION', 'none')
    recorded = client.post('/api/v1/profile-sessions', json={'workload_id': wid, 'mode': 'detailed', 'trigger_source': 'aiops'}, headers=admin).json()
    assert recorded['data']['state'] == 'requested' and 'PROFILE_ACTUATION_DISABLED' in recorded['quality']['reason_codes']
    summary = client.get(f"/api/v1/profile-sessions/{recorded['data']['profiling_session_id']}", headers=admin).json()['data']['profile_summary']
    assert summary == {'availability': 'absent', 'missing_reason': 'not_instrumented', 'value': None, 'source': 'pyroscope',
                       'profile_type': settings.PYROSCOPE_PROFILE_TYPE, 'sample_count': None, 'capture_window': None, 'hot_path': []}

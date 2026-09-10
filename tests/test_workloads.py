from datetime import datetime, timedelta, timezone
from uuid import uuid5

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app import settings
from app.adapters.kube import RESOURCES, Resource, clean_object
from app.main import app
from app.repositories.resources import ResourceStore
from app.repositories.workloads import NS_GPUORC, identity, project_workloads
from tests.test_smoke import bearer, login


@pytest.fixture
def workload_api(database, monkeypatch):
    monkeypatch.setattr(settings, 'CLUSTER_UID', 'cluster-test')
    monkeypatch.setattr(settings, 'CLUSTER_ALIASES', ('test',))
    monkeypatch.setattr(settings, 'KUBE_API_URL', '')
    now = datetime.now(timezone.utc)
    store = ResourceStore(database, 'cluster-test')
    def save(kind, uid, name, *, owner=None, namespace='alpha', created=None, labels=None, deleted=False, **fields):
        resource = next((r for r in RESOURCES if r.kind == kind), Resource(kind.lower()+'s.example.test', '/unused', kind, 'example.test/v1'))
        obj = {'metadata': {'uid': uid, 'name': name, 'namespace': namespace, 'resourceVersion': str(int(datetime.now().timestamp()*1000000)),
                'creationTimestamp': (created or now-timedelta(minutes=30)).isoformat(), 'labels': labels or {},
                'ownerReferences': [owner] if owner else []}, **fields}
        cleaned = clean_object(obj, resource)
        store.save(resource.name, [cleaned], obj['metadata']['resourceVersion'], deleted=deleted)
        return {'uid': uid, 'name': name, 'kind': kind, 'apiVersion': resource.api_version, 'controller': True}
    save('Namespace', 'ns-a', 'alpha', namespace=None, created=now-timedelta(days=2))
    save('Namespace', 'ns-b', 'beta', namespace=None, created=now-timedelta(days=2))
    with database.transaction() as connection:
        connection.execute(text('''INSERT INTO tenant_bindings
            (binding_id,cluster_uid,issuer,principal_sub,tenant_id,namespace_uid,valid_time,source)
            VALUES ('grant','cluster-test',:issuer,'viewer','tenant-a','ns-a',tstzrange(now()-interval '1 day',NULL,'[)'),'test')'''), {'issuer': settings.DEV_ISSUER})
    with TestClient(app) as client:
        app.state.database = database
        yield client, bearer(login('admin', 'admin')), bearer(login('viewer', 'viewer')), save, database, now


def window(now):
    return {'start': (now-timedelta(hours=12)).isoformat(), 'end': (now+timedelta(seconds=1)).isoformat()}


def test_job_rerun_identity_filters_and_exact_uid_relations(workload_api):
    client, admin, viewer, save, database, now = workload_api
    job = save('Job', 'job-old', 'train', created=now-timedelta(hours=2))
    save('Pod', 'pod-old', 'worker-old', owner=job, status={'phase': 'Succeeded'})
    job = save('Job', 'job-new', 'train', labels={'gpuorc.io/primary-type': 'TRAINING'})
    save('Pod', 'pod-new', 'worker-new', owner=job, spec={'nodeName': 'node-a', 'containers': [{'name': 'main', 'image': 'training:v1', 'env': [{'name': 'SECRET', 'value': 'private'}]}]},
         status={'phase': 'Running', 'containerStatuses': [{'name': 'main', 'restartCount': 1, 'containerID': 'containerd://abc'}]})
    wid = str(uuid5(NS_GPUORC, 'cluster-test/ns-a/Job/train'))
    response = client.get('/api/v1/workloads', params=window(now), headers=viewer)
    assert response.status_code == 200, response.text
    assert response.json()['meta']['total'] == 1 and response.json()['data'][0]['workload_id'] == wid
    body = client.get('/api/v1/workloads/'+wid, headers=viewer).json()['data']
    assert body['identity_source'] == 'derived_owner_name' and body['latest_run_id'] == 'job-new'
    assert body['run']['pods'][0]['containers'][0]['restart_ordinal'] == 1
    assert 'SECRET' not in str(body) and 'env' not in str(body)
    runs = client.get(f'/api/v1/workloads/{wid}/runs', headers=viewer).json()
    assert [r['run_id'] for r in runs['data']] == ['job-new', 'job-old'] and runs['meta']['total'] == 2
    run = client.get('/api/v1/runs/job-old', headers=viewer).json()['data']
    assert run['workload_id'] == wid and run['identity_source'] == 'owner_uid'
    repeated = list(window(now).items()) + [('workload_id',wid),('workload_id',wid),('status','Running'),('owner_kind','Job')]
    assert client.get('/api/v1/workloads',params=repeated,headers=viewer).json()['meta']['total'] == 1
    assert client.get('/api/v1/workloads',params={**window(now),'primary_type':'INFERENCE'},headers=viewer).json()['meta']['total'] == 0
    assert client.get('/api/v1/workloads',params={**window(now),'sort':'name;DROP'},headers=admin).status_code == 400
    assert client.get('/api/v1/workloads/'+wid,params={'as_of':(now-timedelta(days=1)).isoformat()},headers=viewer).status_code == 409
    with database.transaction() as connection:
        assert connection.scalar(text("SELECT parent_uid FROM resource_relations WHERE child_uid='pod-new' AND relation_type='run' AND upper_inf(valid_time)")) == 'job-new'
        connection.execute(text('''INSERT INTO gpu_allocations
            (cluster_uid,gpu_uuid,pod_uid,namespace_uid,container_name,resource_name,valid_time,source,observed_at,evidence_ref)
            VALUES ('cluster-test','GPU-a','pod-new','ns-a','main','nvidia.com/gpu',
                tstzrange(now()-interval '1 hour',NULL,'[)'),'podresources',now(),'test://verified')'''))
    allocated = client.get('/api/v1/workloads/'+wid,headers=viewer).json()['data']
    assert allocated['gpu_count'] == 1 and allocated['allocations'][0]['run_id'] == 'job-new'
    assert datetime.fromisoformat(allocated['allocations'][0]['valid_from'].replace('Z','+00:00')) >= now
    assert allocated['field_quality']['gpu_count']['availability'] == 'degraded'


def test_service_revisions_and_pod_name_reuse(workload_api):
    client, admin, _, save, _, now = workload_api
    deployment = save('Deployment','deployment','serve')
    rs1 = save('ReplicaSet','rs-1','serve-v1',owner=deployment,created=now-timedelta(hours=2))
    rs2 = save('ReplicaSet','rs-2','serve-v2',owner=deployment)
    save('Pod','replica-1','replica-1',owner=rs1,status={'phase':'Running'})
    save('Pod','replica-2','replica-2',owner=rs2,status={'phase':'Running'})
    save('Pod','solo-old','solo',created=now-timedelta(hours=3),status={'phase':'Succeeded'})
    save('Pod','solo-new','solo',status={'phase':'Pending'})
    rows = client.get('/api/v1/workloads',params=window(now),headers=admin).json()['data']
    assert len(rows) == 2
    service = next(r for r in rows if r['name'] == 'serve')
    assert service['latest_run_id'] == 'rs-2'
    runs = client.get('/api/v1/workloads/'+service['workload_id']+'/runs',headers=admin).json()['data']
    assert {r['run_id'] for r in runs} == {'rs-1','rs-2'}
    assert all(r['identity_source'] == 'revision_uid' for r in runs)
    solo = next(r for r in rows if r['name'] == 'solo')
    runs = client.get('/api/v1/workloads/'+solo['workload_id']+'/runs',headers=admin).json()['data']
    assert {r['run_id'] for r in runs} == {'solo-old','solo-new'}
    assert all(r['identity_source'] == 'fallback_pod_uid' for r in runs)


def test_cronjob_generations_missing_owner_and_collision_quarantine(workload_api):
    client, admin, viewer, save, database, now = workload_api
    cron = save('CronJob','cron','nightly')
    j1 = save('Job','j1','nightly-1',owner=cron,created=now-timedelta(hours=2))
    j2 = save('Job','j2','nightly-2',owner=cron)
    save('Pod','p1','worker-1',owner=j1,status={'phase':'Succeeded'})
    save('Pod','p2','worker-2',owner=j2,status={'phase':'Running'})
    save('Pod','orphan','orphan',owner={**j1,'uid':'missing'})
    save('Pod','issued-a','issued-a',labels={'gpuorc.io/workload-id':'issued-work','gpuorc.io/run-id':'issued-run'})
    save('Pod','issued-b','issued-b',namespace='beta',labels={'gpuorc.io/workload-id':'issued-work','gpuorc.io/run-id':'issued-run'})
    rows = client.get('/api/v1/workloads',params=window(now),headers=admin).json()['data']
    cronrow = next(r for r in rows if r['name'] == 'nightly')
    assert {r['run_id'] for r in client.get('/api/v1/workloads/'+cronrow['workload_id']+'/runs',headers=admin).json()['data']} == {'j1','j2'}
    assert not any(r['name']=='orphan' or r['namespace']=='beta' for r in rows)
    with database.transaction() as connection:
        codes = set(connection.execute(text('SELECT code FROM metadata_consistency_findings WHERE closed_at IS NULL')).scalars())
        assert {'OWNER_CHAIN_MISSING','WORKLOAD_ID_COLLISION'} <= codes
        assert connection.scalar(text("SELECT namespace_uid FROM workloads WHERE workload_id='issued-work'")) == 'ns-a'
    assert 'IDENTITY_AMBIGUOUS' in client.get('/api/v1/workloads',params=window(now),headers=viewer).json()['quality']['reason_codes']


def test_namespace_uid_recreation_and_cross_tenant_detail(workload_api):
    client, admin, viewer, save, _, now = workload_api
    save('Pod','alpha-pod','same-name',status={'phase':'Running'})
    save('Pod','beta-pod','same-name',namespace='beta',status={'phase':'Running'})
    all_rows = client.get('/api/v1/workloads',params=window(now),headers=admin).json()['data']
    beta = next(row for row in all_rows if row['namespace']=='beta')
    assert client.get('/api/v1/workloads/'+beta['workload_id'],headers=viewer).status_code == 403
    assert client.get('/api/v1/runs/beta-pod',headers=viewer).status_code == 403
    assert client.get('/api/v1/workloads/unknown',headers=viewer).status_code == 403
    save('Namespace','ns-recreated','alpha',namespace=None,created=now-timedelta(minutes=10))
    save('Pod','alpha-new','same-name',created=now-timedelta(minutes=5),status={'phase':'Running'})
    rows = client.get('/api/v1/workloads',params=window(now),headers=viewer).json()['data']
    assert {r['namespace_uid'] for r in rows} == {'ns-a'}
    assert all(r['latest_run_id']!='alpha-new' for r in rows)


def test_stateful_revision_uid_and_idempotent_projection(workload_api):
    client, admin, _, save, database, now = workload_api
    owner = save('StatefulSet','stateful','serve')
    save('Pod','stateful-pod','serve-0',owner=owner,labels={'controller-revision-hash':'serve-hash'},status={'phase':'Running'})
    assert client.get('/api/v1/runs/stateful-pod',headers=admin).json()['data']['identity_source']=='fallback_pod_uid'
    save('ControllerRevision','revision-uid','serve-hash',owner=owner)
    with database.transaction() as connection:
        before = connection.scalar(text('SELECT count(*) FROM resource_relations'))
        project_workloads(connection,'cluster-test',['ns-a'],datetime.now(timezone.utc))
        assert connection.scalar(text('SELECT count(*) FROM resource_relations')) == before
    rows = client.get('/api/v1/workloads',params=window(now),headers=admin).json()['data']
    assert rows[0]['latest_run_id'] == 'revision-uid'
    assert client.get('/api/v1/runs/revision-uid',headers=admin).json()['data']['pods'][0]['pod_uid'] == 'stateful-pod'
    assert client.get('/api/v1/workloads/'+rows[0]['workload_id']+'/runs',headers=admin).json()['meta']['total']==1
    alias = client.get('/api/v1/runs/stateful-pod',headers=admin).json()['data']
    assert alias['run_id']=='revision-uid' and alias['requested_run_id']=='stateful-pod'
    notebook = save('Notebook','notebook','notebook')
    stateful = save('StatefulSet','nb-stateful','notebook',owner=notebook)
    save('ControllerRevision','nb-revision','notebook-hash',owner=stateful)
    save('Pod','nb-pod','notebook-0',owner=stateful,status={'phase':'Running'})
    assert client.get('/api/v1/runs/nb-revision',headers=admin).status_code==404
    daemon = save('DaemonSet','daemon','agent')
    save('ControllerRevision','daemon-revision','agent-abc123',owner=daemon,labels={'controller-revision-hash':'abc123'})
    save('Pod','daemon-pod','agent-1',owner=daemon,labels={'controller-revision-hash':'abc123'},status={'phase':'Running'})
    assert client.get('/api/v1/runs/daemon-revision',headers=admin).json()['data']['pods'][0]['pod_uid']=='daemon-pod'


def test_owner_cycle_and_namespace_boundary_are_not_resolved():
    def row(uid, parent, namespace='ns-a'):
        return {'uid':uid,'kind':'Pod','name':uid,'namespace_uid':namespace,'cluster_uid':'cluster', 'api_version':'v1',
                'data':{'metadata':{'ownerReferences':[{'uid':parent,'kind':'Pod','name':parent,'apiVersion':'v1','controller':True}]}}}
    objects = {'a':row('a','b'),'b':row('b','a')}
    with pytest.raises(ValueError,match='CYCLE'):
        identity(objects['a'],objects)
    objects['b']['namespace_uid']='ns-b'
    with pytest.raises(ValueError,match='CONFLICT'):
        identity(objects['a'],objects)

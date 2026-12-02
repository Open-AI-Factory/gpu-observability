import base64
import json
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid5

import pytest
from sqlalchemy import text

from app import settings
from app.deps.cursor import encode
from app.repositories.resources import ResourceStore
from app.repositories.workloads import NS_GPUORC, project_workloads
from tests.test_workloads import workload_api, window


def wid(kind='Job', name='train'):
    return str(uuid5(NS_GPUORC, f'cluster-test/ns-a/{kind}/{name}'))


def condition(kind, when, status='True', **kwargs):
    return {'type': kind, 'status': status, 'lastTransitionTime': when.isoformat(), **kwargs}


def test_lifecycle_jct_retry_terminal_and_restart_idempotence(workload_api):
    client, admin, _, save, db, now = workload_api
    submitted, scheduled, running, completed = [now-timedelta(minutes=m) for m in (20, 18, 17, 5)]
    owner = save('Job', 'job', 'train', created=submitted, spec={'backoffLimit': 2})
    save('Pod', 'pod', 'worker', owner=owner, created=submitted, status={'phase': 'Pending', 'conditions': [condition('PodScheduled',scheduled)]})
    response = client.get(f'/api/v1/workloads/{wid()}/status', headers=admin).json()['data']
    assert response['status'] == 'Scheduled'
    save('Pod', 'pod', 'worker', owner=owner, created=submitted, status={'phase': 'Running', 'conditions': [condition('PodScheduled',scheduled)],
        'containerStatuses': [{'name':'main','restartCount':0,'state':{'running':{'startedAt':running.isoformat()}}}]})
    save('Pod', 'pod', 'worker', owner=owner, created=submitted, status={'phase': 'Failed', 'conditions': [condition('PodScheduled',scheduled)],
        'containerStatuses': [{'name':'main','restartCount':1,'state':{'terminated':{'exitCode':137,'reason':'OOMKilled','startedAt':running.isoformat(),'finishedAt':completed.isoformat()}}}]})
    assert client.get(f'/api/v1/workloads/{wid()}/status',headers=admin).json()['data']['status'] != 'Failed'
    save('Job', 'job', 'train', created=submitted, status={'conditions': [condition('Failed',completed)]})
    row = client.get('/api/v1/runs/job',headers=admin).json()['data']
    assert row['status']=='Failed' and row['reason']=='OOMKilled'
    assert row['jct']['formula_version']=='jct.v1' and row['jct']['jct_seconds']==900
    assert [row['jct'][k] for k in ('wait_seconds','init_seconds','run_seconds')] == [120,60,720]
    assert row['retry_count']==1
    with db.transaction() as conn:
        count = conn.scalar(text('SELECT count(*) FROM workload_status_history'))
        project_workloads(conn,'cluster-test',['ns-a'],datetime.now(timezone.utc))
        assert conn.scalar(text('SELECT count(*) FROM workload_status_history')) == count
    history = client.get(f'/api/v1/workloads/{wid()}/status-history',params=window(now),headers=admin).json()
    assert history['data']['transitions'] and history['data']['jct']['jct_seconds']==900
    save('Job','job','train',created=submitted,status={})
    assert client.get('/api/v1/runs/job',headers=admin).json()['data']['status']=='Failed'


@pytest.mark.parametrize('reason', ['OOMKilled','CUDAError','NCCLError','XIDError',None])
def test_terminal_reason_requires_explicit_evidence(workload_api, reason):
    client, admin, _, save, _, now = workload_api
    owner = save('Job','job','train')
    state = {'exitCode':1, 'startedAt':(now-timedelta(minutes=20)).isoformat(), 'finishedAt':(now-timedelta(minutes=5)).isoformat()}
    if reason:
        state['reason']=reason
    save('Pod','pod','worker',owner=owner,status={'phase':'Failed','containerStatuses':[{'name':'main','state':{'terminated':state}}]})
    save('Job','job','train',status={'conditions':[condition('Failed',now-timedelta(minutes=5))]})
    result = client.get('/api/v1/runs/job',headers=admin).json()['data']
    assert result['status']=='Failed' and result['reason']==reason


def test_watch_delete_relist_missing_and_eviction(workload_api):
    client, admin, _, save, db, now = workload_api
    save('Pod','stopped','stop',status={'phase':'Running'})
    save('Pod','stopped','stop',status={'phase':'Running'},deleted=True)
    stopped = client.get('/api/v1/runs/stopped',headers=admin).json()['data']
    assert stopped['status']=='Stopped' and stopped['reason'] is None
    assert stopped['jct']['jct_seconds'] is None and 'DELETION_ACTOR_UNKNOWN' in stopped['reason_codes']
    save('Pod','evicted','evict',status={'phase':'Failed','reason':'Evicted'})
    assert client.get('/api/v1/runs/evicted',headers=admin).json()['data']['status']=='Evicted'
    save('Pod','missing','missing',status={'phase':'Running'})
    ResourceStore(db,'cluster-test').save('pods',[], 'relist', relist=True)
    result=client.get('/api/v1/runs/missing',headers=admin).json()['data']
    assert result['status']!='Stopped' and 'DELETION_UNCONFIRMED' in result['reason_codes']


def test_resourcewait_from_uid_event_then_scheduled(workload_api):
    client, admin, _, save, _, now = workload_api
    owner=save('Job','job','train')
    pod=save('Pod','pod','worker',owner=owner,status={'phase':'Pending'})
    save('Event','wait','wait',regarding=pod,reason='FailedScheduling',type='Warning',eventTime=now.isoformat(),note='0/4 nodes: Insufficient nvidia.com/gpu.')
    result=client.get('/api/v1/runs/job',headers=admin).json()['data']
    assert result['status']=='ResourceWait' and result['reason']=='InsufficientGPU'
    save('Pod','pod','worker',owner=owner,status={'phase':'Pending','conditions':[condition('PodScheduled',datetime.now(timezone.utc))]})
    assert client.get('/api/v1/runs/job',headers=admin).json()['data']['status']=='Scheduled'
    save('Pod','pod-retry','worker-retry',owner=owner,status={'phase':'Running'})
    result=client.get('/api/v1/runs/job',headers=admin).json()['data']
    assert result['retry_count']==1 and result['jct']['retry_count_source']=='container_restarts_and_sequential_job_pod_replacements'


def test_events_cursor_scope_snapshot_filters_and_mutation(workload_api, monkeypatch):
    client, admin, viewer, save, db, now = workload_api
    monkeypatch.setattr(settings,'CURSOR_SECRET','cursor-test-key-with-at-least-32-bytes')
    owner=save('Job','job','train')
    pod=save('Pod','pod','worker',owner=owner,status={'phase':'Running'})
    for i in range(3):
        save('Event',f'e{i}',f'event{i}',regarding=pod,reason='BackOff',type='Warning',eventTime=(now-timedelta(seconds=60-i)).isoformat(),note=f'event {i}')
    # A same-name object in another namespace never joins by its name.
    other=save('Pod','other','worker',namespace='beta',status={'phase':'Running'})
    save('Event','private','private',namespace='beta',regarding=other,reason='Secret',type='Warning',eventTime=now.isoformat(),note='private event')
    url=f'/api/v1/workloads/{wid()}/events'
    params={**window(now),'limit':1,'severity':'warning'}
    first=client.get(url,params=params,headers=viewer)
    assert first.status_code==200,first.text
    first=first.json()
    cursor=first['meta']['next_cursor']
    assert cursor and first['data'][0]['message']=='event 0'
    save('Event','late','late',regarding=pod,reason='BackOff',type='Warning',eventTime=(now-timedelta(seconds=59.5)).isoformat(),note='late insertion')
    ids=[first['data'][0]['event_id']]
    while cursor:
        response=client.get(url,params={'cursor':cursor,'limit':1,'severity':'warning'},headers=viewer)
        assert response.status_code==200,response.text
        body=response.json()
        ids.extend(e['event_id'] for e in body['data'])
        cursor=body['meta']['next_cursor']
    assert len(ids)==len(set(ids))==3
    cursor=first['meta']['next_cursor']
    assert client.get(url,params={'cursor':cursor,'severity':'info'},headers=viewer).status_code==400
    assert client.get(url,params={'cursor':cursor,'severity':'warning'},headers=admin).status_code==400
    assert client.get(url,params={'cursor':cursor[:-4]+'abcd','severity':'warning'},headers=viewer).status_code==400
    payload=json.loads(base64.urlsafe_b64decode(cursor+'='*(-len(cursor)%4))[:-32])
    payload['issued']=int(time.time())-8*86400
    assert client.get(url,params={'cursor':encode(payload),'severity':'warning'},headers=viewer).status_code==410
    assert client.get(url,params={**params,'event_type':'invalid'},headers=viewer).status_code==400
    save('Pod','new-pod','new-worker',owner=owner,status={'phase':'Running'})
    changed=client.get(url,params={'cursor':cursor,'severity':'warning'},headers=viewer)
    assert changed.status_code==409 and changed.json()['code']=='CURSOR_SOURCE_CHANGED'
    with db.transaction() as conn:
        conn.execute(text("UPDATE tenant_bindings SET valid_time=tstzrange(lower(valid_time),now(),'[)') WHERE binding_id='grant'"))
    assert client.get(url,params={'cursor':cursor,'severity':'warning'},headers=viewer).status_code==403


def test_timeline_late_history_and_missing_signals(workload_api, monkeypatch):
    client, admin, _, save, db, now=workload_api
    monkeypatch.setattr(settings,'CURSOR_SECRET','cursor-test-key-with-at-least-32-bytes')
    save('Pod','pod','solo',status={'phase':'Running','containerStatuses':[{'name':'main','state':{'running':{'startedAt':(now-timedelta(minutes=5)).isoformat()}}}]})
    save('Pod','pod','solo',status={'phase':'Pending','conditions':[condition('PodScheduled',now-timedelta(minutes=10))]})
    result=client.get('/api/v1/runs/pod',headers=admin).json()['data']
    assert result['status']=='Running'
    assert 'LATE_ARRIVAL' in result['reason_codes']
    timeline=client.get(f'/api/v1/workloads/{wid("Pod","solo")}/timeline',params=window(now),headers=admin)
    assert timeline.status_code==200,timeline.text
    body=timeline.json()
    # Session transitions now come from the profile session ledger; anomaly remains uninstrumented.
    assert 'ANOMALY_NOT_INSTRUMENTED' in body['quality']['reason_codes'] and 'SESSION_NOT_INSTRUMENTED' not in body['quality']['reason_codes']
    assert all(i['kind']=='status' for i in body['data'])
    times=[i['source_timestamp'] for i in body['data']]
    assert times==sorted(times)
    assert any('LATE_ARRIVAL' in i['payload']['quality']['reason_codes'] for i in body['data'])


def test_first_running_unknown_after_unobserved_restart(workload_api):
    client, admin, _, save, _, now=workload_api
    save('Pod','pod','solo',status={'phase':'Running','containerStatuses':[{'name':'main','restartCount':3,
        'state':{'running':{'startedAt':(now-timedelta(minutes=1)).isoformat()}}}]})
    body=client.get('/api/v1/runs/pod',headers=admin).json()['data']
    assert body['first_running_at'] is None and body['jct']['init_seconds'] is None
    assert 'FIRST_RUNNING_UNVERIFIED' in body['reason_codes']


def test_cursor_excludes_reserved_sequence_that_commits_after_snapshot(workload_api, monkeypatch):
    client, _, viewer, save, db, now=workload_api
    monkeypatch.setattr(settings,'CURSOR_SECRET','cursor-test-key-with-at-least-32-bytes')
    pod=save('Pod','pod','solo',status={'phase':'Running'})
    save('Event','first','first',regarding=pod,reason='BackOff',type='Warning',eventTime=(now-timedelta(seconds=60)).isoformat())
    conn=db.engine.connect()
    pending=conn.begin()
    try:
        conn.execute(text('''INSERT INTO workload_events(event_id,cluster_uid,namespace_uid,source_uid,involved_uid,reason,event_type,
            message,count,resource_version,source_timestamp,observed_at) VALUES ('pending','cluster-test','ns-a','pending','pod',
                'BackOff','Warning','late transaction',1,'1',:stamp,now())'''), {'stamp': now-timedelta(seconds=59)})
        save('Event','last','last',regarding=pod,reason='BackOff',type='Warning',eventTime=(now-timedelta(seconds=58)).isoformat())
        url=f'/api/v1/workloads/{wid("Pod","solo")}/events'
        response=client.get(url,params={**window(now),'limit':1},headers=viewer)
        assert response.status_code==200,response.text
        cursor=response.json()['meta']['next_cursor']
        assert cursor
        pending.commit()
        body=client.get(url,params={'cursor':cursor,'limit':10},headers=viewer).json()
        assert len(body['data'])==1 and body['data'][0]['source_uid']=='last'
        assert client.get(url,params=window(now),headers=viewer).json()['data'][1]['event_id']=='pending'
    finally:
        if pending.is_active:
            pending.rollback()
        conn.close()


def test_initializing_and_service_jct_boundary(workload_api):
    client, admin, _, save, _, now=workload_api
    save('Pod','pod','solo',spec={'nodeName':'worker'},status={'phase':'Running','containerStatuses':[
        {'name':'main','state':{'waiting':{'reason':'ImagePullBackOff'}}}]})
    body=client.get('/api/v1/runs/pod',headers=admin).json()['data']
    assert body['status']=='Initializing' and body['reason']=='ImagePullBackOff'
    owner=save('Deployment','deploy','serve')
    rs=save('ReplicaSet','rs','serve-v1',owner=owner)
    empty=client.get('/api/v1/runs/rs',headers=admin).json()['data']
    assert empty['status'] is None and 'STATUS_UNAVAILABLE' in empty['reason_codes']
    save('Pod','service-pod','replica',owner=rs,status={'phase':'Succeeded'})
    body=client.get('/api/v1/runs/rs',headers=admin).json()['data']
    assert body['jct']['jct_seconds'] is None and 'JCT_NOT_APPLICABLE' in body['jct']['reason_codes']

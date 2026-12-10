import copy
import json
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid5

import httpx
import pytest
from sqlalchemy import text

from app import settings
from app.adapters.kube import NodeCache
from app.adapters.tsdb import QueryResult, TSDB
from app.deps.cursor import encode
from app.main import app
from app.repositories.workloads import NS_GPUORC
from app.services.gpus import GPUService, Snapshot
from app.services import observations
from app.services.quality import QualityCache
from tests.test_workloads import workload_api


@pytest.fixture
def observation_api(workload_api, monkeypatch):
    client, admin, viewer, save, database, now = workload_api
    monkeypatch.setattr(settings,'CURSOR_SECRET','test-query-cursor-'*4)
    monkeypatch.setattr(settings,'PROMETHEUS_CLUSTER_ID','')
    client.portal.call(app.state.quality.stop)
    at=now.timestamp()
    control={'calls':[], 'rows':[], 'age':0, 'fail':False, 'count':2, 'ready':True}
    def respond(request):
        control['calls'].append(request)
        path=request.url.path
        if path.endswith('/ready'):
            return httpx.Response(200 if control['ready'] else 503)
        if control['fail']:
            return httpx.Response(503,json={'error':'private upstream'})
        if path.endswith('/targets'):
            return httpx.Response(200,json={'status':'success','data':{'activeTargets':[{'labels':{'job':'vllm-test'},'health':'up'}]}})
        query=request.url.params.get('query','')
        if query.startswith('count('):
            rows=[{'metric':{},'value':[at,str(control['count'])]}]
        elif '__name__=~"up"' in query:
            rows=[{'metric':{'job':'vllm-test'},'value':[at,'1']}]
        else:
            rows=[]
            for row in control['rows']:
                native=row['metric']['__name__']
                if native not in query:
                    continue
                labels={**row['metric'],'metric_name':native}
                is_time = query.startswith(('label_replace(timestamp(', 'label_replace((timestamp(', 'label_replace(min without (le)'))
                if is_time or 'rate(' in query:
                    labels.pop('__name__',None)
                points=row.get('values',[[at,row.get('value','1')]])
                if is_time:
                    points=[[p[0],str(p[0]-control['age'])] for p in points]
                rows.append({'metric':labels,'values':copy.deepcopy(points)} if path.endswith('/query_range') else {'metric':labels,'value':copy.deepcopy(points[-1])})
        return httpx.Response(200,json={'status':'success','data':{'resultType':'matrix' if path.endswith('/query_range') else 'vector','result':rows}})
    transport=httpx.AsyncClient(base_url='https://test/',transport=httpx.MockTransport(respond))
    tsdb=TSDB(transport)
    app.state.tsdb=tsdb
    service=GPUService(tsdb,NodeCache(None))
    service.cached=Snapshot(observed_at=time.time(),inventory_rows=[{'gpu_uuid':gpu,'capability_profile':'full_gpu','node_name':node}
        for gpu,node in [('GPU-a','node-a'),('GPU-b','node-b')]])
    app.state.gpus=service
    app.state.quality=QualityCache(database,tsdb,transport,transport)
    params={'start':(now-timedelta(minutes=2)).isoformat(),'end':now.isoformat()}
    yield client,admin,viewer,save,database,now,control,params
    client.portal.call(transport.aclose)


def gpu_rows(now):
    return [{'metric':{'__name__':'DCGM_FI_DEV_POWER_USAGE','UUID':gpu,'Hostname':node,'private_label':'never-public'},
             'values':[[now.timestamp()-120,str(value)],[now.timestamp(),str(value+10)]]}
            for gpu,node,value in [('GPU-a','node-a',0),('GPU-b','node-b',50)]]


def test_bulk_gpu_paging_is_immutable_and_scope_bound(observation_api):
    client,admin,_,_,db,now,c,params=observation_api
    c['rows']=gpu_rows(now)
    params.update(standard_name='gpu_power_watts',limit=1)
    first=client.get('/api/v1/observations',params=params,headers=admin)
    assert first.status_code==200,first.text
    body=first.json()
    assert body['meta']['total']==2 and body['data'][0]['metrics'][0]['points'][0][1]==0
    assert 'private_label' not in first.text
    cursor=body['meta']['next_cursor']
    assert cursor and len(c['calls'])==3
    with db.transaction() as conn:
        assert conn.scalar(text('SELECT count(*) FROM query_snapshots'))==1
    c['rows']=[];c['fail']=True
    second=client.get('/api/v1/observations',params={**params,'cursor':cursor},headers=admin)
    assert second.status_code==200,second.text
    assert second.json()['data'][0]['metrics'][0]['value']==60 and len(c['calls'])==3
    assert second.json()['meta']['next_cursor'] is None
    changed=client.get('/api/v1/observations',params={**params,'cursor':cursor,'filters':'{"gpu_uuid":"GPU-a"}'},headers=admin)
    assert changed.status_code==400 and changed.json()['code']=='INVALID_CURSOR'


def test_snapshot_storage_is_capped_per_principal(observation_api,monkeypatch):
    client,admin,_,_,db,now,c,params=observation_api
    c['rows']=gpu_rows(now)
    monkeypatch.setattr(observations,'SNAPSHOTS_PER_PRINCIPAL',2)
    for _ in range(4):
        response=client.get('/api/v1/observations',params={**params,'standard_name':'gpu_power_watts','limit':1},headers=admin)
        assert response.status_code==200,response.text
    with db.transaction() as conn:
        assert conn.scalar(text('SELECT count(*) FROM query_snapshots'))==2
    # Bytes are capped too: a budget that fits one page keeps only the newest snapshot.
    monkeypatch.setattr(observations,'SNAPSHOTS_PER_PRINCIPAL',32)
    with db.transaction() as conn:
        size=conn.scalar(text('SELECT max(byte_size) FROM query_snapshots'))
    monkeypatch.setattr(observations,'SNAPSHOT_BYTES_PER_PRINCIPAL',size+size//2)
    response=client.get('/api/v1/observations',params={**params,'standard_name':'gpu_power_watts','limit':1},headers=admin)
    assert response.status_code==200,response.text
    with db.transaction() as conn:
        assert conn.scalar(text('SELECT count(*) FROM query_snapshots'))==1


def test_filter_escaping_grouping_and_cardinality(observation_api,monkeypatch):
    client,admin,_,_,_,now,c,params=observation_api
    c['rows']=gpu_rows(now)
    for filters in ['{"gpu_uuid":"x","gpu_uuid":"y"}','{"gpu_uuid":["x"]}','{"__name__":"up"}','{"gpu_uuid":null}']:
        assert client.get('/api/v1/observations',params={**params,'filters':filters},headers=admin).status_code==400
    assert c['calls']==[]
    response=client.get('/api/v1/observations',params={**params,'standard_name':'gpu_power_watts','group_by':'cluster_id'},headers=admin)
    assert response.status_code==200 and len(response.json()['data'])==1 and len(response.json()['data'][0]['metrics'])==2
    assert {m['labels']['gpu_uuid'] for m in response.json()['data'][0]['metrics']}=={'GPU-a','GPU-b'}
    c['count']=1000
    monkeypatch.setattr(settings,'TSDB_MAX_POINTS',100)
    c['calls']=[]
    limited=client.get('/api/v1/observations',params={**params,'standard_name':'gpu_power_watts'},headers=admin)
    assert limited.status_code==429 and len(c['calls'])==1


def seed_allocation(save,db,now):
    job=save('Job','job-a','train')
    save('Pod','00000000-0000-0000-0000-00000000000a','worker',owner=job,spec={'containers':[{'name':'main','image':'vllm/vllm-openai:v1'}]},status={'phase':'Running'})
    wid=str(uuid5(NS_GPUORC,'cluster-test/ns-a/Job/train'))
    with db.transaction() as conn:
        conn.execute(text("UPDATE resource_relations SET valid_time=tstzrange(:start,NULL,'[)') WHERE relation_type='run'"),{'start':now-timedelta(minutes=3)})
        conn.execute(text("""INSERT INTO gpu_allocations(cluster_uid,gpu_uuid,pod_uid,namespace_uid,container_name,resource_name,valid_time,source,observed_at,evidence_ref)
            VALUES ('cluster-test','GPU-a','00000000-0000-0000-0000-00000000000a','ns-a','main','nvidia.com/gpu',tstzrange(:start,NULL,'[)'),'podresources',now(),'test://proof')"""),{'start':now-timedelta(minutes=3)})
    return wid


def test_workload_time_attribution_and_shared_gpu_fail_closed(observation_api):
    client,admin,viewer,save,db,now,c,params=observation_api
    wid=seed_allocation(save,db,now)
    c['rows']=gpu_rows(now)
    path='/api/v1/workloads/'+wid+'/gpu-usage'
    params['standard_name']='gpu_power_watts'
    r=client.get(path,params=params,headers=viewer)
    assert r.status_code==200,r.text
    assert len(r.json()['data'])==1 and r.json()['data'][0]['metrics'][0]['value']==10
    c['age']=200
    r=client.get(path,params=params,headers=viewer)
    assert r.status_code==200 and r.json()['data'][0]['metrics'][0]['value'] is None
    c['age']=0
    with db.transaction() as conn:
        conn.execute(text("""INSERT INTO gpu_allocations(cluster_uid,gpu_uuid,partition_id,pod_uid,namespace_uid,container_name,resource_name,valid_time,source,observed_at,evidence_ref)
        VALUES ('cluster-test','GPU-a','1','foreign','ns-b','main','mig',tstzrange(:start,NULL,'[)'),'podresources',now(),'test://other')"""),{'start':now-timedelta(minutes=5)})
    c['calls']=[]
    r=client.get(path,params=params,headers=viewer)
    assert r.status_code==200 and r.json()['data'][0]['metrics'][0]['value'] is None and c['calls']==[]
    assert client.get('/api/v1/observations',params={**params,'domain':'node'},headers=viewer).status_code==400
    assert client.get('/api/v1/observations',params={**params,'domain':'node','standard_name':'node_memory_total_bytes'},headers=viewer).status_code==403
    assert client.get('/api/v1/workloads/foreign/gpu-usage',params=params,headers=viewer).status_code==403


def test_pod_attribution_needs_observed_interval_and_source_time(observation_api):
    client,_,viewer,save,db,now,c,params=observation_api
    wid=seed_allocation(save,db,now)
    c['rows']=[{'metric':{'__name__':'container_memory_working_set_bytes','namespace':ns,'pod':'worker','container':'main','id':'/kubepods/pod00000000-0000-0000-0000-00000000000a/container'},
        'values':[[now.timestamp()-120,'0'],[now.timestamp(),'512']]} for ns in ['alpha','beta']]
    params.update(domain='ai_runtime',standard_name='container_memory_working_set_bytes',workload_id=wid)
    r=client.get('/api/v1/observations',params=params,headers=viewer)
    assert r.status_code==200,r.text
    assert len(r.json()['data'])==1 and r.json()['data'][0]['metrics'][0]['value']==512
    assert r.json()['data'][0]['metrics'][0]['labels']['namespace']=='alpha'
    c['age']=300
    r=client.get('/api/v1/observations',params=params,headers=viewer)
    assert r.status_code==200 and r.json()['data'][0]['metrics'][0]['value'] is None
    assert 'beta' not in r.text


def test_counter_histogram_and_missing_values(observation_api):
    client,admin,_,_,_,now,c,params=observation_api
    c['rows']=[{'metric':{'__name__':'vllm:e2e_request_latency_seconds_bucket','model_name':'qwen-test','namespace':'alpha','pod':'worker'},
        'values':[[now.timestamp()-120,'NaN'],[now.timestamp(),'0.125']]}]
    args={**params,'domain':'ai_runtime','standard_name':'inference_request_latency_seconds','aggregation':'p95'}
    r=client.get('/api/v1/observations',params=args,headers=admin)
    assert r.status_code==200,r.text
    row=r.json()['data'][0]['metrics'][0]
    assert row['value']==0.125 and row['points'][0][1] is None and row['semantic_equivalence']=='approximate_histogram_quantile'
    assert any('histogram_quantile(0.95, rate(' in req.url.params.get('query','') for req in c['calls'])
    assert client.get('/api/v1/observations',params={**args,'aggregation':'mean'},headers=admin).status_code==400
    c['rows']=[{'metric':{'__name__':'vllm:request_success_total','model_name':'a"} or up or {x="b','namespace':'alpha','pod':'worker'},'value':'2'}]
    args.update(standard_name='inference_requests_total',aggregation='rate',filters=json.dumps({'model_name':'a"} or up or {x="b'}))
    r=client.get('/api/v1/observations',params=args,headers=admin)
    assert r.status_code==200,r.text
    assert r.json()['data'][0]['metrics'][0]['unit']=='{request}/s'
    assert 'model_name="a\\"} or up or {x=\\"b"' in c['calls'][-1].url.params['query']


def test_quality_capability_cache_readiness_and_stale(observation_api):
    client,admin,viewer,save,db,now,c,_=observation_api
    seed_allocation(save,db,now)
    save('Node','node-a','node-a',namespace=None)
    save('CustomResourceDefinition','crd','inferenceservices.serving.kserve.io',namespace=None)
    c['rows']=[{'metric':{'__name__':'vllm:request_success_total','job':'vllm-test','namespace':'alpha','pod':'worker'},'value':'0'}]
    assert client.get('/api/v1/data-quality',headers=admin).status_code==503
    client.portal.call(app.state.quality.refresh)
    before=len(c['calls'])
    response=client.get('/api/v1/data-quality?scope=source',headers=admin)
    assert response.status_code==200,response.text
    assert all(r['completeness_ratio'] is None for r in response.json()['data'])
    cap=client.get('/api/v1/ai-platforms/capabilities?platform_type=vllm',headers=admin)
    assert cap.status_code==200,cap.text
    assert cap.json()['data'][0]['verification_level']=='L2_telemetry'
    assert cap.json()['data'][0]['installed_version']=='v1'
    assert client.get('/api/v1/ai-platforms/capabilities?platform_type=vllm',headers={**admin,'If-None-Match':cap.headers['etag']}).status_code==304
    assert client.get('/readyz').status_code==200
    assert client.get('/api/v1/data-quality',headers=viewer).status_code==403
    assert len(c['calls'])==before
    c['age']=300
    client.portal.call(app.state.quality.refresh)
    cap=client.get('/api/v1/ai-platforms/capabilities?platform_type=vllm',headers=admin)
    assert cap.json()['data'][0]['verification_level']=='L1_installed'
    app.state.quality.saved['at']-=121
    assert client.get('/readyz').status_code==503
    stale=client.get('/api/v1/data-quality',headers=admin)
    assert stale.json()['quality']['status']=='stale' and 'QUALITY_CACHE_STALE' in stale.json()['quality']['reason_codes']


def test_node_filters_are_time_joined_and_gpu_moves_do_not_mix_hosts(observation_api):
    client,admin,_,_,_,now,c,params=observation_api
    c['rows']=[{'metric':{'__name__':'node_memory_MemAvailable_bytes','instance':'node:9100','nodename':'node-a','job':'node-exporter'},'value':'1024'}]
    r=client.get('/api/v1/observations',params={**params,'domain':'node','standard_name':'node_memory_available_bytes','filters':'{"node_name":"node-a"}'},headers=admin)
    assert r.status_code==200,r.text
    row=r.json()['data'][0]['metrics'][0]
    assert row['value']==1024 and row['source_collect_interval']==30 and row['labels']['node_name']=='node-a'
    assert 'group_left (nodename)' in c['calls'][-1].url.params['query']
    c['rows']=[{'metric':{'__name__':'DCGM_FI_DEV_POWER_USAGE','UUID':'GPU-a','Hostname':host},'values':[[now.timestamp()-offset,value]]}
               for host,offset,value in [('old-node',120,'900'),('node-a',0,'50')]]
    r=client.get('/api/v1/observations',params={**params,'standard_name':'gpu_power_watts','filters':'{"node_name":"old-node"}'},headers=admin)
    assert r.status_code==200,r.text
    assert len(r.json()['data'])==1 and r.json()['data'][0]['metrics'][0]['points']==[[now.timestamp()-120,900]]


def test_expired_cursor_revocation_and_stale_allocations(observation_api):
    import base64
    client,admin,viewer,save,db,now,c,params=observation_api
    wid=seed_allocation(save,db,now)
    c['rows']=gpu_rows(now)
    params.update(workload_id=wid,standard_name=['gpu_power_watts','gpu_utilization_ratio'],limit=1,dimensions=['node_name'])
    # A second physical device creates two independently paged records.
    with db.transaction() as conn:
        conn.execute(text("""INSERT INTO gpu_allocations(cluster_uid,gpu_uuid,pod_uid,namespace_uid,container_name,resource_name,valid_time,source,observed_at,evidence_ref)
            VALUES ('cluster-test','GPU-b','00000000-0000-0000-0000-00000000000a','ns-a','main','nvidia.com/gpu',tstzrange(:start,NULL,'[)'),'podresources',now(),'test://proof')"""),{'start':now-timedelta(minutes=3)})
    first=client.get('/api/v1/observations',params=params,headers=viewer)
    assert first.status_code==200,first.text
    cursor=first.json()['meta']['next_cursor']
    assert cursor
    decoded=base64.urlsafe_b64decode(cursor+'='*(-len(cursor)%4))[:-32]
    state=json.loads(decoded);state['issued']-=8*86400
    expired=client.get('/api/v1/observations',params={**params,'cursor':encode(state)},headers=viewer)
    assert expired.status_code==410 and expired.json()['code']=='CURSOR_EXPIRED'
    with db.transaction() as conn:
        conn.execute(text("UPDATE gpu_allocations SET observed_at=now()-interval '1 day'"))
    c['calls']=[]
    changed=client.get('/api/v1/observations',params={**params,'cursor':cursor},headers=viewer)
    assert changed.status_code==409 and changed.json()['code']=='CURSOR_SOURCE_CHANGED'
    fresh=client.get('/api/v1/observations',params=params,headers=viewer)
    assert fresh.status_code==200 and c['calls']==[]
    assert all(m['value'] is None for r in fresh.json()['data'] for m in r['metrics'])
    with db.transaction() as conn:
        conn.execute(text("UPDATE tenant_bindings SET valid_time=tstzrange(lower(valid_time),now(),'[)')"))
    denied=client.get('/api/v1/observations',params={**params,'cursor':cursor},headers=viewer)
    assert denied.status_code==403 and denied.json()['code']=='TENANT_BINDING_MISSING'


def test_quality_workload_scope_and_product_absence(observation_api):
    client,admin,viewer,save,db,now,c,_=observation_api
    wid=seed_allocation(save,db,now)
    save('Node','node-a','node-a',namespace=None)
    save('CustomResourceDefinition','crd','inferenceservices.serving.kserve.io',namespace=None)
    client.portal.call(app.state.quality.refresh)
    c['calls']=[]
    r=client.get('/api/v1/data-quality',params={'scope':'workload','workload_id':wid},headers=viewer)
    assert r.status_code==200,r.text
    assert all(row['resource']['namespace_uid']=='ns-a' and row['identity_status']=='DERIVED' for row in r.json()['data'])
    assert 'ALLOCATION_COVERAGE_UNVERIFIED' in r.json()['quality']['reason_codes']
    assert client.get('/api/v1/data-quality?scope=node&node_name=node-a',headers=admin).status_code==200
    assert client.get('/api/v1/data-quality?scope=node&node_name=node-a',headers=viewer).status_code==403
    product=client.get('/api/v1/data-quality?product=PerformanceProfile',headers=admin)
    assert product.status_code==200 and all(row['availability']=='absent' for row in product.json()['data'])
    assert 'PRODUCT_NOT_MATERIALIZED' in product.json()['quality']['reason_codes']
    assert c['calls']==[]
    absent=client.get('/api/v1/data-quality?source=triton',headers=admin).json()['data'][0]
    assert absent['missing_reason']=='not_instrumented' and absent['reason_codes']==['NOT_INSTRUMENTED']
    c['rows']=[{'metric':{'__name__':'DCGM_FI_DEV_POWER_USAGE','UUID':'GPU-a','GPU_I_ID':'1'},'value':'50'}]
    client.portal.call(app.state.quality.refresh)
    assert client.get('/api/v1/data-quality?scope=gpu&gpu_uuid=GPU-a',headers=viewer).status_code==403


def test_same_name_foreign_pod_uid_and_unbound_runtime_are_not_attributed(observation_api):
    client,_,viewer,save,db,now,c,params=observation_api
    wid=seed_allocation(save,db,now)
    c['rows']=[{'metric':{'__name__':'container_memory_working_set_bytes','namespace':'alpha','pod':'worker','container':'main',
        'id':'/kubepods.slice/kubepods-pod00000000_0000_0000_0000_00000000000b.slice/container.scope'},'value':'999999'}]
    params.update(workload_id=wid,domain='ai_runtime',standard_name='container_memory_working_set_bytes')
    response=client.get('/api/v1/observations',params=params,headers=viewer)
    assert response.status_code==200 and response.json()['data'][0]['metrics'][0]['value'] is None
    assert '999999' not in response.text
    c['calls']=[]
    params['standard_name']='inference_requests_running'
    response=client.get('/api/v1/observations',params=params,headers=viewer)
    assert response.status_code==200 and 'METRIC_IDENTITY_UNVERIFIED' in response.json()['quality']['reason_codes'] and c['calls']==[]


def test_loki_gateway_readiness_fallback_is_a_bounded_read():
    import asyncio
    calls=[]
    def respond(request):
        calls.append(request)
        if request.url.path=='/ready':
            return httpx.Response(404)
        assert request.url.path=='/loki/api/v1/query_range' and request.url.params['limit']=='1'
        assert int(request.url.params['end'])-int(request.url.params['start'])==1_000_000_000
        return httpx.Response(200,json={'status':'success','data':{'resultType':'streams','result':[]}})
    async def check():
        async with httpx.AsyncClient(base_url='https://gateway/',transport=httpx.MockTransport(respond)) as client:
            result=await QualityCache(None,None,client,client).ready(client,'loki')
            assert result=={'available':True,'method':'read_query_probe','reasons':['READINESS_ENDPOINT_NOT_EXPOSED']}
    asyncio.run(check())
    assert len(calls)==2


def test_network_rtt_resolves_probe_target_to_node(observation_api):
    client,admin,viewer,_,_,now,c,params=observation_api
    c['rows']=[{'metric':{'__name__':'probe_icmp_duration_seconds','src_node':'node-a','node':'node-b','instance':'10.0.0.2','job':'gpuorc-rtt','phase':'rtt'},'value':'0.0004'}]
    r=client.get('/api/v1/observations',params={**params,'domain':'network','standard_name':'node_network_rtt_seconds','filters':'{"target_node":"node-b"}'},headers=admin)
    assert r.status_code==200,r.text
    record=r.json()['data'][0]
    assert record['resource']=={'cluster_id':'cluster-test','source_node':'node-a','target_node':'node-b'}
    assert record['metrics'][0]['value']==0.0004 and record['metrics'][0]['unit']=='s' and record['metrics'][0]['entity_scope']=='node_pair'
    query=c['calls'][-1].url.params['query']
    assert 'group_left (node)' in query and 'job="gpuorc-rtt"' in query and 'phase="rtt"' in query
    assert client.get('/api/v1/observations',params={**params,'domain':'network','filters':'{"target_node":"node-c"}'},headers=admin).json()['data']==[]
    assert client.get('/api/v1/observations',params={**params,'domain':'network'},headers=viewer).status_code==403

from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from app import settings
from app.main import app
from tests.test_gpus import gpu_api
from tests.test_smoke import bearer, login


@pytest.fixture
def tenant_api(gpu_api, database):
    client, admin, control, service = gpu_api
    app.state.database = database
    with database.transaction() as connection:
        connection.execute(text("INSERT INTO clusters(cluster_uid,name) VALUES ('cluster-test','test')"))
        connection.execute(text('''INSERT INTO tenant_bindings
            (binding_id,cluster_uid,issuer,principal_sub,tenant_id,namespace_uid,valid_time,source)
            VALUES ('grant','cluster-test',:issuer,'viewer','tenant-a','ns-a',tstzrange(now()-interval '2 hours',NULL,'[)'),'test')
        '''), {'issuer': settings.DEV_ISSUER})
        for source, uid, namespace in [('namespaces', 'ns-a', None), ('pods', 'pod-a', 'same-name')]:
            connection.execute(text('''INSERT INTO resource_objects
                (cluster_uid,resource,uid,api_version,kind,name,namespace,namespace_uid,resource_version,data,observed_at)
                VALUES ('cluster-test',:resource,:uid,'v1',:kind,:name,:namespace,'ns-a','1','{}',now())
            '''), {'resource': source, 'uid': uid, 'kind': 'Pod' if namespace else 'Namespace',
                   'name': 'pod-a' if namespace else 'same-name', 'namespace': namespace})
            connection.execute(text('''INSERT INTO source_checkpoints
                (cluster_uid,source,observed_at,last_success_at,available,synced)
                VALUES ('cluster-test',:source,now(),now(),true,true)'''), {'source': source})
        connection.execute(text('''INSERT INTO gpu_allocations
            (cluster_uid,gpu_uuid,pod_uid,namespace_uid,container_name,resource_name,valid_time,source,observed_at,evidence_ref)
            VALUES ('cluster-test','GPU-a','pod-a','ns-a','main','nvidia.com/gpu',
                tstzrange(now()-interval '2 hours',NULL,'[)'),'podresources',now(),'test://allocation')'''))
    yield client, bearer(login('viewer', 'viewer')), admin, control, service, database


def test_scope_filters_shared_snapshot_nodes_summary_and_topology(tenant_api):
    client, auth, admin, control, service, _ = tenant_api
    body = client.get('/api/v1/gpus?include=metrics', headers=auth).json()
    assert body['meta']['scope'] == {'kind': 'tenant', 'cluster_uid': 'cluster-test',
                                     'tenant_ids': ['tenant-a'], 'namespace_uids': ['ns-a']}
    assert [row['gpu_uuid'] for row in body['data']] == ['GPU-a']
    assert next(m for m in body['data'][0]['metrics'] if m['standard_name'] == 'gpu_utilization_ratio')['value'] == 0
    nodes = client.get('/api/v1/nodes', headers=auth).json()['data']
    assert [n['node_name'] for n in nodes] == ['node-a']
    assert nodes[0]['capacity'] == nodes[0]['allocatable'] == {}
    summary = client.get('/api/v1/clusters/test/gpu-summary', headers=auth).json()['data']
    assert summary['total_gpus'] == 1
    topology = client.get('/api/v1/clusters/test/topology', headers=auth).json()['data']
    assert {row['id'] for row in topology['nodes']} == {'node:node-a', 'GPU-a'}
    for path in ('gpus/GPU-b', 'gpus/MIG-one', 'gpus/unknown', 'clusters/test/nodes/node-b', 'clusters/test/nodes/node-b/gpus'):
        assert client.get('/api/v1/' + path, headers=auth).status_code == 403
    assert client.get('/api/v1/gpus/GPU-a', headers=auth).json()['data']['anomalies'] == []
    assert len(client.get('/api/v1/gpus', headers=admin).json()['data']) == 3
    assert len(service.cached.inventory_rows) == 3 and len(control['calls']) == 4


def test_tenant_node_records_hide_host_fingerprint(tenant_api):
    client, auth, admin, control, service, _ = tenant_api
    control['ksm_rows'] = [{'metric': {'__name__': 'kube_node_info', 'node': 'node-a', 'system_uuid': 'hardware-a', 'kernel_version': 'test-kernel',
                                       'kubelet_version': 'v1.35.5', 'os_image': 'TestOS', 'container_runtime_version': 'containerd://test'},
                            'value': [control['now'], '1']}]
    hidden = ('os_image', 'kernel_version', 'container_runtime_version', 'kubelet_version', 'system_uuid')
    for node in (client.get('/api/v1/nodes', headers=auth).json()['data'][0],
                 client.get('/api/v1/clusters/test/nodes/node-a', headers=auth).json()['data']):
        assert node['node_name'] == 'node-a'
        assert all(node[key] is None and node['field_quality'][key]['missing_reason'] == 'disabled_by_policy' for key in hidden)
    full = client.get('/api/v1/clusters/test/nodes/node-a', headers=admin).json()['data']
    assert full['system_uuid'] == 'hardware-a' and full['kernel_version'] == 'test-kernel'


@pytest.mark.parametrize('update', [
    "UPDATE tenant_bindings SET issuer='another-issuer'",
    "UPDATE tenant_bindings SET principal_sub='another-subject'",
    "UPDATE tenant_bindings SET valid_time=tstzrange(now()-interval '2 hours',now()-interval '1 hour','[)')",
    "UPDATE tenant_bindings SET access_scopes=ARRAY['obs.events.pull']",
])
def test_binding_revocation_and_exact_identity_precede_sources(tenant_api, update):
    client, auth, _, control, _, database = tenant_api
    with database.transaction() as connection:
        connection.execute(text(update))
    response = client.get('/api/v1/gpus', headers=auth)
    assert response.status_code == 403 and response.json()['code'] == 'TENANT_BINDING_MISSING'
    assert control['calls'] == []


@pytest.mark.parametrize('update', [
    "UPDATE resource_objects SET deleted_at=now() WHERE resource='pods'",
    "UPDATE resource_objects SET uid='ns-recreated',namespace_uid='ns-recreated' WHERE resource='namespaces'",
    "UPDATE source_checkpoints SET observed_at=now()-interval '121 seconds'",
    "UPDATE source_checkpoints SET available=false WHERE source='pods'",
    "UPDATE gpu_allocations SET observed_at=now()-interval '121 seconds'",
    "UPDATE gpu_allocations SET partition_id='1',mig_uuid='MIG-one'",
    "UPDATE gpu_allocations SET namespace_uid='another-namespace'",
])
def test_uid_freshness_and_partition_fail_closed(tenant_api, update):
    client, auth, _, control, _, database = tenant_api
    with database.transaction() as connection:
        connection.execute(text(update))
    response = client.get('/api/v1/gpus', headers=auth)
    assert response.status_code == 200 and response.json()['data'] == []
    assert control['calls'] == []


def test_historical_bounds_and_source_time_block_previous_tenant(tenant_api):
    client, auth, _, control, service, database = tenant_api
    now = datetime.now(timezone.utc)
    def metrics(start):
        return client.get('/api/v1/gpus/GPU-a/metrics', params={'start': start.isoformat(),
            'end': now.isoformat(), 'standard_name': 'gpu_utilization_ratio'}, headers=auth)
    assert metrics(now - timedelta(hours=3)).status_code == 403
    assert control['calls'] == []
    valid = metrics(now - timedelta(hours=1))
    assert valid.status_code == 200 and valid.json()['data'][0]['value'] == 0
    with database.transaction() as connection:
        connection.execute(text("UPDATE gpu_allocations SET valid_time=tstzrange(now()-interval '30 seconds',NULL,'[)')"))
    control['sample_age'] = 60
    service.cached = None
    assert client.get('/api/v1/gpus?include=metrics', headers=auth).json()['data'] == []
    calls = len(control['calls'])
    rate = client.get('/api/v1/gpus/GPU-a/metrics', params={'start': (now-timedelta(seconds=10)).isoformat(),
        'end': now.isoformat(), 'standard_name': 'gpu_ecc_sbe_volatile_total', 'aggregation': 'rate'}, headers=auth)
    assert rate.status_code == 403 and len(control['calls']) == calls


def test_overlapping_partition_prevents_physical_access(tenant_api):
    client, auth, _, control, _, database = tenant_api
    with database.transaction() as connection:
        connection.execute(text('''INSERT INTO gpu_allocations
            (cluster_uid,gpu_uuid,partition_id,pod_uid,namespace_uid,container_name,resource_name,valid_time,source,observed_at,evidence_ref)
            VALUES ('cluster-test','GPU-a','2','other-pod','other-namespace','main','nvidia.com/mig',
                tstzrange(now()-interval '1 hour',NULL,'[)'),'podresources',now(),'test://other')'''))
    assert client.get('/api/v1/gpus', headers=auth).json()['data'] == []
    assert control['calls'] == []

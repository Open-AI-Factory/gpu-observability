import time
from datetime import timedelta
from uuid import uuid5

import httpx
import pytest
from sqlalchemy import text

from app import settings
from app.adapters.kube import NodeCache
from app.adapters.tsdb import TSDB
from app.main import app
from app.repositories.workloads import NS_GPUORC
from app.services.allocations import AllocationCollector, decorations
from app.services.gpus import GPUService
from tests.test_workloads import workload_api, window


@pytest.fixture
def allocation_api(workload_api, monkeypatch):
    client, admin, viewer, save, database, now = workload_api
    monkeypatch.setattr(settings, 'PROMETHEUS_CLUSTER_ID', '')
    at = time.time()
    control = {'decorations': [], 'calls': []}

    def respond(request):
        query = request.url.params.get('query', '')
        control['calls'].append(query)
        if request.url.path.endswith('/alerts'):
            return httpx.Response(200, json={'status': 'success', 'data': {'alerts': []}})
        if query.startswith('max by (UUID'):
            rows = [{'metric': labels, 'value': [at, str(at - 5)]} for labels in control['decorations']]
        elif 'DCGM_FI_' in query and not query.startswith('label_replace(timestamp('):
            rows = [{'metric': {'__name__': name, 'metric_name': name, 'UUID': gpu, 'Hostname': 'node-a', 'modelName': 'A30'}, 'value': [at, value]}
                    for gpu in ('GPU-a', 'GPU-b') for name, value in (('DCGM_FI_DEV_FB_TOTAL', '24576'), ('DCGM_FI_DEV_FB_USED', '10'),
                                                                     ('DCGM_FI_DEV_PCIE_LINK_WIDTH', '8' if gpu == 'GPU-a' else '16'),
                                                                     ('DCGM_FI_DEV_PCIE_MAX_LINK_WIDTH', '16'))]
        elif query.startswith('label_replace(timestamp('):
            rows = [{'metric': {'metric_name': name, 'UUID': gpu, 'Hostname': 'node-a', 'modelName': 'A30'}, 'value': [at, str(at)]}
                    for gpu in ('GPU-a', 'GPU-b') for name in ('DCGM_FI_DEV_FB_TOTAL', 'DCGM_FI_DEV_FB_USED', 'DCGM_FI_DEV_PCIE_LINK_WIDTH', 'DCGM_FI_DEV_PCIE_MAX_LINK_WIDTH')]
        else:
            rows = []
        return httpx.Response(200, json={'status': 'success', 'data': {'resultType': 'vector', 'result': rows}})

    transport = httpx.AsyncClient(base_url='https://tsdb.test/', transport=httpx.MockTransport(respond))
    tsdb = TSDB(transport)
    app.state.gpus = GPUService(tsdb, NodeCache(None))
    collector = AllocationCollector(database, tsdb)
    job = save('Job', 'job-train', 'train')
    save('Pod', 'pod-train', 'train-0', owner=job, spec={'nodeName': 'node-a', 'containers': [{'name': 'main', 'image': 'train:v1'}]}, status={'phase': 'Running'})
    yield client, admin, viewer, save, database, now, control, collector
    client.portal.call(transport.aclose)


def decoration(gpu='GPU-a', pod='train-0', namespace='alpha', node='node-a', **extra):
    return {'UUID': gpu, 'Hostname': node, 'exported_namespace': namespace, 'exported_pod': pod, 'exported_container': 'main', **extra}


def test_decorations_keep_latest_fresh_claim_and_drop_conflicts():
    now = time.time()
    rows = [{'metric': decoration(), 'value': [now, str(now - 10)]}, {'metric': decoration(), 'value': [now, str(now - 5)]},
            {'metric': decoration('GPU-b'), 'value': [now, str(now - 5)]}, {'metric': decoration('GPU-b', 'other'), 'value': [now, str(now - 4)]},
            {'metric': decoration('GPU-c'), 'value': [now, str(now - 600)]}, {'metric': decoration('MIG-x'), 'value': [now, str(now)]}]
    found, conflicts = decorations(rows, now)
    assert list(found) == [('GPU-a', '')] and found[('GPU-a', '')]['stamp'] == now - 5 and conflicts == 1


def test_sync_opens_heartbeats_and_closes_intervals(allocation_api):
    client, admin, viewer, save, database, now, control, collector = allocation_api
    control['decorations'] = [decoration(), decoration('GPU-b', 'ghost')]
    result = client.portal.call(collector.run_once)
    assert result == {'observed': 2, 'opened': 1, 'closed': 0, 'unresolved': 1, 'conflicts': 0}
    assert client.portal.call(collector.run_once)['opened'] == 0
    with database.transaction() as connection:
        rows = connection.execute(text("SELECT gpu_uuid,pod_uid,source,upper_inf(valid_time) AS open FROM gpu_allocations")).mappings().all()
        reason = connection.scalar(text("SELECT reason_code FROM source_checkpoints WHERE source='gpu_allocations'"))
    assert [dict(r) for r in rows] == [{'gpu_uuid': 'GPU-a', 'pod_uid': 'pod-train', 'source': 'dcgm_podresources', 'open': True}]
    assert reason == 'POD_UNRESOLVED'
    summary = client.get('/api/v1/clusters/test/gpu-summary', headers=admin).json()
    assert summary['data']['allocated_gpus'] == 1 and summary['data']['available_gpus'] == 1
    assert 'ALLOCATION_IDENTITY_DERIVED' in summary['quality']['reason_codes']
    gpus = {row['gpu_uuid']: row for row in client.get('/api/v1/gpus', headers=admin).json()['data']}
    assert gpus['GPU-a']['allocation']['state'] == 'allocated' and gpus['GPU-a']['allocation']['current'][0]['identity_status'] == 'DERIVED'
    assert gpus['GPU-a']['allocation']['current'][0]['workload_id'] == str(uuid5(NS_GPUORC, 'cluster-test/ns-a/Job/train'))
    assert gpus['GPU-b']['allocation']['state'] == 'unallocated'
    assert gpus['GPU-a']['memory_total_bytes'] == 24576 * 1048576
    assert gpus['GPU-a']['pcie_link']['width_below_max'] is True and gpus['GPU-b']['pcie_link']['width_below_max'] is False
    allocated = client.get('/api/v1/gpus', params={'allocated': 'true'}, headers=admin).json()['data']
    assert [row['gpu_uuid'] for row in allocated] == ['GPU-a']
    history = client.get('/api/v1/gpus/GPU-a/allocations', params=window(now), headers=admin).json()
    assert history['meta']['total'] == 1 and history['data'][0]['pod_name'] == 'train-0'
    # Release: the decoration disappears and the interval closes at its last confirmation.
    control['decorations'] = []
    assert client.portal.call(collector.run_once)['closed'] == 1
    assert client.get('/api/v1/clusters/test/gpu-summary', headers=admin).json()['data']['allocated_gpus'] == 0
    assert client.get('/api/v1/gpus/GPU-a/allocations', params=window(now), headers=admin).json()['data'][0]['valid_to'] is not None


def test_derived_allocations_never_authorize_tenants(allocation_api):
    client, admin, viewer, save, database, now, control, collector = allocation_api
    control['decorations'] = [decoration()]
    client.portal.call(collector.run_once)
    wid = str(uuid5(NS_GPUORC, 'cluster-test/ns-a/Job/train'))
    assert client.get(f'/api/v1/workloads/{wid}', headers=admin).json()['data']['allocations']
    assert client.get(f'/api/v1/workloads/{wid}', headers=viewer).json()['data']['allocations'] == []
    assert client.get('/api/v1/gpus/GPU-a/allocations', headers=viewer).status_code == 403
    assert client.get('/api/v1/gpus/GPU-a/instances', headers=admin).json()['data'] == []
    assert client.get('/api/v1/gpus/GPU-a/instances', headers=viewer).status_code == 403


def test_source_failure_keeps_open_intervals(allocation_api, monkeypatch):
    client, admin, viewer, save, database, now, control, collector = allocation_api
    control['decorations'] = [decoration()]
    client.portal.call(collector.run_once)

    class Unavailable:
        async def query(self, *args, **kwargs):
            from app.schemas.errors import ApiError
            raise ApiError(503, 'BACKEND_UNAVAILABLE', 'down')

    monkeypatch.setattr(collector, 'tsdb', Unavailable())
    assert client.portal.call(collector.run_once) is None
    with database.transaction() as connection:
        assert connection.scalar(text('SELECT count(*) FROM gpu_allocations WHERE upper_inf(valid_time)')) == 1
        assert connection.scalar(text("SELECT available FROM source_checkpoints WHERE source='gpu_allocations'")) is False
    summary = client.get('/api/v1/clusters/test/gpu-summary', headers=admin).json()['data']
    assert summary['allocated_gpus'] == 1  # still confirmed within the 120 s freshness window

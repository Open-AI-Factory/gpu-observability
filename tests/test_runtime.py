import time
from datetime import timedelta
from uuid import uuid5

import httpx
import pytest

from app import settings
from app.adapters.tsdb import TSDB
from app.main import app
from app.repositories.workloads import NS_GPUORC
from tests.test_workloads import workload_api


def test_ai_runtime_context_and_training_progress(workload_api):
    client, admin, viewer, save, database, now = workload_api
    service = save('Deployment', 'dep', 'llm')
    replicas = save('ReplicaSet', 'rs-1', 'llm-1', owner=service)
    save('Pod', 'pod-llm', 'llm-1-x', owner=replicas, spec={'nodeName': 'node-a', 'containers': [{'name': 'engine', 'image': 'vllm/vllm-openai:v0.10.0'}]},
         status={'phase': 'Running', 'containerStatuses': [{'name': 'engine', 'containerID': 'containerd://abc', 'state': {'running': {}}}]})
    wid = str(uuid5(NS_GPUORC, 'cluster-test/ns-a/Deployment/llm'))
    body = client.get(f'/api/v1/workloads/{wid}/ai-runtime', headers=viewer)
    assert body.status_code == 200, body.text
    data = body.json()['data']
    assert data['platform_type'] == 'vllm' and data['platform_source'] == 'image' and data['runtime_engines'] == ['vllm']
    assert data['revision'] == {'uid': 'rs-1', 'kind': 'ReplicaSet', 'name': 'llm-1'} and data['replicas'][0]['containers'][0]['container_id'] == 'containerd://abc'
    assert data['model_id'] is None and data['verification_level'] == 'L1_installed'
    assert {'AI_RUNTIME_LEDGER_NOT_MATERIALIZED', 'MODEL_ID_NOT_INSTRUMENTED'} <= set(body.json()['quality']['reason_codes'])
    assert client.get(f'/api/v1/workloads/{wid}/ai-runtime', params={'as_of': (now - timedelta(days=1)).isoformat()}, headers=viewer).status_code == 409
    progress = client.get(f'/api/v1/training/jobs/{wid}/progress', headers=viewer).json()
    assert progress['quality']['status'] == 'not_instrumented' and progress['data']['progress_ratio'] is None
    assert progress['quality']['reason_codes'] == ['SDK_ADAPTER_NOT_INSTRUMENTED']
    assert client.get('/api/v1/training/jobs/missing/progress', headers=admin).status_code == 404


@pytest.fixture
def saturation_api(workload_api, monkeypatch):
    client, admin, viewer, save, database, now = workload_api
    monkeypatch.setattr(settings, 'PROMETHEUS_CLUSTER_ID', '')
    at = time.time()
    calls = []
    terms = {'replicas': '2', 'generation': '120.5', 'prompt': '40', 'requests': '3', 'preemptions': '0',
             'ttft_p50': '0.1', 'ttft_p95': '0.4', 'tpot_p50': '0.02', 'tpot_p95': '0.05', 'itl_p50': '0.02', 'itl_p95': '0.06', 'e2e_p50': '1', 'e2e_p95': 'NaN'}

    def respond(request):
        query = request.url.params['query']
        calls.append(query)
        if request.url.path.endswith('/query_range'):
            start = float(request.url.params['start'])
            values = {'num_requests_running': ['2', '4'], 'kv_cache_usage_perc': ['0.5', '0.25'], 'num_requests_waiting"': ['0', '1']}
            series = next((points for key, points in values.items() if key in query), None)
            if 'waiting_by_reason' in query:
                rows = [{'metric': {'reason': 'capacity'}, 'values': [[start, '0'], [start + 15, '2']]}]
            else:
                rows = [{'metric': {}, 'values': [[start + 15 * i, v] for i, v in enumerate(series)]}] if series else []
            return httpx.Response(200, json={'status': 'success', 'data': {'resultType': 'matrix', 'result': rows}})
        rows = [{'metric': {'gpuorc_term': key}, 'value': [at, value]} for key, value in terms.items()]
        return httpx.Response(200, json={'status': 'success', 'data': {'resultType': 'vector', 'result': rows}})

    transport = httpx.AsyncClient(base_url='https://tsdb.test/', transport=httpx.MockTransport(respond))
    app.state.tsdb = TSDB(transport)
    yield client, admin, viewer, calls
    client.portal.call(transport.aclose)


def test_inference_saturation_aggregates_vllm_window(saturation_api):
    client, admin, viewer, calls = saturation_api
    response = client.get('/api/v1/inference/models/saturation', params={'model_name': 'Qwen/Qwen2.5-0.5B', 'profile_version': 'p1'}, headers=admin)
    assert response.status_code == 200, response.text
    data = response.json()['data']
    assert data['replicas'] == 2 and data['running'] == {'mean': 3.0, 'max': 4.0, 'p95': 4.0, 'sample_count': 2}
    assert data['kv_cache_usage_ratio']['max'] == 0.5 and data['waiting_by_reason']['capacity']['max'] == 2
    assert data['latency_seconds']['ttft'] == {'p50': 0.1, 'p95': 0.4} and data['latency_seconds']['e2e']['p95'] is None
    assert data['throughput_tokens_per_second'] == {'generation': 120.5, 'prompt': 40.0} and data['concurrency_levels'] == []
    reasons = set(response.json()['quality']['reason_codes'])
    assert {'METRIC_IDENTITY_UNVERIFIED', 'GAUGE_SAMPLING_LIMITED', 'INSUFFICIENT_SAMPLES', 'PROFILE_VERSION_NOT_MATERIALIZED'} <= reasons
    assert all('model_name="Qwen/Qwen2.5-0.5B"' in query for query in calls)
    assert client.get('/api/v1/inference/models/saturation', params={'model_name': 'x'}, headers=viewer).json()['code'] == 'TENANT_ACCESS_DENIED'

"""AI runtime context and inference saturation reads (routing spec §4.4 ai-runtime, §4.7)."""

import asyncio
import math
import re

from app.adapters.tsdb import selector
from app.schemas.errors import ApiError
from app.services.gpus import cluster_labels
from app.services.quality import PLATFORMS

# Owner API group/kind -> platform. Declared gpuorc.io/platform-type wins.
OWNER_PLATFORMS = {
    ('serving.kserve.io', 'InferenceService'): 'kserve', ('serving.knative.dev', 'Service'): 'knative',
    ('serving.knative.dev', 'Configuration'): 'knative', ('serving.knative.dev', 'Revision'): 'knative',
    ('ray.io', 'RayCluster'): 'ray', ('ray.io', 'RayJob'): 'ray', ('kubeflow.org', 'PyTorchJob'): 'kubeflow',
    ('kubeflow.org', 'TFJob'): 'kubeflow', ('kubeflow.org', 'Notebook'): 'kubeflow', ('kubeflow.org', 'Trial'): 'katib',
    ('trainer.kubeflow.org', 'TrainJob'): 'kubeflow', ('batch.volcano.sh', 'Job'): 'volcano',
    ('scheduling.volcano.sh', 'PodGroup'): 'volcano', ('kubevirt.io', 'VirtualMachine'): 'kubevirt',
}
LATENCY = {'ttft': 'vllm:time_to_first_token_seconds_bucket', 'tpot': 'vllm:request_time_per_output_token_seconds_bucket',
           'itl': 'vllm:inter_token_latency_seconds_bucket', 'e2e': 'vllm:e2e_request_latency_seconds_bucket'}
VLLM_INTERVAL = 15


def ai_runtime(workload: dict, run: dict | None, allocations: list[dict]) -> tuple[dict, list[str]]:
    owner = workload['data']['owner']
    group = owner['api_version'].split('/')[0] if '/' in owner['api_version'] else ''
    declared = workload['platform_type']
    platform, origin = (declared, 'declared') if declared else (OWNER_PLATFORMS.get((group, owner['kind'])), 'owner_kind')
    pods = run['data'].get('pods', []) if run else []
    images = [c.get('image') or '' for pod in pods for c in pod['containers']]
    engines = sorted(name for name, (_, image, _) in PLATFORMS.items() if any(re.search(image, value, re.I) for value in images))
    if not platform and engines:
        platform, origin = engines[0], 'image'
    revision = None
    if run:
        generation = run['data'].get('generation_uid')
        revision = next(({'uid': o['uid'], 'kind': o['kind'], 'name': o['name']} for o in run['data'].get('owner_chain', []) if o['uid'] == generation), None)
    reasons = ['AI_RUNTIME_LEDGER_NOT_MATERIALIZED', 'MODEL_ID_NOT_INSTRUMENTED']
    if not platform:
        reasons.append('PLATFORM_NOT_DETECTED')
    data = {
        'workload_id': workload['workload_id'], 'run_id': run['run_id'] if run else None, 'cluster_uid': workload['cluster_uid'],
        'namespace': workload['namespace'], 'platform_type': platform, 'platform_source': origin if platform else None,
        'runtime_engines': engines, 'owner': owner, 'revision': revision,
        'replicas': [{'pod_uid': p['pod_uid'], 'name': p['name'], 'node_name': p['node_name'], 'phase': p['phase'], 'deleted_at': p['deleted_at'],
                      'containers': [{'name': c['name'], 'image': c.get('image'), 'container_id': c.get('container_id')} for c in p['containers']]}
                     for p in pods],
        'model_id': None, 'gpu_allocations': allocations,
        'valid_from': run['submitted_at'] if run else workload['submitted_at'], 'valid_to': run['completed_at'] if run else None,
        'identity_status': 'EXACT' if workload['identity_source'] == 'issued' else 'DERIVED',
        'verification_level': 'L1_installed' if platform else 'L0_contract',
        'field_quality': {'model_id': {'availability': 'absent', 'missing_reason': 'not_instrumented'},
                          'gpu_allocations': {'availability': 'degraded' if allocations else 'absent', 'missing_reason': None if allocations else 'not_instrumented'}},
    }
    return data, reasons


def stats(points: list) -> dict:
    values = []
    for _, raw in points:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if math.isfinite(value) and value >= 0:
            values.append(value)
    if not values:
        return {'mean': None, 'max': None, 'p95': None, 'sample_count': 0}
    ordered = sorted(values)
    return {'mean': sum(values) / len(values), 'max': ordered[-1], 'p95': ordered[min(len(ordered) - 1, math.ceil(0.95 * len(ordered)) - 1)],
            'sample_count': len(values)}


def number(raw) -> float | None:
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) and value >= 0 else None


async def saturation(tsdb, model_name: str, window) -> tuple[dict, set[str]]:
    start, end = window.start.timestamp(), window.end.timestamp()
    span = max(VLLM_INTERVAL, int(end - start))
    step = max(VLLM_INTERVAL, math.ceil(span / 240))
    labels = {**cluster_labels(), 'model_name': model_name}

    def raw(name):
        return selector([name], labels)

    gauges = {'running': f'sum({raw("vllm:num_requests_running")})', 'waiting': f'sum({raw("vllm:num_requests_waiting")})',
              'kv_cache_usage_ratio': f'max({raw("vllm:kv_cache_usage_perc")})',
              'waiting_by_reason': f'sum by (reason) ({raw("vllm:num_requests_waiting_by_reason")})'}
    terms = {'replicas': f'count({raw("vllm:num_requests_running")})',
             'generation': f'sum(increase({raw("vllm:generation_tokens_total")}[{span}s])) / {span}',
             'prompt': f'sum(increase({raw("vllm:prompt_tokens_total")}[{span}s])) / {span}',
             'requests': f'sum(increase({raw("vllm:request_success_total")}[{span}s])) / {span}',
             'preemptions': f'sum(increase({raw("vllm:num_preemptions_total")}[{span}s]))'}
    for key, native in LATENCY.items():
        for quantile in (50, 95):
            terms[f'{key}_p{quantile}'] = f'histogram_quantile({quantile / 100}, sum by (le) (increase({raw(native)}[{span}s])))'
    instant = ' or '.join(f'label_replace({expression}, "gpuorc_term", "{key}", "", "")' for key, expression in terms.items())
    results = await asyncio.gather(*(tsdb.query_range(expression, start, end, step, VLLM_INTERVAL) for expression in gauges.values()),
                                   tsdb.query(instant, end), return_exceptions=True)
    reasons = {'METRIC_IDENTITY_UNVERIFIED', 'GAUGE_SAMPLING_LIMITED'}
    for result in results:
        if isinstance(result, ApiError) and result.status_code == 503:
            reasons.add('SOURCE_UNAVAILABLE')
        elif isinstance(result, Exception):
            raise result
        else:
            reasons.update(result.reason_codes)
    ranged = {key: [] if isinstance(result, Exception) else result.data['result'] for key, result in zip(gauges, results)}
    values = {} if isinstance(results[-1], Exception) else {row['metric'].get('gpuorc_term'): number(row['value'][1]) for row in results[-1].data['result']}
    if not any(ranged.values()) and not values.get('replicas'):
        reasons.add('NO_SAMPLES')
    if any(values.get(f'{key}_p{q}') is None for key in LATENCY for q in (50, 95)):
        reasons.add('INSUFFICIENT_SAMPLES')
    series = lambda key: stats(ranged[key][0]['values']) if ranged[key] else stats([])
    data = {
        'model_name': model_name, 'window_start': window.start, 'window_end': window.end,
        'sample_interval': VLLM_INTERVAL, 'step': step,
        'replicas': int(values['replicas']) if values.get('replicas') is not None else None,
        'running': series('running'), 'waiting': series('waiting'), 'kv_cache_usage_ratio': series('kv_cache_usage_ratio'),
        'waiting_by_reason': {row['metric'].get('reason', 'unknown'): stats(row['values']) for row in ranged['waiting_by_reason']},
        'latency_seconds': {key: {f'p{q}': values.get(f'{key}_p{q}') for q in (50, 95)} for key in LATENCY},
        'throughput_tokens_per_second': {'generation': values.get('generation'), 'prompt': values.get('prompt')},
        'requests_per_second': values.get('requests'), 'preemptions': values.get('preemptions'),
        'concurrency_levels': [],
        'field_quality': {
            # A 15s scrape misses many instantaneous waiting-queue states; M3 gauges are session-only.
            'waiting': {'availability': 'degraded', 'missing_reason': 'insufficient_samples'},
            'concurrency_levels': {'availability': 'absent', 'missing_reason': 'not_instrumented'},
        },
    }
    return data, reasons

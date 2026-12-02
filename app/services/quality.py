"""Periodic bounded probes; public quality/readiness reads never wait on an upstream."""

import asyncio
import copy
import logging
import math
import re
import time
from datetime import datetime, timezone

import httpx
from sqlalchemy import text

from app import settings
from app.adapters.kube import db_call
from app.adapters.loki import Loki
from app.adapters.tsdb import selector, sample_timestamps
from app.schemas.errors import ApiError
from app.services.observations import timestamp_index
from app.services.metrics import label_key

PLATFORMS = {
    'vllm': ((), r'(?:^|/)vllm[^/]*', r'vllm[:_]'),
    'kserve': (('inferenceservices.serving.kserve.io',), r'(?:^|/)kserve[^/]*', r'kserve_'),
    'knative': (('services.serving.knative.dev',), r'knative', r'knative_'),
    'kubeflow': (('notebooks.kubeflow.org','pytorchjobs.kubeflow.org'), r'kubeflow', r'kubeflow_'),
    'volcano': (('jobs.batch.volcano.sh','podgroups.scheduling.volcano.sh'), r'volcanosh', r'volcano_'),
    'ray': (('rayclusters.ray.io',), r'(?:^|/)rayproject/', r'ray_'),
    'katib': (('trials.kubeflow.org',), r'katib', r'katib_'),
    'kubevirt': (('virtualmachines.kubevirt.io',), r'kubevirt', r'kubevirt_'),
    'dynamo': ((), r'(?:^|/)dynamo', r'dynamo_'),
    'triton': ((), r'(?:^|/)tritonserver', r'nv_inference_'),
}
PRODUCTS = {'CapabilitySnapshot','ResourceSnapshot','PerformanceProfile','TopologyGraph','RuntimeFeedback','QueueAllocationLedger','DataQuality'}
SIGNALS = {'metrics','events','logs','profiles'}
SCHEMA_REVISION = '0005'


def quality_row(source, checked, available, *, observed=None, reasons=()):
    age = max(0, checked-(observed if observed is not None else checked))
    stale = available and observed is not None and age > 120
    return {'schema_version':'gpuorc.data-quality.v1', 'source':source,
        'checked_at':datetime.fromtimestamp(checked,timezone.utc).isoformat(),
        'observed_at':datetime.fromtimestamp(observed,timezone.utc).isoformat() if observed is not None else None,
        'freshness_seconds':age if observed is not None else None,
        'availability':'degraded' if stale else 'available' if available else 'absent',
        'missing_reason':'stale' if stale else None if available else 'collector_unavailable',
        'reason_codes':sorted(set(reasons) | ({'SOURCE_STALE'} if stale else set()) | (set() if available else {'SOURCE_UNAVAILABLE'})),
        'completeness_ratio':None, 'identity_status':'NOT_APPLICABLE', 'identity_confidence':None,
        'effective_update_interval':None, 'scrape_count':None, 'fresh_epoch_count':None, 'cached_sample_count':None,
        'evidence_level':'source_probe'}


class QualityCache:
    def __init__(self, database, tsdb, loki_client, pyroscope_client):
        self.database, self.tsdb = database, tsdb
        self.clients = {'loki':loki_client, 'pyroscope':pyroscope_client}
        self.saved = None
        self.task = None

    def start(self):
        self.task = asyncio.create_task(self.loop())

    async def stop(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)

    async def loop(self):
        while True:
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logging.getLogger(__name__).warning('quality refresh failed: %s', type(exc).__name__)
            await asyncio.sleep(30)

    def metadata(self):
        with self.database.transaction() as connection:
            if connection.scalar(text('SELECT version_num FROM alembic_version')) != SCHEMA_REVISION:
                raise ApiError(503,'BACKEND_UNAVAILABLE','metadata schema revision is not current')
            params = {'cluster':settings.CLUSTER_UID}
            size = connection.scalar(text("SELECT coalesce(sum(octet_length(data::text)),0) FROM resource_objects WHERE cluster_uid=:cluster AND deleted_at IS NULL AND (resource IN ('nodes','pods','customresourcedefinitions') OR resource LIKE '%.%')"),params)
            checkpoints = [dict(r) for r in connection.execute(text("SELECT source,available,synced,observed_at,gap_since,reason_code FROM source_checkpoints WHERE cluster_uid=:cluster AND source<>'_collector' LIMIT 101"),params).mappings()]
            objects = [dict(r) for r in connection.execute(text("SELECT resource,namespace_uid,observed_at,data FROM resource_objects WHERE cluster_uid=:cluster AND deleted_at IS NULL AND (resource IN ('nodes','pods','customresourcedefinitions') OR resource LIKE '%.%') LIMIT 20001"),params).mappings()] if size <= settings.BACKEND_MAX_BYTES else []
            findings = [dict(r) for r in connection.execute(text('SELECT namespace_uid,code,count(*) AS count FROM metadata_consistency_findings WHERE cluster_uid=:cluster AND closed_at IS NULL GROUP BY namespace_uid,code LIMIT 1001'),params).mappings()]
        limited = size > settings.BACKEND_MAX_BYTES or len(checkpoints)>100 or len(objects)>20000 or len(findings)>1000
        return checkpoints, objects if not limited else [], findings[:1000], limited

    async def ready(self, client, source):
        try:
            async with client.stream('GET','ready',timeout=settings.BACKEND_TIMEOUT_SECONDS) as response:
                if source=='loki' and response.status_code==404:
                    now = time.time_ns()
                    await Loki(client).query_range('{namespace="observability"}',now-1_000_000_000,now,limit=1)
                    return {'available':True,'method':'read_query_probe','reasons':['READINESS_ENDPOINT_NOT_EXPOSED']}
                response.raise_for_status()
            return {'available':True,'method':'readiness_probe','reasons':[]}
        except (httpx.HTTPError,ApiError):
            return {'available':False,'method':'readiness_probe','reasons':[]}

    async def refresh(self):
        now = time.time()
        labels = {'cluster_id':settings.PROMETHEUS_CLUSTER_ID} if settings.PROMETHEUS_CLUSTER_ID else {}
        native = ['DCGM_FI_DEV_POWER_USAGE','node_memory_MemAvailable_bytes','container_memory_working_set_bytes',
                  'vllm:request_success_total','volcano_queue_pod_group_pending_count',
                  'kserve_build_info','knative_build_info','ray_cluster_active_nodes','kubevirt_vmi_phase_count']
        tasks = [db_call(self.metadata), self.tsdb.targets(), self.tsdb.query(selector(['up'],labels),now),
                 self.tsdb.query(selector(native,labels),now), self.tsdb.query(sample_timestamps(native,labels),now),
                 *[self.ready(client,source) for source,client in self.clients.items()]]
        results = await asyncio.gather(*tasks,return_exceptions=True)
        metadata, targets, up, metrics, timestamps, loki, pyro = results
        checkpoints,objects,findings,limited = metadata if not isinstance(metadata,Exception) else ([],[],[],False)
        rows = [quality_row('postgresql',now,not isinstance(metadata,Exception),observed=now),
                quality_row('tsdb',now,all(not isinstance(r,Exception) for r in (targets,up,metrics,timestamps)),observed=now)]
        rows[1]['reason_codes'] = sorted(set(rows[1]['reason_codes']) | {reason for result in (targets,up,metrics,timestamps)
            if not isinstance(result,Exception) for reason in result.reason_codes})
        for name,result in [('loki',loki),('pyroscope',pyro)]:
            probe = result if isinstance(result,dict) else {'available':False,'reasons':[],'method':'source_probe'}
            rows.append({**quality_row(name,now,probe['available'],observed=now,reasons=probe['reasons']),
                         'evidence_level':probe['method']})
        for c in checkpoints:
            rows.append(quality_row('gpu-allocations' if c['source']=='gpu_allocations' else 'kubernetes/'+c['source'],now,c['available'] and c['synced'],
                observed=c['observed_at'].timestamp() if c['observed_at'] else None,
                reasons=([c['reason_code']] if c['reason_code'] else [])+(['HISTORY_GAP'] if c['gap_since'] else [])))
        required = [c for c in checkpoints if c['source'] in {'pods','namespaces','nodes','customresourcedefinitions'}]
        kubernetes_ok = len(required)==4 and all(c['available'] and c['synced'] and c['observed_at'] for c in required)
        oldest = min((c['observed_at'].timestamp() for c in required if c['observed_at']),default=None)
        rows.append(quality_row('kubernetes',now,kubernetes_ok,observed=oldest))
        metric_rows = metrics.data['result'] if not isinstance(metrics,Exception) else []
        times = timestamp_index(timestamps.data['result'] if not isinstance(timestamps,Exception) else [])
        for row in metric_rows:
            row['source_timestamp'] = times.get((label_key({**row['metric'],'metric_name':row['metric'].get('__name__','')}),row['value'][0]))
        up_rows = up.data['result'] if not isinstance(up,Exception) else []
        target_rows = targets.data['activeTargets'] if not isinstance(targets,Exception) else []
        target_row = quality_row('prometheus-targets',now,not isinstance(targets,Exception),observed=now)
        target_row.update(target_count=len(target_rows),healthy_target_count=sum(r.get('health')=='up' for r in target_rows),
                          unhealthy_target_count=sum(r.get('health')!='up' for r in target_rows))
        if target_row['unhealthy_target_count']:
            target_row.update(availability='degraded',reason_codes=['TARGET_DOWN'])
        rows.append(target_row)
        for source,pattern in [('dcgm',r'DCGM_'),('node-exporter',r'node_'),('cadvisor',r'container_'), *[(p,v[2]) for p,v in PLATFORMS.items()]]:
            matching = [r for r in metric_rows if re.match(pattern,r['metric'].get('__name__',''))]
            for row in matching:
                try:
                    row['valid_sample'] = math.isfinite(float(row['value'][1])) and float(row['value'][1])>=0
                except (ValueError,TypeError):
                    row['valid_sample'] = False
            observed = min((r['source_timestamp'] for r in matching if r['source_timestamp'] is not None),default=None)
            valid = bool(matching) and all(r['valid_sample'] and r['source_timestamp'] is not None for r in matching)
            row = quality_row(source,now,valid,observed=observed,
                reasons=() if valid else ('INVALID_SAMPLE',) if any(not r['valid_sample'] for r in matching) else ('SOURCE_TIMESTAMP_MISSING',) if matching else ('NO_SAMPLES',))
            if not isinstance(metrics,Exception) and not valid:
                instrumented = any(re.match(pattern,name) for name in native)
                row['missing_reason'] = 'insufficient_samples' if matching else 'not_exposed' if instrumented else 'not_instrumented'
                row['reason_codes'] = [reason for reason in row['reason_codes'] if reason!='SOURCE_UNAVAILABLE']
                if not instrumented:
                    row.update(reason_codes=['NOT_INSTRUMENTED'],evidence_level='contract_only')
            instances = {(r['metric'].get('job'),r['metric'].get('instance')) for r in matching}
            row['scrape_intervals_seconds'] = sorted({int(m.group(1)) for r in target_rows
                if (r.get('labels',{}).get('job'),r.get('labels',{}).get('instance')) in instances
                if (m:=re.fullmatch(r'(\d+)s',str(r.get('scrapeInterval',''))))})
            rows.append(row)
        rows.append(quality_row('metadata-snapshot',now,not isinstance(metadata,Exception) and not limited,
            observed=now,reasons=['METADATA_LIMIT_EXCEEDED'] if limited else []))
        self.saved = {'at':now, 'rows':rows, 'objects':objects, 'findings':findings,
                      'up':up_rows, 'metrics':metric_rows, 'targets':target_rows, 'checkpoints':checkpoints}

    def read(self):
        if self.saved is None:
            raise ApiError(503,'QUALITY_CACHE_NOT_READY','quality cache is not ready',headers={'Retry-After':'5'})
        # Payloads are replaced as a whole by refresh; only response quality rows are mutated.
        result = {**self.saved, 'rows':copy.deepcopy(self.saved['rows'])}
        elapsed = max(0,time.time()-result['at'])
        for row in result['rows']:
            if row['freshness_seconds'] is not None:
                row['freshness_seconds'] += elapsed
            threshold = 120 if row['source'] in {'postgresql','tsdb','loki','pyroscope','prometheus-targets','kubernetes','metadata-snapshot','gpu-allocations'} or row['source'].startswith('kubernetes/') else 60 if row['source'] in {'dcgm','node-exporter','kubevirt'} else 30
            if row['availability']=='available' and row['freshness_seconds'] is not None and row['freshness_seconds'] > threshold:
                row.update(availability='degraded',missing_reason='stale',reason_codes=sorted(set(row['reason_codes']) | {'SOURCE_STALE'}))
            if elapsed > 120:
                row.update(availability='degraded' if row['availability']!='absent' else 'absent', missing_reason='stale',
                    reason_codes=sorted(set(row['reason_codes']) | {'QUALITY_CACHE_STALE'}))
        return result

    def capabilities(self, access, platform=None, signal=None):
        saved = self.read()
        checked = datetime.fromtimestamp(saved['at'],timezone.utc).isoformat()
        crds = {r['data']['metadata']['name'] for r in saved['objects'] if r['resource']=='customresourcedefinitions'}
        objects = [r for r in saved['objects'] if access.admin or r['namespace_uid'] in access.namespaces]
        quality = {r['source']:r for r in saved['rows']}
        result = []
        for name,(resources,image_pattern,metric_pattern) in PLATFORMS.items():
            if platform and name!=platform:
                continue
            pods,versions = [],set()
            for obj in objects:
                if obj['resource']!='pods':
                    continue
                images = [c.get('image','') for c in obj['data'].get('spec',{}).get('containers',[])]
                matched = [image for image in images if re.search(image_pattern,image,re.I)]
                if matched:
                    pods.append(obj)
                for image in matched:
                    tail=image.rsplit('/',1)[-1]
                    if ':' in tail and '@' not in tail and re.fullmatch(r'v?\d+(?:[.\-_+][A-Za-z0-9]+)*',tail.rsplit(':',1)[-1]):
                        versions.add(tail.rsplit(':',1)[-1])
            installed = bool(crds.intersection(resources) or pods)
            allowed_pods = {(r['data']['metadata'].get('namespace'),r['data']['metadata']['name']) for r in objects if r['resource']=='pods'}
            matching = [r for r in saved['metrics'] if re.match(metric_pattern,r['metric'].get('__name__',''))
                        and (access.admin or (r['metric'].get('namespace'),r['metric'].get('pod')) in allowed_pods)]
            healthy = {(r['metric'].get('job'),r['metric'].get('instance')) for r in saved['up'] if r['value'][1]=='1'}
            scraped = {(r.get('labels',{}).get('job'),r.get('labels',{}).get('instance')) for r in saved['targets'] if r.get('health')=='up'}
            intervals = {(r.get('labels',{}).get('job'),r.get('labels',{}).get('instance')):float(m.group(1)) * (60 if m.group(2)=='m' else 1)
                for r in saved['targets'] if (m:=re.fullmatch(r'(\d+(?:\.\d+)?)(s|m)',str(r.get('scrapeInterval','')))) and float(m.group(1))>0}
            telemetry = bool(matching) and all((r['metric'].get('job'),r['metric'].get('instance')) in healthy & scraped
                and r.get('valid_sample',False) and r['source_timestamp'] is not None
                and 0<=saved['at']-r['source_timestamp']<=2*intervals.get((r['metric'].get('job'),r['metric'].get('instance')),30 if name=='kubevirt' else 15) for r in matching)
            stale = quality['kubernetes']['availability']!='available' or time.time()-saved['at']>120 or quality.get('metadata-snapshot',{}).get('availability','available')!='available'
            reasons = set()
            if stale:
                reasons.add('SOURCE_STALE')
            if not installed:
                reasons.add('INSTALLATION_NOT_VERIFIED')
            if not telemetry:
                reasons.add('TELEMETRY_NOT_VERIFIED')
            if len(versions)>1:
                reasons.add('MULTIPLE_INSTALLED_VERSIONS')
            if installed and not versions:
                reasons.add('INSTALLED_VERSION_UNVERIFIED')
            signals = [{'signal_type':kind,'collection_status':'available' if (kind=='metrics' and telemetry and not stale)
                or (kind=='events' and installed and not stale and quality.get('kubernetes/events',{}).get('availability')=='available') else 'not_instrumented'}
                for kind in sorted(SIGNALS) if not signal or kind==signal]
            result.append({'platform_type':name,'installed_version':next(iter(versions)) if len(versions)==1 else None,
                'resource_count':sum(r['resource'] in resources for r in objects)+len(pods), 'adapter_version':'capability.v1',
                'signals':signals,'verification_level':'L2_telemetry' if installed and telemetry and not stale else 'L1_installed' if installed else 'L0_contract',
                'collection_status':'stale' if stale else 'available' if telemetry and installed else 'partial' if installed else 'not_tested',
                'reason_codes':sorted(reasons),'checked_at':checked})
        return result

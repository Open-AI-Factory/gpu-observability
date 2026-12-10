"""Bounded catalog queries, time-valid attribution and immutable observation pages."""

import asyncio
import json
import math
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from sqlalchemy import text

from app import settings
from app.adapters.catalog import DIMENSIONS, load_catalog
from app.adapters.tsdb import named, selector
from app.deps.cursor import digest, encode, snapshot
from app.deps.params import TimeRange
from app.deps.tenant import gpu_grants
from app.repositories.workloads import WorkloadStore
from app.schemas.errors import ApiError
from app.services.gpus import cluster_labels, cluster_uid, nvidia_catalog
from app.services.lifecycle import stamp
from app.services.metrics import aggregate, instance_id, label_key, normalize, samples

SNAPSHOTS_PER_PRINCIPAL = 32
# A quarter of the shared 128 MiB, so one caller's large pages cannot crowd out everyone else.
SNAPSHOT_BYTES_PER_PRINCIPAL = 32 * 1024 * 1024


def parse_filters(raw, allowed):
    def pairs(items):
        if len(dict(items)) != len(items):
            raise ValueError()
        return dict(items)
    try:
        values = json.loads(raw, object_pairs_hook=pairs) if raw else {}
        if (not isinstance(values, dict) or len(values) > 16 or values.keys() - set(allowed)
            or any(not isinstance(v, str) or not 1 <= len(v) <= 256 for v in values.values())):
            raise ValueError()
        return values
    except (ValueError, TypeError, RecursionError):
        raise ApiError(400, 'INVALID_PARAMETER', 'filters must be a JSON object of allowed dimension/string equality pairs') from None


def canonical(labels, domain):
    aliases = {'gpu_uuid': ('UUID', 'gpu_uuid'), 'node_name': ('Hostname', 'node_name', 'node', 'nodename'),
               'gpu_instance_id': ('GPU_I_ID', 'gpu_instance_id', 'GPU_I_UUID'), 'queue': ('queue_name', 'queue'),
               'source_node': ('src_node',), 'target_node': ('node',)}
    output = {'cluster_id': settings.PROMETHEUS_CLUSTER_ID or cluster_uid()}
    for name in DIMENSIONS[domain]:
        for candidate in aliases.get(name, (name,)):
            if labels.get(candidate):
                output[name] = labels[candidate]
                break
    return output


def timestamp_index(rows):
    result = {}
    for row in rows:
        for at, raw in samples(row):
            try:
                value = float(raw)
                if math.isfinite(value) and value <= at:
                    result[(label_key(row['metric']), at)] = value
            except (ValueError, TypeError):
                pass
    return result


def allows(intervals, evaluated, source_time, lookback=0):
    return source_time is not None and any(low <= min(evaluated-lookback, source_time)
        and (high is None or max(evaluated, source_time) < high) for low, high in intervals)


def metric_pod_uid(labels):
    # Native cAdvisor cgroup identity. Pod/namespace names alone cannot prove ownership.
    match = re.search(r'(?:^|[/_-])pod([0-9a-f]{8}[-_][0-9a-f]{4}[-_][0-9a-f]{4}[-_][0-9a-f]{4}[-_][0-9a-f]{12})(?:[/.]|$)', labels.get('id',''))
    return match.group(1).replace('_','-') if match else None


def generic_series(rows, timestamps, selected, domain, available):
    times = timestamp_index(timestamps)
    output = []
    for metric in selected:
        native = metric.vendor_mappings[0].metric_name
        groups = defaultdict(list)
        for row in rows:
            if row['metric'].get('metric_name', row['metric'].get('__name__')) == native:
                groups[tuple(sorted(canonical(row['metric'], domain).items()))].append(row)
        if not groups:
            groups[tuple(sorted(canonical({}, domain).items()))] = []
        for labels, matching in groups.items():
            points = defaultdict(list)
            reasons = set()
            for row in matching:
                for at, raw in samples(row):
                    try:
                        value = float(raw)
                        if not math.isfinite(value) or value < 0:
                            value = None
                    except (ValueError, TypeError):
                        value = None
                    if value is None and metric.metric_type=='histogram' and raw=='NaN':
                        reasons.add('INSUFFICIENT_SAMPLES')
                    points[at].append((value, times.get((label_key(row['metric']), at))))
            values, source_times = [], []
            for at, candidates in sorted(points.items()):
                value, source = candidates[0]
                if len(set(candidates)) > 1:
                    value = source = None
                    reasons.add('DUPLICATE_SAMPLE_CONFLICT')
                if value is None and not (metric.metric_type=='histogram' and 'INSUFFICIENT_SAMPLES' in reasons):
                    reasons.add('INVALID_SAMPLE')
                if source is None:
                    reasons.add('SOURCE_TIMESTAMP_MISSING')
                elif at-source > 2*metric.source_collect_interval['M1']:
                    reasons.add('STALE_SAMPLE')
                values.append([at, value])
                source_times.append([at, source])
            present = any(value is not None for _, value in values)
            if not values:
                reasons.add('NO_SAMPLES')
            output.append({'standard_name': metric.standard_name, 'metric_name': native, 'unit': metric.unit,
                'metric_type': metric.metric_type, 'entity_scope': metric.entity_scope[0], 'labels': dict(labels),
                'points': values, 'source_timestamps': source_times, 'value': values[-1][1] if values else None,
                'availability': ('degraded' if reasons else 'available') if present else 'absent',
                'missing_reason': None if present else ('insufficient_samples' if values else 'not_exposed') if available else 'collector_unavailable',
                'value_origin': 'measured', 'semantic_equivalence': 'exact', 'source': metric.vendor_mappings[0].source,
                'mapping_version': 'observation.v1', 'capability_profile': 'not_applicable', 'source_collect_interval': metric.source_collect_interval['M1'],
                'timestamp_semantics': 'evaluation_time', 'source_timestamp_semantics': 'prometheus_sample_time',
                'sample_count': len({s for (_, v), (_, s) in zip(values, source_times) if v is not None and s is not None}),
                'freshness_seconds': values[-1][0]-source_times[-1][1] if source_times and source_times[-1][1] is not None else None,
                'reason_codes': sorted(reasons)})
    return output


class Observations:
    def __init__(self, request, access):
        self.request, self.access = request, access
        self.database = request.app.state.database
        self.tsdb = request.app.state.tsdb

    def workload_scope(self, workload_id, run_id, window, domain):
        store = WorkloadStore(self.database, self.access)
        workload = store.one('workloads', 'workload_id', workload_id)
        run = store.one('workload_runs', 'run_id', run_id) if run_id else None
        if run and run['workload_id'] != workload_id:
            raise ApiError(404 if self.access.admin else 403, 'RUN_NOT_FOUND' if self.access.admin else 'TENANT_ACCESS_DENIED', 'run is outside this workload')
        if not self.access.permits(workload['namespace_uid'], window.start, window.end):
            raise ApiError(403, 'TENANT_ACCESS_DENIED', 'time range is outside the tenant binding')
        run_id = run['run_id'] if run else None
        if domain == 'gpu':
            rows = store.allocations([workload_id], run_id)
            bounds = defaultdict(list)
            for row in rows:
                if row['exclusive_physical']:
                    bounds[row['gpu_uuid']].append((row['valid_from'].timestamp(), row['attribution_valid_to'].timestamp() if row['attribution_valid_to'] else None))
            return dict(bounds), {'GPU_OWNERSHIP_UNVERIFIED'} if not bounds else {'ALLOCATION_COVERAGE_UNVERIFIED'}
        if domain != 'ai_runtime':
            raise ApiError(400, 'INVALID_PARAMETER', 'workload observations support gpu and ai_runtime')
        with self.database.transaction() as connection:
            rows = connection.execute(text("""SELECT p.namespace,p.name,p.uid,lower(rel.valid_time) AS low,
                LEAST(upper(rel.valid_time),p.deleted_at,n.deleted_at,c.observed_at+interval '120 seconds',c.gap_since,
                    nc.observed_at+interval '120 seconds',nc.gap_since) AS high
                FROM resource_relations rel JOIN resource_objects p ON p.cluster_uid=rel.cluster_uid
                    AND p.uid=rel.child_uid AND p.resource='pods' AND p.namespace_uid=rel.namespace_uid
                JOIN workload_runs r ON r.run_id=rel.parent_uid AND r.cluster_uid=rel.cluster_uid AND r.namespace_uid=rel.namespace_uid
                JOIN source_checkpoints c ON c.cluster_uid=rel.cluster_uid AND c.source='pods'
                JOIN source_checkpoints nc ON nc.cluster_uid=rel.cluster_uid AND nc.source='namespaces'
                JOIN resource_objects n ON n.cluster_uid=rel.cluster_uid AND n.resource='namespaces' AND n.uid=rel.namespace_uid
                WHERE rel.cluster_uid=:cluster AND rel.relation_type='run' AND r.workload_id=:workload
                    AND (CAST(:run AS text) IS NULL OR r.run_id=:run OR r.data->>'identity_alias_for'=:run)
                    AND rel.valid_time && tstzrange(:start,:end,'[]') LIMIT 1001"""),
                {'cluster': cluster_uid(), 'workload': workload_id, 'run': run_id, 'start': window.start, 'end': window.end}).mappings().all()
        if len(rows) > 1000:
            raise ApiError(429, 'SERIES_LIMIT_EXCEEDED', 'Pod relation limit exceeded')
        bounds = defaultdict(list)
        for row in rows:
            if row['high'] and row['low'] < row['high']:
                bounds[(row['namespace'], row['name'], row['uid'])].append((row['low'].timestamp(), row['high'].timestamp()))
        return dict(bounds), {'IDENTITY_OBSERVED_INTERVAL_ONLY'} if bounds else {'IDENTITY_BINDING_UNVERIFIED'}

    def saved_page(self, state, paging):
        with self.database.transaction() as connection:
            row = connection.execute(text('SELECT data FROM query_snapshots WHERE snapshot_id=:id AND expires_at>now()'), {'id': state['snapshot_id']}).scalar_one_or_none()
        if row is None:
            raise ApiError(409, 'SNAPSHOT_NOT_AVAILABLE', 'observation snapshot is unavailable; start a new query')
        offset = state['after']
        if not isinstance(offset, int) or offset < 0:
            raise ApiError(400, 'INVALID_CURSOR', 'invalid observation offset')
        data = row['records'][offset:offset+paging.limit]
        state['after'] += len(data)
        following = encode(state) if state['after'] < len(row['records']) else None
        return data, set(row['reasons']), following, len(row['records'])

    def save_page(self, records, reasons, state, paging):
        payload = json.dumps({'records': records, 'reasons': sorted(reasons), 'owner': state['scope']}, separators=(',', ':'), allow_nan=False)
        if len(payload.encode()) > settings.BACKEND_MAX_BYTES:
            raise ApiError(429, 'SERIES_LIMIT_EXCEEDED', 'observation response exceeds byte limit')
        if not paging or len(records) <= paging.limit:
            return records, reasons, None, len(records)
        state.update(snapshot_id=str(uuid4()), after=paging.limit)
        following = encode(state)
        with self.database.transaction() as connection:
            connection.execute(text("SELECT pg_advisory_xact_lock(hashtextextended('obs/query-snapshots',0))"))
            # Bound cleanup work; retain live pages for the cursor lifetime.
            connection.execute(text('DELETE FROM query_snapshots WHERE snapshot_id IN (SELECT snapshot_id FROM query_snapshots WHERE expires_at<now() LIMIT 100)'))
            # Per-principal cap: one caller cannot fill the shared table; its oldest snapshots are evicted first.
            connection.execute(text('''DELETE FROM query_snapshots WHERE snapshot_id IN (SELECT snapshot_id FROM query_snapshots
                WHERE data->>'owner'=:owner ORDER BY expires_at DESC OFFSET :keep)'''), {'owner': state['scope'], 'keep': SNAPSHOTS_PER_PRINCIPAL - 1})
            connection.execute(text('''DELETE FROM query_snapshots WHERE snapshot_id IN (SELECT snapshot_id FROM (
                SELECT snapshot_id,sum(byte_size) OVER (ORDER BY expires_at DESC,snapshot_id) AS kept FROM query_snapshots
                WHERE data->>'owner'=:owner) owned WHERE kept>:budget)'''),
                {'owner': state['scope'], 'budget': SNAPSHOT_BYTES_PER_PRINCIPAL - len(payload.encode())})
            count, size = connection.execute(text('SELECT count(*),coalesce(sum(byte_size),0) FROM query_snapshots')).one()
            if count>=1024 or size+len(payload.encode())>128*1024*1024:
                raise ApiError(429,'QUERY_SNAPSHOT_LIMIT','observation snapshot storage limit exceeded')
            connection.execute(text('INSERT INTO query_snapshots VALUES (:id,:expires,CAST(:data AS jsonb),:size)'),
                {'id': state['snapshot_id'], 'expires': datetime.fromtimestamp(state['issued'], timezone.utc)+timedelta(days=7), 'data': payload, 'size':len(payload.encode())})
        return records[:paging.limit], reasons, following, len(records)

    async def query(self, domain, names, window, dimensions=None, group_by=None, filters=None, workload_id=None, run_id=None, paging=None):
        domain = domain or 'gpu'
        allowed = DIMENSIONS[domain]
        selected_dims = list(dict.fromkeys(dimensions or allowed))
        grouping = list(dict.fromkeys(group_by or selected_dims))
        if set(selected_dims)-set(allowed) or set(grouping)-set(selected_dims):
            raise ApiError(400, 'INVALID_PARAMETER', 'dimensions must be allowed and group_by must be a subset')
        filters = parse_filters(filters, allowed)
        if 'cluster_id' in filters:
            if filters['cluster_id'] not in {cluster_uid(), settings.PROMETHEUS_CLUSTER_ID, *settings.CLUSTER_ALIASES}:
                raise ApiError(404, 'CLUSTER_NOT_FOUND', 'cluster not found')
            filters['cluster_id'] = settings.PROMETHEUS_CLUSTER_ID or cluster_uid()
        if run_id and not workload_id:
            raise ApiError(400, 'INVALID_PARAMETER', 'run_id requires workload_id')
        catalog = nvidia_catalog() if domain=='gpu' else [m for m in load_catalog() if m.domain == domain]
        unknown = set(names or []) - {m.standard_name for m in catalog}
        if unknown:
            raise ApiError(400, 'UNKNOWN_STANDARD_NAME', 'metric is not in the selected domain', {'unknown': sorted(unknown)})
        selected = [m for m in catalog if (m.standard_name in names if names else m.metric_type != 'histogram')]
        aggregation = window.aggregation.value if window.aggregation else 'raw'
        if any((m.metric_type == 'counter' and aggregation not in {'raw','last','rate'})
               or (m.metric_type == 'gauge' and aggregation == 'rate')
               or (m.metric_type == 'histogram' and aggregation not in {'p50','p95','p99'}) for m in selected):
            raise ApiError(400, 'INVALID_PARAMETER', 'aggregation is incompatible with selected metric types')
        target = {'path': self.request.url.path, 'domain': domain, 'names': sorted(m.standard_name for m in selected),
            'dimensions': selected_dims, 'group_by': grouping, 'filters': filters, 'workload_id': workload_id, 'run_id': run_id,
            'aggregation': aggregation, 'step': window.step}
        state = snapshot(self.request, self.access, window, paging.cursor if paging else None, target)
        window = TimeRange(stamp(state['start']), stamp(state['end']), window.step, window.aggregation)
        if (window.end-window.start).total_seconds() > settings.METRICS_MAX_RANGE_SECONDS:
            raise ApiError(400, 'INVALID_TIME_RANGE', 'observation range exceeds maximum')
        interval = max(m.source_collect_interval['M1'] for m in selected)
        lookback = max(4*interval, window.step or interval) if aggregation == 'rate' or any(m.metric_type=='histogram' for m in selected) else 0
        bounds, reasons = None, set()
        if workload_id:
            scope_window = TimeRange(window.start-timedelta(seconds=lookback),window.end,window.step,window.aggregation)
            bounds, reasons = await asyncio.to_thread(self.workload_scope, workload_id, run_id, scope_window, domain)
            if domain=='ai_runtime' and any(m.vendor_mappings[0].source!='cadvisor' for m in selected):
                reasons.add('METRIC_IDENTITY_UNVERIFIED')
        elif not self.access.admin:
            if domain != 'gpu':
                raise ApiError(403, 'TENANT_ACCESS_DENIED', 'this domain requires a workload scope or administrator')
            grants = await asyncio.to_thread(gpu_grants, self.request, self.access)
            bounds = {gpu: [(r['valid_from'].timestamp(), r['valid_to'].timestamp() if r['valid_to'] else None)] for gpu, r in grants.items()}
            reasons.add('ALLOCATION_COVERAGE_UNVERIFIED' if bounds else 'GPU_OWNERSHIP_UNVERIFIED')
        if bounds is not None:
            bounds = {key: [(low,high) for low,high in periods if low<=window.end.timestamp() and (high is None or high>window.start.timestamp()-lookback)]
                      for key,periods in bounds.items()}
            bounds = {key:periods for key,periods in bounds.items() if periods}
            if not bounds:
                reasons.discard('IDENTITY_OBSERVED_INTERVAL_ONLY')
                reasons.add('GPU_OWNERSHIP_UNVERIFIED' if domain=='gpu' else 'IDENTITY_BINDING_UNVERIFIED')
            fingerprint = digest(sorted((str(key), sorted((max(low,window.start.timestamp()-lookback),min(high or window.end.timestamp()+1,window.end.timestamp()+1))
                for low,high in periods if low <= window.end.timestamp() and (high is None or high>window.start.timestamp()-lookback))) for key,periods in bounds.items()))
            if state.get('bounds') is not None and state['bounds'] != fingerprint:
                raise ApiError(409,'CURSOR_SOURCE_CHANGED','attribution scope changed; start a new query')
            state['bounds'] = fingerprint
        if paging and paging.cursor:
            return await asyncio.to_thread(self.saved_page, state, paging)
        gpu_info = {}
        if domain == 'gpu' and bounds is None:
            live = await self.request.app.state.gpus.snapshot()
            gpu_info = {r['gpu_uuid']: r for r in live.inventory_rows if r['gpu_uuid']}
            reasons.update(live.reasons)
        elif domain == 'gpu':
            gpu_info = {gpu: {'gpu_uuid': gpu, 'capability_profile': 'unmeasured'} for gpu in bounds}
        if domain == 'gpu':
            gpu_info = {gpu: data for gpu, data in gpu_info.items() if 'gpu_uuid' not in filters or gpu==filters['gpu_uuid']}
            if len(gpu_info) > 64:
                raise ApiError(429, 'SERIES_LIMIT_EXCEEDED', 'select at most 64 GPUs')
        if bounds is not None and len(bounds) > 64:
            raise ApiError(429, 'SERIES_LIMIT_EXCEEDED', 'select at most 64 resource identities')
        labels = cluster_labels()
        native_labels = {'node_name': 'node_name', 'queue': 'queue_name', 'source_node': 'src_node'}
        for key, value in filters.items():
            if key not in {'cluster_id','gpu_uuid','gpu_instance_id','entity_scope','node_name','target_node'}:
                labels[native_labels.get(key,key)] = value
        def selectors(native):
            def raw_selector(values):
                expression = selector([native],values)
                return expression[:-1]+',container!="",container!="POD"}' if native.startswith('container_') else expression
            if domain == 'gpu':
                if not gpu_info:
                    return []
                expression = raw_selector(labels)
                return [expression[:-1]+',UUID=~'+json.dumps('|'.join(re.escape(g) for g in gpu_info))+'}']
            if bounds is not None:
                if not native.startswith('container_'):
                    return []
                return [raw_selector({**labels, 'namespace': ns, 'pod': pod}) for ns,pod in sorted({(ns,pod) for ns,pod,_ in bounds})
                        if all(key not in {'namespace','pod'} or value == {'namespace':ns,'pod':pod}[key] for key,value in filters.items())]
            if domain == 'network':
                return [raw_selector({**labels, 'job': settings.RTT_PROBE_JOB, **({'phase': 'rtt'} if native == 'probe_icmp_duration_seconds' else {})})]
            return [raw_selector(labels)]
        terms, time_terms, count_terms = [], [], []
        for metric in selected:
            native = metric.vendor_mappings[0].metric_name
            for raw in selectors(native):
                count_terms.append(named(raw))
                value = raw
                source_time = f'timestamp({raw})'
                if metric.metric_type == 'histogram':
                    value = f'histogram_quantile({int(aggregation[1:])/100}, rate({raw}[{lookback}s]))'
                    source_time = f'min without (le) (timestamp({raw}))'
                elif aggregation == 'rate':
                    value = f'rate({raw}[{lookback}s])'
                    if domain == 'gpu':
                        value = f'({value} and (max_over_time({raw}[{lookback}s]) < 9223372036854775792))'
                if domain == 'node':
                    info = selector(['node_uname_info'], {**cluster_labels(), **({'nodename':filters['node_name']} if 'node_name' in filters else {})})
                    info = f'(({info} == 1) and (time() - timestamp({info}) <= 60))'
                    value = f'({value} * on (job,instance) group_left (nodename) {info})'
                    source_time = f'({source_time} * on (job,instance) group_left (nodename) {info})'
                elif domain == 'network':
                    # The probe target is a node InternalIP; resolve it to the node name through kube_node_info.
                    info = 'max by (internal_ip, node) (' + selector(['kube_node_info'], cluster_labels()) + ')'
                    value, source_time = (f'(label_replace({term}, "internal_ip", "$1", "instance", "([^:]+)(?::[0-9]+)?") * on (internal_ip) group_left (node) {info})'
                                          for term in (value, source_time))
                terms.append(f'label_replace({value}, "metric_name", {json.dumps(native)}, "", "")')
                time_terms.append(f'label_replace({source_time}, "metric_name", {json.dumps(native)}, "", "")')
        rows, times, available = [], [], True
        if terms:
            # Cardinality preflight is one bulk instant query, independent of GPU/Pod count.
            try:
                count = await self.tsdb.query('count('+' or '.join(count_terms)+')', window.end.timestamp())
                total = count.data['result']
                try:
                    value = float(total[0]['value'][1]) if total else len(terms)
                    if not math.isfinite(value) or value<0 or not float(value).is_integer():
                        raise ValueError()
                    estimated = max(1,int(value))
                except (ValueError, OverflowError):
                    raise ApiError(503,'BACKEND_UNAVAILABLE','invalid TSDB cardinality response') from None
                results = await asyncio.gather(*[self.tsdb.query_range(expression, window.start.timestamp(), window.end.timestamp(),
                    window.step, interval, series_count=estimated) for expression in (' or '.join(terms), ' or '.join(time_terms))], return_exceptions=True)
                for index, result in enumerate(results):
                    if isinstance(result, Exception):
                        if not isinstance(result, ApiError) or result.status_code != 503:
                            raise result
                        available &= index != 0
                        reasons.add('SOURCE_UNAVAILABLE')
                    else:
                        reasons.update(result.reason_codes)
                        if index == 0:
                            rows = result.data['result']
                        else:
                            times = result.data['result']
            except ApiError as exc:
                if exc.status_code != 503:
                    raise
                available = False
                reasons.add('SOURCE_UNAVAILABLE')
        if bounds is not None:
            source_times = timestamp_index(times)
            mig_gpus = {r['metric'].get('UUID') for r in rows if instance_id(r['metric'])} if domain == 'gpu' else set()
            filtered = []
            for row in rows:
                labels = row['metric']
                key = labels.get('UUID', labels.get('gpu_uuid')) if domain == 'gpu' else (labels.get('namespace'),labels.get('pod'),metric_pod_uid(labels))
                if domain=='ai_runtime' and key[2] is None:
                    reasons.add('METRIC_IDENTITY_UNVERIFIED')
                if key in mig_gpus:
                    reasons.add('GPU_OWNERSHIP_UNVERIFIED')
                    continue
                valid = [p for p in samples(row) if allows(bounds.get(key, []), p[0], source_times.get((label_key(labels),p[0])), lookback)]
                if valid:
                    filtered.append({'metric': labels, 'values': valid})
            rows = filtered
        rows = [row for row in rows if not row['metric'].get('metric_name',row['metric'].get('__name__','')).startswith('container_')
                or row['metric'].get('container') not in {None,'','POD'}]
        metrics = []
        if domain == 'gpu':
            for gpu, data in gpu_info.items():
                hosts = {canonical(r['metric'],domain).get('node_name') for r in rows if r['metric'].get('UUID',r['metric'].get('gpu_uuid'))==gpu}
                for host in hosts or {data.get('node_name')}:
                    if 'node_name' in filters and host!=filters['node_name']:
                        continue
                    matching = [r for r in rows if canonical(r['metric'],domain).get('node_name')==host]
                    normalized = normalize(matching, times, selected, gpu, data['capability_profile'], source_available=available)
                    for row in normalized:
                        row['labels'].update(cluster_id=settings.PROMETHEUS_CLUSTER_ID or cluster_uid(), entity_scope=row['entity_scope'])
                        if host:
                            row['labels']['node_name'] = host
                    metrics.extend(normalized)
        else:
            metrics = generic_series(rows, times, selected, domain, available)
        if domain == 'gpu' and not metrics:
            metrics = normalize([], [], selected, filters.get('gpu_uuid',''), 'unmeasured', source_available=available)
            for row in metrics:
                row['labels'] = {**filters, 'cluster_id': settings.PROMETHEUS_CLUSTER_ID or cluster_uid(), 'entity_scope': row['entity_scope']}
        grouped = defaultdict(list)
        for row in metrics:
            if any(row['labels'].get(key) != value for key,value in filters.items()):
                continue
            histogram = row['metric_type']=='histogram'
            if not histogram:
                aggregate([row], aggregation)
            else:
                row.update(value_origin='derived', semantic_equivalence='approximate_histogram_quantile')
            row.update(step=max(window.step or interval,interval), aggregation=aggregation,
                expected_sample_count=math.floor((window.end-window.start).total_seconds()/interval)+1)
            if aggregation == 'rate':
                row.update(unit=row['unit']+'/s', value_origin='derived', reset_detected=None)
            reasons.update(row['reason_codes'])
            grouped[tuple((key,row['labels'].get(key)) for key in grouping)].append(row)
        records = [{'schema_version':'gpuorc.observation.v1', 'domain':domain, 'resource':dict(key),
            'workload_id':workload_id, 'run_id':run_id, 'metrics':values,
            'window_start':window.start.isoformat(), 'window_end':window.end.isoformat(),
            'data_quality':{'availability':'degraded' if reasons else 'available', 'reason_codes':sorted(reasons)}}
            for key,values in sorted(grouped.items(),key=lambda item:str(item[0]))]
        if not records:
            reasons.add('NO_SAMPLES')
        return await asyncio.to_thread(self.save_page, records, reasons, state, paging)

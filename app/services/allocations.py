"""GPU allocation intervals from DCGM exporter decoration resolved to Pod UID.

exported_namespace/pod/container are lookup candidates, never identity. A decoration becomes an interval only
when a live Pod of that name, created before the sample and bound to the GPU's node, exists. These rows use
source=dcgm_podresources: administrator views read them, tenant GPU authorization keeps requiring kubelet
PodResources or operator-verified intervals.
"""

import asyncio
import json
import logging
import math
import time
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

from app import settings
from app.adapters.kube import db_call
from app.schemas.errors import ApiError
from app.services.gpus import cluster_labels, cluster_uid

SOURCE = 'dcgm_podresources'
VERIFIED = ('podresources', 'operator_verified')
EVIDENCE_METRIC = 'DCGM_FI_DEV_FB_USED'
GROUP = ('UUID', 'GPU_I_ID', 'GPU_I_UUID', 'GPU_I_PROFILE', 'Hostname', 'exported_namespace', 'exported_pod', 'exported_container')
FRESH_SECONDS = 120
log = logging.getLogger(__name__)


def expression() -> str:
    matchers = [f'__name__="{EVIDENCE_METRIC}"', 'exported_pod!=""', *(f'{k}={json.dumps(v)}' for k, v in sorted(cluster_labels().items()))]
    # Sample timestamps, not values: a decoration proves allocation only at the time it was scraped.
    return f'max by ({",".join(GROUP)}) (timestamp({{{",".join(matchers)}}}))'


def decorations(rows: list[dict], now: float) -> tuple[dict, int]:
    """Latest fresh decoration per (gpu_uuid, partition). Conflicting claims for one device are dropped."""
    found, conflicts = {}, set()
    for row in rows:
        labels = row['metric']
        try:
            stamp = float(row['value'][1])
        except (ValueError, TypeError, IndexError, KeyError):
            continue
        gpu = labels.get('UUID', '')
        if not gpu.startswith('GPU-') or not math.isfinite(stamp) or not now - FRESH_SECONDS <= stamp <= now + 30:
            continue
        key = (gpu, labels.get('GPU_I_ID', ''))
        item = {'gpu_uuid': gpu, 'partition_id': key[1], 'mig_uuid': labels.get('GPU_I_UUID') or None, 'profile': labels.get('GPU_I_PROFILE'),
                'node': labels.get('Hostname'), 'namespace': labels.get('exported_namespace', ''), 'pod': labels.get('exported_pod', ''),
                'container': labels.get('exported_container', ''), 'stamp': stamp}
        previous = found.get(key)
        if previous and (previous['namespace'], previous['pod'], previous['container']) != (item['namespace'], item['pod'], item['container']):
            conflicts.add(key)
        if not previous or item['stamp'] > previous['stamp']:
            found[key] = item
    for key in conflicts:
        found.pop(key)
    return found, len(conflicts)


def checkpoint(connection, available: bool, now: datetime, reason: str | None = None) -> None:
    connection.execute(text('INSERT INTO clusters(cluster_uid,name) VALUES (:cluster,:name) ON CONFLICT(cluster_uid) DO NOTHING'),
                       {'cluster': cluster_uid(), 'name': settings.CLUSTER_NAME or cluster_uid()})
    connection.execute(text('''INSERT INTO source_checkpoints(cluster_uid,source,available,synced,observed_at,last_success_at,reason_code,gap_since)
        VALUES (:cluster,'gpu_allocations',:ok,:ok,:now,CASE WHEN :ok THEN CAST(:now AS timestamptz) END,:reason,CASE WHEN :ok THEN NULL ELSE CAST(:now AS timestamptz) END)
        ON CONFLICT(cluster_uid,source) DO UPDATE SET available=excluded.available,synced=excluded.synced,observed_at=excluded.observed_at,
            last_success_at=coalesce(excluded.last_success_at,source_checkpoints.last_success_at),reason_code=excluded.reason_code,
            gap_since=CASE WHEN excluded.available THEN NULL ELSE coalesce(source_checkpoints.gap_since,excluded.gap_since) END'''),
        {'cluster': cluster_uid(), 'ok': available, 'now': now, 'reason': reason})


def sync(connection, found: dict, conflicts: int, now: datetime) -> dict | None:
    """Reconcile open derived intervals with the latest decorations. Returns None when another replica holds the lock."""
    cluster = cluster_uid()
    if not connection.scalar(text('SELECT pg_try_advisory_xact_lock(hashtextextended(:key,0))'), {'key': 'obs/gpu-allocations/' + cluster}):
        return None
    pods = {}
    if found:
        names = sorted({(item['namespace'], item['pod']) for item in found.values()})
        rows = connection.execute(text('''SELECT uid,namespace,name,namespace_uid,source_timestamp,data->'spec'->>'nodeName' AS node
            FROM resource_objects WHERE cluster_uid=:cluster AND resource='pods' AND deleted_at IS NULL
              AND (namespace,name) IN (SELECT * FROM unnest(CAST(:namespaces AS text[]),CAST(:names AS text[])))'''),
            {'cluster': cluster, 'namespaces': [n for n, _ in names], 'names': [p for _, p in names]}).mappings()
        pods = {(r['namespace'], r['name']): dict(r) for r in rows}
    resolved, unresolved = {}, 0
    for key, item in found.items():
        pod = pods.get((item['namespace'], item['pod']))
        at = datetime.fromtimestamp(item['stamp'], timezone.utc)
        if not pod or not pod['namespace_uid'] or (item['node'] and pod['node'] != item['node']) or (pod['source_timestamp'] and pod['source_timestamp'] > at):
            unresolved += 1
            continue
        resolved[key] = {**item, 'pod_uid': pod['uid'], 'namespace_uid': pod['namespace_uid'], 'at': at}
    open_rows = connection.execute(text('''SELECT allocation_id,gpu_uuid,partition_id,pod_uid,container_name,lower(valid_time) AS low,observed_at
        FROM gpu_allocations WHERE cluster_uid=:cluster AND source=:source AND upper_inf(valid_time) ORDER BY allocation_id FOR UPDATE'''),
        {'cluster': cluster, 'source': SOURCE}).mappings().all()
    closed = 0
    for row in open_rows:
        key = (row['gpu_uuid'], row['partition_id'])
        new = resolved.get(key)
        if new and (new['pod_uid'], new['container']) == (row['pod_uid'], row['container_name']):
            connection.execute(text('UPDATE gpu_allocations SET observed_at=:now,evidence_ref=:evidence WHERE allocation_id=:id'),
                               {'now': now, 'evidence': f"promql:{EVIDENCE_METRIC}@{new['stamp']:.3f}", 'id': row['allocation_id']})
            del resolved[key]
            continue
        # Closed at the last confirmed observation, or where the next owner was first seen.
        end = max(new['at'] if new else row['observed_at'], row['low'] + timedelta(microseconds=1))
        connection.execute(text("UPDATE gpu_allocations SET valid_time=tstzrange(lower(valid_time),:end,'[)') WHERE allocation_id=:id"),
                           {'end': end, 'id': row['allocation_id']})
        closed += 1
        if new and new['at'] < end:
            new['at'] = end
    for item in resolved.values():
        resource = f"nvidia.com/mig-{item['profile']}" if item['partition_id'] and item['profile'] else 'nvidia.com/gpu'
        connection.execute(text('''INSERT INTO gpu_allocations(cluster_uid,gpu_uuid,partition_id,mig_uuid,pod_uid,namespace_uid,container_name,
            resource_name,valid_time,source,observed_at,evidence_ref)
            VALUES (:cluster,:gpu,:partition,:mig,:pod,:namespace,:container,:resource,tstzrange(:at,NULL,'[)'),:source,:now,:evidence)'''),
            {'cluster': cluster, 'gpu': item['gpu_uuid'], 'partition': item['partition_id'], 'mig': item['mig_uuid'], 'pod': item['pod_uid'],
             'namespace': item['namespace_uid'], 'container': item['container'], 'resource': resource, 'at': item['at'], 'source': SOURCE,
             'now': now, 'evidence': f"promql:{EVIDENCE_METRIC}@{item['stamp']:.3f}"})
    checkpoint(connection, True, now, 'DECORATION_CONFLICT' if conflicts else 'POD_UNRESOLVED' if unresolved else None)
    return {'observed': len(found), 'opened': len(resolved), 'closed': closed, 'unresolved': unresolved, 'conflicts': conflicts}


class AllocationCollector:
    def __init__(self, database, tsdb):
        self.database, self.tsdb = database, tsdb
        self.task = None

    def _write(self, function, *args):
        with self.database.transaction() as connection:
            return function(connection, *args)

    async def run_once(self) -> dict | None:
        now = time.time()
        try:
            result = await self.tsdb.query(expression(), now)
        except ApiError as exc:
            if exc.status_code not in {429, 503}:
                raise
            # No evidence is not evidence of release: open intervals stay until a later successful read.
            await db_call(self._write, checkpoint, False, datetime.fromtimestamp(now, timezone.utc), 'SOURCE_UNAVAILABLE')
            return None
        found, conflicts = decorations(result.data['result'], now)
        return await db_call(self._write, sync, found, conflicts, datetime.fromtimestamp(now, timezone.utc))

    async def loop(self) -> None:
        while True:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except (ApiError, ValueError) as exc:
                log.warning('GPU allocation sync failed (%s)', type(exc).__name__)
            await asyncio.sleep(settings.ALLOCATION_SYNC_SECONDS)

    def start(self) -> None:
        if self.database.engine is not None and settings.ALLOCATION_SYNC_SECONDS and settings.CLUSTER_UID and self.task is None:
            self.task = asyncio.create_task(self.loop())

    async def stop(self) -> None:
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None


def read_current(database) -> tuple[dict[str, list[dict]], bool]:
    """Open, recently confirmed intervals by GPU and whether the derived source is fresh."""
    with database.transaction() as connection:
        # Like the GPU snapshot, a transient source failure keeps the last successful view for FRESH_SECONDS.
        fresh = connection.scalar(text('''SELECT last_success_at>=now()-make_interval(secs=>:fresh) FROM source_checkpoints
            WHERE cluster_uid=:cluster AND source='gpu_allocations' '''), {'cluster': cluster_uid(), 'fresh': FRESH_SECONDS})
        rows = connection.execute(text('''SELECT a.gpu_uuid,a.partition_id,a.mig_uuid,a.pod_uid,a.namespace_uid,a.container_name,a.resource_name,
                a.source,lower(a.valid_time) AS valid_from,a.observed_at,a.evidence_ref,p.name AS pod_name,p.namespace,r.workload_id,r.run_id
            FROM gpu_allocations a
            LEFT JOIN resource_objects p ON p.cluster_uid=a.cluster_uid AND p.resource='pods' AND p.uid=a.pod_uid
            LEFT JOIN resource_relations rel ON rel.cluster_uid=a.cluster_uid AND rel.child_uid=a.pod_uid AND rel.relation_type='run' AND upper_inf(rel.valid_time)
            LEFT JOIN workload_runs r ON r.run_id=rel.parent_uid AND r.cluster_uid=a.cluster_uid
            WHERE a.cluster_uid=:cluster AND upper_inf(a.valid_time) AND a.observed_at>=now()-make_interval(secs=>:fresh)
            ORDER BY a.gpu_uuid,a.partition_id LIMIT 5001'''), {'cluster': cluster_uid(), 'fresh': FRESH_SECONDS}).mappings().all()
    if len(rows) > 5000:
        raise ApiError(429, 'SERIES_LIMIT_EXCEEDED', 'current allocation limit exceeded')
    current = {}
    for row in rows:
        current.setdefault(row['gpu_uuid'], []).append(entry(row))
    return current, bool(fresh) or any(e['source'] in VERIFIED for entries in current.values() for e in entries)


def entry(row) -> dict:
    return {**{key: row[key] for key in ('partition_id', 'mig_uuid', 'pod_uid', 'namespace_uid', 'container_name', 'resource_name',
                                         'source', 'valid_from', 'observed_at', 'evidence_ref', 'workload_id', 'run_id')},
            'namespace': row.get('namespace'), 'pod_name': row.get('pod_name'),
            'valid_to': row.get('valid_to'), 'identity_status': 'EXACT' if row['source'] in VERIFIED else 'DERIVED'}


def field(entries: list[dict], available: bool) -> dict:
    if not available:
        return {'availability': 'absent', 'missing_reason': 'collector_unavailable', 'state': None, 'current': []}
    derived = any(e['source'] == SOURCE for e in entries) or not entries
    return {'availability': 'degraded' if derived else 'available', 'missing_reason': None,
            'state': 'allocated' if entries else 'unallocated', 'current': entries}


async def current(request, service) -> tuple[dict[str, list[dict]], bool]:
    # Tenant views keep the verified-ownership path (deps.tenant.gpu_grants); derived rows are administrator-only.
    if service.tenant_scoped or request.app.state.database.engine is None:
        return {}, False
    return await db_call(read_current, request.app.state.database)


def history(database, gpu_uuid: str, window, paging, verified_only: bool, grants: list[dict] | None,
            partition: str | None = None) -> tuple[list[dict], int]:
    params = {'cluster': cluster_uid(), 'gpu': gpu_uuid, 'start': window.start, 'end': window.end, 'verified': verified_only,
              'sources': list(VERIFIED), 'partition': partition,
              'grants': None if grants is None else json.dumps([{'namespace_uid': g['namespace_uid'], 'valid_from': g['valid_from'].isoformat()} for g in grants]),
              'limit': paging.limit, 'offset': (paging.page - 1) * paging.limit}
    conditions = '''a.cluster_uid=:cluster AND a.gpu_uuid=:gpu AND a.valid_time && tstzrange(:start,:end,'[]')
        AND (NOT :verified OR a.source=ANY(:sources)) AND (CAST(:grants AS jsonb) IS NULL OR EXISTS (SELECT 1 FROM jsonb_to_recordset(CAST(:grants AS jsonb)) AS g(namespace_uid text,valid_from timestamptz)
            WHERE g.namespace_uid=a.namespace_uid AND g.valid_from<=lower(a.valid_time)))
        AND (CAST(:partition AS text) IS NULL OR a.partition_id=:partition)'''
    with database.transaction() as connection:
        connection.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
        total = connection.scalar(text('SELECT count(*) FROM gpu_allocations a WHERE ' + conditions), params)
        rows = connection.execute(text('''SELECT a.*,lower(a.valid_time) AS valid_from,upper(a.valid_time) AS valid_to,p.name AS pod_name,p.namespace,
                run.workload_id,run.run_id
            FROM gpu_allocations a LEFT JOIN resource_objects p ON p.cluster_uid=a.cluster_uid AND p.resource='pods' AND p.uid=a.pod_uid
            LEFT JOIN LATERAL (SELECT r.workload_id,r.run_id FROM resource_relations rel
                JOIN workload_runs r ON r.run_id=rel.parent_uid AND r.cluster_uid=rel.cluster_uid
                WHERE rel.cluster_uid=a.cluster_uid AND rel.child_uid=a.pod_uid AND rel.relation_type='run' AND rel.valid_time && a.valid_time
                ORDER BY rel.relation_id DESC LIMIT 1) run ON true
            WHERE ''' + conditions + ' ORDER BY lower(a.valid_time) DESC,a.allocation_id LIMIT :limit OFFSET :offset'), params).mappings().all()
    return [entry(dict(row)) for row in rows], total

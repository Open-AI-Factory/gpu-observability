"""UID-based workload projection and tenant-scoped PostgreSQL reads."""

import json
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid5

from fastapi import Depends, Request
from sqlalchemy import text

from app import settings
from app.deps.tenant import Access, get_access
from app.schemas.errors import ApiError
from app.services.gpus import cluster_uid
from app.services.lifecycle import infer, REASONS
from app.schemas.catalog import WORKLOAD_STATUS

# Persisted identity namespace: never change after the first issued projection.
NS_GPUORC = UUID('3fa35d30-438f-5e1b-9393-1cc8b58c2344')
FINITE = {'Job', 'PyTorchJob', 'TFJob', 'TrainJob', 'RayJob', 'PodGroup', 'Trial'}
SERVICES = {'Deployment', 'StatefulSet', 'DaemonSet', 'InferenceService', 'Service'}
GENERATIONS = {'ReplicaSet', 'Revision', 'ControllerRevision'}
KINDS = FINITE | SERVICES | GENERATIONS | {'Pod', 'CronJob', 'Configuration', 'Notebook', 'RayCluster', 'VirtualMachine', 'VirtualMachineInstance'}
PRIMARY_TYPES = {'TRAINING', 'INFERENCE', 'FINE_TUNING', 'DISTRIBUTED_TRAINING', 'BATCH_INFERENCE',
                 'REALTIME_INFERENCE', 'LLM_SERVING', 'IMAGE_PROCESSING', 'DATA_PREPROCESSING', 'UNKNOWN'}
STATES = frozenset(WORKLOAD_STATUS)


def owner_summary(row):
    return {key: row[key] for key in ('uid', 'kind', 'name', 'api_version')}


def identity(row, objects):
    chain, seen = [], set()
    while True:
        if row['uid'] in seen or len(chain) >= 32:
            raise ValueError('OWNER_CHAIN_CYCLE')
        seen.add(row['uid'])
        chain.append(row)
        refs = [r for r in row['data']['metadata'].get('ownerReferences', []) if r.get('controller') is True]
        if not refs:
            break
        if len(refs) != 1:
            raise ValueError('OWNER_CHAIN_AMBIGUOUS')
        ref = refs[0]
        parent = objects.get(ref.get('uid'))
        if not parent:
            raise ValueError('OWNER_CHAIN_MISSING')
        if (parent['namespace_uid'] != row['namespace_uid'] or parent['kind'] != ref.get('kind')
                or parent['name'] != ref.get('name') or parent['api_version'].split('/')[0] != ref.get('apiVersion', '').split('/')[0]):
            raise ValueError('OWNER_CHAIN_CONFLICT')
        row = parent
    top = chain[-1]
    if top['kind'] not in KINDS:
        raise ValueError('OWNER_KIND_UNSUPPORTED')
    labels = {}
    for key in ('gpuorc.io/workload-id', 'gpuorc.io/run-id'):
        values = {r['data']['metadata'].get('labels', {}).get(key) for r in (chain[0], top)} - {None}
        if len(values) > 1 or any(not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}', value) for value in values):
            raise ValueError('ISSUED_ID_CONFLICT')
        labels[key] = next(iter(values), None)
    wid = labels['gpuorc.io/workload-id'] or str(uuid5(NS_GPUORC,
        f"{top['cluster_uid']}/{top['namespace_uid']}/{top['kind']}/{top['name']}"))
    identity_source = 'issued' if labels['gpuorc.io/workload-id'] else 'derived_pod_name' if top['kind'] == 'Pod' else 'derived_owner_name'
    run_id, run_source = labels['gpuorc.io/run-id'], 'issued'
    if not run_id:
        if top['kind'] in FINITE:
            run_id, run_source = top['uid'], 'owner_uid'
        elif top['kind'] == 'CronJob' and any(r['kind'] == 'Job' for r in chain):
            run_id, run_source = next(r['uid'] for r in chain if r['kind'] == 'Job'), 'owner_uid'
        elif top['kind'] in SERVICES and any(r['kind'] in GENERATIONS for r in chain):
            run_id, run_source = next(r['uid'] for r in chain if r['kind'] in GENERATIONS), 'revision_uid'
        elif chain[0]['kind'] == 'Pod':
            run_id, run_source = chain[0]['uid'], 'fallback_pod_uid'
            revision_name = chain[0]['data']['metadata'].get('labels', {}).get('controller-revision-hash')
            revisions = [r for r in objects.values() if revision_name and r['kind'] == 'ControllerRevision'
                         and (r['name'] == revision_name or r['data']['metadata'].get('labels', {}).get('controller-revision-hash') == revision_name)
                         and r['namespace_uid'] == top['namespace_uid'] and any(ref.get('uid') == top['uid'] and ref.get('controller')
                         and ref.get('kind') == top['kind'] and ref.get('name') == top['name']
                         and ref.get('apiVersion', '').split('/')[0] == top['api_version'].split('/')[0]
                         for ref in r['data']['metadata'].get('ownerReferences', []))]
            if top['kind'] in {'StatefulSet', 'DaemonSet'} and len(revisions) == 1:
                run_id, run_source = revisions[0]['uid'], 'revision_uid'
        elif chain[0]['kind'] in GENERATIONS and top['kind'] in GENERATIONS:
            run_id, run_source = chain[0]['uid'], 'revision_uid'
        else:
            run_id, run_source = None, 'absent'
    return wid, identity_source, run_id, run_source, chain


def project_workloads(connection, cluster, namespaces, observed):
    if namespaces == []:
        return
    connection.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'), {'key': 'obs/workload-identity'})
    params = {'cluster': cluster, 'namespaces': namespaces}
    scope = ' AND namespace_uid=ANY(:namespaces)' if namespaces is not None else ''
    rows = connection.execute(text('SELECT * FROM resource_objects WHERE cluster_uid=:cluster' + scope +
        " AND namespace_uid IS NOT NULL AND resource NOT IN ('services','events','namespaces') LIMIT 20001"), params).mappings().all()
    if len(rows) > 20000:
        raise ValueError('workload projection object limit')
    objects = {r['uid']: dict(r) for r in rows}
    findings, groups, represented, resolved = [], {}, set(), {}
    candidates = sorted((r for r in objects.values() if r['kind'] in KINDS), key=lambda r: (r['kind'] != 'Pod', r['uid']))
    for candidate in candidates:
        try:
            resolved[candidate['uid']] = identity(candidate, objects)
        except ValueError as exc:
            findings.append({'uid': candidate['uid'], 'namespace_uid': candidate['namespace_uid'], 'code': str(exc)})
    identities = {'workloads': sorted({r[0] for r in resolved.values()}), 'runs': sorted({r[2] for r in resolved.values() if r[2]})}
    existing = {r['workload_id']: dict(r) for r in connection.execute(text('SELECT workload_id,cluster_uid,namespace_uid FROM workloads WHERE workload_id=ANY(:workloads)'), identities).mappings()}
    existing_runs = {r['run_id']: r['workload_id'] for r in connection.execute(text('SELECT run_id,workload_id FROM workload_runs WHERE run_id=ANY(:runs)'), identities).mappings()}
    for candidate in candidates:
        if candidate['uid'] not in resolved or candidate['uid'] in represented and candidate['kind'] not in GENERATIONS:
            continue
        try:
            wid, source, run_id, run_source, chain = resolved[candidate['uid']]
            top = chain[-1]
            created = top['source_timestamp']
            if not created or created > observed:
                raise ValueError('SOURCE_TIMESTAMP_INVALID')
            previous = existing.get(wid)
            if previous and (previous['cluster_uid'], previous['namespace_uid']) != (cluster, top['namespace_uid']):
                raise ValueError('WORKLOAD_ID_COLLISION')
            if run_id in existing_runs and existing_runs[run_id] != wid:
                raise ValueError('RUN_ID_COLLISION')
            represented.update(r['uid'] for r in chain[1:])
            existing[wid] = {'cluster_uid': cluster, 'namespace_uid': top['namespace_uid']}
            if run_id:
                existing_runs[run_id] = wid
            group = groups.setdefault(wid, {'top': top, 'source': source, 'runs': {}})
            if (top['source_timestamp'], top['uid']) > (group['top']['source_timestamp'], group['top']['uid']):
                group['top'] = top
            if run_id:
                generation = objects.get(run_id) or top
                run = group['runs'].setdefault(run_id, {'source': run_source, 'top': top, 'generation': generation, 'pods': {}, 'objects': {}})
                run['objects'].update({r['uid']: r for r in chain})
                run['objects'][generation['uid']] = generation
                if candidate['kind'] == 'Pod':
                    run['pods'][candidate['uid']] = candidate
        except ValueError as exc:
            findings.append({'uid': candidate['uid'], 'namespace_uid': candidate['namespace_uid'], 'code': str(exc)})
    previous_runs = {r['run_id']: dict(r) for r in connection.execute(text(
        'SELECT * FROM workload_runs WHERE cluster_uid=:cluster' + scope), params).mappings()}
    event_rows = connection.execute(text('''SELECT DISTINCT ON (involved_uid,reason) * FROM workload_events
        WHERE cluster_uid=:cluster AND source_timestamp>=:since''' + scope +
        ' ORDER BY involved_uid,reason,source_timestamp DESC,sequence DESC LIMIT 20001'),
        {**params, 'since': observed - timedelta(seconds=120)}).mappings().all()
    if len(event_rows) > 20000:
        raise ValueError('lifecycle event limit')
    decisions = {}
    workloads, runs, relations = [], [], {}
    for wid, group in groups.items():
        top, label = group['top'], group['top']['data']['metadata'].get('labels', {})
        primary = label.get('gpuorc.io/primary-type', 'UNKNOWN')
        primary = primary if primary in PRIMARY_TYPES else 'UNKNOWN'
        latest = None
        for rid, run in group['runs'].items():
            pods = list(run['pods'].values())
            generation = run['generation']
            submitted = generation['source_timestamp'] or top['source_timestamp']
            execution_owner = generation
            decision = infer(execution_owner, pods, event_rows, observed)
            decisions[rid] = decision
            state = decision['status']
            summaries = []
            for pod in sorted(pods, key=lambda p: p['uid']):
                data = pod['data']
                statuses = {c['name']: c for c in data.get('status', {}).get('containerStatuses', [])}
                containers = [{'name': c['name'], 'image': c.get('image'), 'container_id': statuses.get(c['name'], {}).get('containerID'),
                    'restart_ordinal': statuses.get(c['name'], {}).get('restartCount'), 'resources': c.get('resources', {})}
                    for c in data.get('spec', {}).get('containers', [])]
                summaries.append({'pod_uid': pod['uid'], 'name': pod['name'], 'node_name': data.get('spec', {}).get('nodeName'),
                    'phase': data.get('status', {}).get('phase'), 'created_at': pod['source_timestamp'].isoformat() if pod['source_timestamp'] else None,
                    'observed_at': pod['observed_at'].isoformat(), 'deleted_at': pod['deleted_at'].isoformat() if pod['deleted_at'] else None,
                    'containers': containers})
                if not pod['deleted_at']:
                    relations[(pod['uid'], 'run')] = (rid, pod['namespace_uid'])
            for obj in run['objects'].values():
                for ref in obj['data']['metadata'].get('ownerReferences', []):
                    if ref.get('controller') and ref.get('uid') in run['objects'] and not obj['deleted_at']:
                        relations[(obj['uid'], 'owner')] = (ref['uid'], obj['namespace_uid'])
            meta = {'owner': owner_summary(run['top']), 'generation_uid': generation['uid'],
                    'owner_chain': [owner_summary(r) for r in sorted(run['objects'].values(), key=lambda r: r['uid']) if r['kind'] != 'Pod'],
                    'resource_uids': sorted(run['objects']), 'pods': summaries,
                    'reason_codes': ['STATUS_PHASE_ONLY', 'HISTORY_NOT_AVAILABLE']}
            if len(pods) > 1000 or len(json.dumps(meta).encode()) > settings.BACKEND_MAX_BYTES:
                raise ValueError('workload run projection size limit')
            entry = {'id': rid, 'workload': wid, 'cluster': cluster, 'namespace': top['namespace_uid'], 'source': run['source'],
                     'status': state, 'submitted': submitted, 'observed': max(r['observed_at'] for r in run['objects'].values()),
                     'retry': sum(c.get('restartCount', 0) for p in pods for c in p['data'].get('status', {}).get('containerStatuses', [])),
                     'data': json.dumps(meta)}
            runs.append(entry)
            if latest is None or (submitted, rid) > (latest['submitted'], latest['id']):
                latest = entry
        data = {'owner': owner_summary(top), 'slo_class': label.get('gpuorc.io/slo-class', 'unspecified'),
                'classification_source': 'declared' if primary != 'UNKNOWN' else 'absent',
                'reason_codes': ['STATUS_PHASE_ONLY', 'HISTORY_NOT_AVAILABLE']}
        workloads.append({'id': wid, 'cluster': cluster, 'namespace_uid': top['namespace_uid'], 'namespace': top['namespace'],
            'name': top['name'], 'kind': top['kind'], 'owner': top['uid'], 'source': group['source'], 'primary': primary,
            'platform': label.get('gpuorc.io/platform-type'), 'status': latest['status'] if latest else None,
            'submitted': latest['submitted'] if latest else top['source_timestamp'], 'latest': latest['id'] if latest else None,
            'data': json.dumps(data), 'observed': max(top['observed_at'], latest['observed'] if latest else top['observed_at']), 'deleted': top['deleted_at']})
    if workloads:
        connection.execute(text('''INSERT INTO workloads(workload_id,cluster_uid,namespace_uid,namespace,name,kind,owner_uid,
            identity_source,primary_type,platform_type,status,submitted_at,latest_run_id,data,observed_at,deleted_at)
            VALUES (:id,:cluster,:namespace_uid,:namespace,:name,:kind,:owner,:source,:primary,:platform,:status,:submitted,:latest,CAST(:data AS jsonb),:observed,:deleted)
            ON CONFLICT(workload_id) DO UPDATE SET name=excluded.name,kind=excluded.kind,owner_uid=excluded.owner_uid,
              identity_source=excluded.identity_source,primary_type=excluded.primary_type,platform_type=excluded.platform_type,
              status=CASE WHEN excluded.latest_run_id IS NULL THEN NULL ELSE workloads.status END,
              reason=CASE WHEN excluded.latest_run_id IS NULL THEN NULL ELSE workloads.reason END,
              submitted_at=excluded.submitted_at,latest_run_id=excluded.latest_run_id,
              data=excluded.data || (workloads.data - ARRAY['owner','slo_class','classification_source']),
              observed_at=excluded.observed_at,deleted_at=excluded.deleted_at
              WHERE workloads.cluster_uid=excluded.cluster_uid AND workloads.namespace_uid=excluded.namespace_uid
                AND (workloads.name,workloads.kind,workloads.owner_uid,workloads.identity_source,workloads.primary_type,
                     workloads.platform_type,workloads.submitted_at,workloads.latest_run_id,workloads.observed_at,workloads.deleted_at,
                     workloads.data - ARRAY['reason_codes','lifecycle_rule_version'])
                  IS DISTINCT FROM (excluded.name,excluded.kind,excluded.owner_uid,excluded.identity_source,excluded.primary_type,
                     excluded.platform_type,excluded.submitted_at,excluded.latest_run_id,excluded.observed_at,excluded.deleted_at,
                     excluded.data - 'reason_codes')'''), workloads)
    if runs:
        connection.execute(text('''INSERT INTO workload_runs(run_id,workload_id,cluster_uid,namespace_uid,identity_source,status,submitted_at,retry_count,data,observed_at)
            VALUES (:id,:workload,:cluster,:namespace,:source,:status,:submitted,:retry,CAST(:data AS jsonb),:observed)
            ON CONFLICT(run_id) DO UPDATE SET
              data=excluded.data || (workload_runs.data - ARRAY['owner','generation_uid','owner_chain','resource_uids','pods']),
              observed_at=excluded.observed_at
              WHERE workload_runs.workload_id=excluded.workload_id AND workload_runs.cluster_uid=excluded.cluster_uid
                AND workload_runs.namespace_uid=excluded.namespace_uid
                AND (workload_runs.observed_at,workload_runs.data - ARRAY['reason_codes','lifecycle_rule_version','retry_count_source','identity_alias_for','identity_excluded_reason'])
                  IS DISTINCT FROM (excluded.observed_at,excluded.data - 'reason_codes')'''), runs)
    old = connection.execute(text("SELECT * FROM resource_relations WHERE cluster_uid=:cluster AND upper_inf(valid_time) AND relation_type IN ('owner','run')" + scope), params).mappings().all()
    active = set()
    for relation in old:
        key = (relation['child_uid'], relation['relation_type'])
        if key in relations and relations[key][0] == relation['parent_uid']:
            active.add(key)
        else:
            connection.execute(text('UPDATE resource_relations SET valid_time=tstzrange(lower(valid_time),:now,\'[)\') WHERE relation_id=:id'), {'now': observed, 'id': relation['relation_id']})
    new = [{'cluster': cluster, 'child': key[0], 'type': key[1], 'parent': value[0], 'namespace': value[1], 'now': observed}
           for key, value in relations.items() if key not in active]
    if new:
        connection.execute(text('''INSERT INTO resource_relations(cluster_uid,child_uid,parent_uid,relation_type,namespace_uid,valid_time,source,observed_at)
            VALUES (:cluster,:child,:parent,:type,:namespace,tstzrange(:now,NULL,'[)'),'kubernetes',:now)'''), new)
    # A provisional Pod ID resolving to a known service revision is the same execution.
    aliases = [{'cluster': cluster, 'pod': child, 'run': value[0]} for (child, kind), value in relations.items() if kind == 'run' and child != value[0]]
    if aliases:
        connection.execute(text('''UPDATE workload_runs old SET data=old.data || jsonb_build_object('identity_alias_for',canonical.run_id)
            FROM workload_runs canonical WHERE old.cluster_uid=:cluster AND old.run_id=:pod AND canonical.run_id=:run
                AND old.identity_source='fallback_pod_uid' AND canonical.identity_source='revision_uid'
                AND old.workload_id=canonical.workload_id AND old.namespace_uid=canonical.namespace_uid
                AND old.data->'owner'->>'uid'=canonical.data->'owner'->>'uid'
                AND old.data->>'identity_alias_for' IS DISTINCT FROM canonical.run_id ''') , aliases)
    # Retain earlier projection artifacts for audit, but do not count VM/Notebook spec snapshots as executions.
    connection.execute(text('''UPDATE workload_runs SET data=data || '{"identity_excluded_reason":"NOT_A_RUN_GENERATION"}'::jsonb
        WHERE cluster_uid=:cluster AND identity_source='revision_uid' AND jsonb_array_length(data->'pods')=0
            AND data->>'identity_excluded_reason' IS DISTINCT FROM 'NOT_A_RUN_GENERATION'
            AND data->'owner'->>'kind' NOT IN ('Deployment','StatefulSet','DaemonSet','InferenceService','Service','ReplicaSet','Revision','ControllerRevision')''' + scope), params)
    from app.repositories.lifecycle import persist_lifecycle
    persist_lifecycle(connection, cluster, decisions, previous_runs, observed)
    connection.execute(text("UPDATE metadata_consistency_findings SET closed_at=:now WHERE cluster_uid=:cluster AND details->>'component'='identity'" + scope), {**params, 'now': observed})
    for finding in findings:
        connection.execute(text('''INSERT INTO metadata_consistency_findings(finding_id,cluster_uid,namespace_uid,source_uid,code,observed_at,details)
            VALUES (:id,:cluster,:namespace_uid,:uid,:code,:now,'{"component":"identity"}')
            ON CONFLICT(finding_id) DO UPDATE SET observed_at=excluded.observed_at,closed_at=NULL'''),
            {**finding, 'id': str(uuid5(NS_GPUORC, cluster + '/' + finding['uid'] + '/' + finding['code'])), 'cluster': cluster, 'now': observed})


class WorkloadStore:
    def __init__(self, database, access: Access):
        self.database, self.access = database, access

    def namespaces(self, window=None):
        if self.access.admin:
            return None
        values = self.access.namespaces
        if window:
            values = [n for n in values if self.access.permits(n, window.start, window.end)]
        if not values:
            raise ApiError(403, 'TENANT_ACCESS_DENIED', 'time range is outside the tenant scope')
        return values

    def records(self, table, *, key=None, value=None, window=None, filters=None, paging=None, sort='-submitted_at', include_aliases=False):
        if table not in {'workloads', 'workload_runs'}:
            raise ValueError('unsupported workload table')
        params = {'cluster': cluster_uid(), 'namespaces': self.namespaces(window)}
        where = ['cluster_uid=:cluster']
        if table == 'workload_runs':
            where.append("NOT (data ? 'identity_excluded_reason')")
            if not include_aliases:
                where.append("NOT (data ? 'identity_alias_for')")
        if params['namespaces'] is not None:
            where.append('namespace_uid=ANY(:namespaces)')
            where.append('''EXISTS (SELECT 1 FROM jsonb_to_recordset(CAST(:grants AS jsonb))
                AS grant_scope(namespace_uid text,valid_from timestamptz)
                WHERE grant_scope.namespace_uid=''' + table + '.namespace_uid AND grant_scope.valid_from<=submitted_at)')
            params['grants'] = json.dumps([{'namespace_uid': g['namespace_uid'], 'valid_from': g['valid_from'].isoformat()} for g in self.access.grants])
        if key:
            if key not in {'workload_id', 'run_id'}:
                raise ValueError('unsupported workload key')
            where.append(key + '=:value')
            params['value'] = value
        if window:
            where.append('submitted_at>=:start AND submitted_at<=:end')
            params.update(start=window.start, end=window.end)
        for name, val in (filters or {}).items():
            if val is None:
                continue
            if name == 'workload_id':
                where.append('workload_id=ANY(:workload_id)')
                params[name] = sorted(set(val))
            else:
                if name not in {'namespace', 'status', 'reason', 'primary_type', 'platform_type', 'kind'}:
                    raise ValueError('unsupported workload filter')
                where.append(name + '=:' + name)
                params[name] = val
        column = sort.lstrip('-')
        if column not in {'submitted_at', 'name'} or table == 'workload_runs' and column == 'name':
            raise ApiError(400, 'INVALID_PARAMETER', 'unsupported sort')
        order = column + (' DESC' if sort.startswith('-') else ' ASC') + (',workload_id' if table == 'workloads' else ',run_id')
        clause = ' AND '.join(where)
        with self.database.transaction() as connection:
            connection.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            total = connection.scalar(text(f'SELECT count(*) FROM {table} WHERE {clause}'), params)
            params.update(limit=paging.limit if paging else 501, offset=(paging.page - 1) * paging.limit if paging else 0)
            rows = connection.execute(text(f'SELECT * FROM {table} WHERE {clause} ORDER BY {order} LIMIT :limit OFFSET :offset'), params).mappings().all()
        return [dict(row) for row in rows], total

    def one(self, table, key, value):
        rows, _ = self.records(table, key=key, value=value, include_aliases=table == 'workload_runs')
        if not rows:
            raise ApiError(404 if self.access.admin else 403, 'WORKLOAD_NOT_FOUND' if self.access.admin else 'TENANT_ACCESS_DENIED', 'resource is not available in this scope')
        row = rows[0]
        target = row['data'].get('identity_alias_for') if table == 'workload_runs' else None
        if target:
            canonical, _ = self.records(table, key='run_id', value=target)
            if not canonical:
                raise ApiError(503, 'IDENTITY_AMBIGUOUS', 'canonical run identity is unavailable')
            row = {**canonical[0], 'requested_run_id': value}
        return row

    def allocations(self, workload_ids, run_id=None):
        if not workload_ids:
            return []
        with self.database.transaction() as connection:
            rows = connection.execute(text('''SELECT a.gpu_uuid,a.partition_id,a.mig_uuid,a.pod_uid,a.container_name,
                (a.partition_id='' AND a.mig_uuid IS NULL AND a.evidence_ref<>'' AND NOT EXISTS
                    (SELECT 1 FROM gpu_allocations other WHERE other.cluster_uid=a.cluster_uid AND other.gpu_uuid=a.gpu_uuid
                        AND other.allocation_id<>a.allocation_id AND other.valid_time && a.valid_time)) AS exclusive_physical,
                a.namespace_uid,a.source,a.observed_at,a.evidence_ref,r.workload_id,r.run_id,
                LEAST(upper(a.valid_time * rel.valid_time),p.deleted_at,n.deleted_at,
                    CASE WHEN upper_inf(a.valid_time) THEN a.observed_at+interval '120 seconds' END) AS attribution_valid_to,
                lower(a.valid_time * rel.valid_time) AS valid_from,upper(a.valid_time * rel.valid_time) AS valid_to
                FROM gpu_allocations a JOIN resource_relations rel ON rel.cluster_uid=a.cluster_uid
                    AND rel.child_uid=a.pod_uid AND rel.namespace_uid=a.namespace_uid AND rel.relation_type='run'
                    AND rel.valid_time && a.valid_time
                JOIN workload_runs r ON r.run_id=rel.parent_uid AND r.cluster_uid=a.cluster_uid AND r.namespace_uid=a.namespace_uid
                JOIN resource_objects p ON p.cluster_uid=a.cluster_uid AND p.resource='pods' AND p.uid=a.pod_uid AND p.namespace_uid=a.namespace_uid
                JOIN resource_objects n ON n.cluster_uid=a.cluster_uid AND n.resource='namespaces' AND n.uid=a.namespace_uid
                WHERE a.cluster_uid=:cluster AND r.workload_id=ANY(:ids)
                    AND (CAST(:run AS text) IS NULL OR r.run_id=:run OR r.data->>'identity_alias_for'=:run)
                    AND (a.run_id IS NULL OR a.run_id=r.run_id) AND (a.workload_id IS NULL OR a.workload_id=r.workload_id)
                    AND (:admin OR a.source IN ('podresources','operator_verified'))
                    AND (:admin OR EXISTS (SELECT 1 FROM jsonb_to_recordset(CAST(:grants AS jsonb))
                        AS g(namespace_uid text,valid_from timestamptz)
                        WHERE g.namespace_uid=r.namespace_uid AND g.valid_from<=r.submitted_at))
                ORDER BY valid_from,a.allocation_id LIMIT 1001'''),
                {'cluster': cluster_uid(), 'ids': workload_ids, 'run': run_id, 'admin': self.access.admin,
                 'grants': json.dumps([{'namespace_uid': g['namespace_uid'], 'valid_from': g['valid_from'].isoformat()} for g in self.access.grants])}).mappings().all()
        if len(rows) > 1000:
            raise ApiError(429, 'SERIES_LIMIT_EXCEEDED', 'allocation interval limit exceeded')
        return [dict(row) for row in rows]

    def quality(self, sources=('pods', 'namespaces')):
        with self.database.transaction() as connection:
            rows = connection.execute(text("SELECT available,synced,observed_at,gap_since FROM source_checkpoints WHERE cluster_uid=:cluster AND source=ANY(:sources)"), {'cluster': cluster_uid(), 'sources': list(sources)}).mappings().all()
            clause = '' if self.access.admin else ' AND namespace_uid=ANY(:namespaces)'
            findings = connection.execute(text('SELECT code,bool_or(closed_at IS NULL) AS active FROM metadata_consistency_findings WHERE cluster_uid=:cluster' + clause + ' GROUP BY code'),
                {'cluster': cluster_uid(), 'namespaces': self.access.namespaces}).mappings().all()
        reasons = {'HISTORY_INCOMPLETE'}
        now = datetime.now(timezone.utc)
        stale = len(rows) != len(sources) or any(not r['available'] or not r['synced'] or not r['observed_at'] or (now-r['observed_at']).total_seconds() > 120 for r in rows)
        if stale:
            reasons.add('SOURCE_UNAVAILABLE')
        if any(r['gap_since'] for r in rows):
            reasons.add('HISTORY_GAP')
        if any(r['code'] != 'PROJECTION_FAILED' and r['active'] for r in findings):
            reasons.add('IDENTITY_AMBIGUOUS')
        if any(r['code'] == 'PROJECTION_FAILED' for r in findings):
            reasons.add('HISTORY_GAP')
        if any(r['code'] == 'PROJECTION_FAILED' and r['active'] for r in findings):
            stale = True
            reasons.add('PROJECTION_FAILED')
        return 'stale' if stale else 'partial', sorted(reasons)


def get_workload_store(request: Request, access: Access = Depends(get_access)) -> WorkloadStore:
    return WorkloadStore(request.app.state.database, access)

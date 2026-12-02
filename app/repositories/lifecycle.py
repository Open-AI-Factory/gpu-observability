"""Append-only lifecycle facts and stable, tenant-scoped history queries."""

import json
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import text

from app.deps.cursor import cursor_window, encode, snapshot
from app.schemas.errors import ApiError
from app.services.lifecycle import TERMINAL, earliest


def persist_lifecycle(connection, cluster, decisions, previous, observed):
    if not decisions:
        return
    phase_order = {'Pending': 0, 'ResourceWait': 0, 'Scheduled': 1, 'Initializing': 2, 'Running': 3}
    ids = list(decisions)
    rows = connection.execute(text('SELECT * FROM workload_runs WHERE cluster_uid=:cluster AND run_id=ANY(:ids)'),
                              {'cluster': cluster, 'ids': ids}).mappings().all()
    last = {r['run_id']: r for r in connection.execute(text('''SELECT DISTINCT ON (run_id) * FROM workload_status_history
        WHERE cluster_uid=:cluster AND run_id=ANY(:ids) AND coalesce((quality->>'applied_to_current')::boolean,true)
        ORDER BY run_id,observed_at DESC,sequence DESC'''),
        {'cluster': cluster, 'ids': ids}).mappings()}
    aliases = connection.execute(text("SELECT * FROM workload_runs WHERE cluster_uid=:cluster AND data->>'identity_alias_for'=ANY(:ids)"),
                                 {'cluster': cluster, 'ids': ids}).mappings().all()
    updates, histories = [], []
    for row in rows:
        if row['data'].get('identity_alias_for') or row['data'].get('identity_excluded_reason'):
            continue
        rid, old, decision = row['run_id'], previous.get(row['run_id']), decisions[row['run_id']]
        prior = last.get(rid)
        flags = set(decision['reason_codes']) | {'HISTORY_INCOMPLETE'}
        if not prior:
            flags.add('INITIAL_SNAPSHOT')
        late = prior is not None and decision['source_timestamp'] < prior['source_timestamp']
        if late:
            flags.add('OUT_OF_ORDER')
            if (observed-decision['source_timestamp']).total_seconds() > 30:
                flags.add('LATE_ARRIVAL')
        # A confirmed terminal owner condition supersedes an estimated nonterminal observation.
        pod_eviction = old and old['status'] == 'Evicted' and old['data']['owner']['kind'] != 'Pod'
        new_attempt = prior and {'RETRY_PENDING', 'TIMESTAMP_ESTIMATED'} <= set(prior['quality']['reason_codes']) \
            and decision['source_uid'] != prior['source_uid'] and decision['status'] in {'Scheduled', 'Initializing', 'Running'}
        confirmed_progress = prior and 'TIMESTAMP_ESTIMATED' in prior['quality']['reason_codes'] \
            and not {'TIMESTAMP_ESTIMATED', 'TIMESTAMP_INVALID'} & flags \
            and phase_order.get(decision['status'], -1) > phase_order.get(prior['status'], 4)
        keep = old and not pod_eviction and old['data'].get('lifecycle_rule_version') == 'lifecycle.v1' and (
            late and not (new_attempt or confirmed_progress) and decision['status'] is not None and decision['status'] not in TERMINAL or old['status'] in TERMINAL)
        state = old['status'] if keep else decision['status']
        reason = old['reason'] if keep else decision['reason']
        if decision['status'] is not None and (not prior or (prior['status'], prior['reason']) != (decision['status'], decision['reason'])):
            event_id = str(uuid5(NAMESPACE_URL, '/'.join([cluster, rid, decision['source_uid'], decision['resource_version'],
                decision['status'], decision['reason'] or '', 'lifecycle.v1'])))
            if confirmed_progress:
                # Preserve an earlier rejected fact while recording its corrected application.
                event_id = str(uuid5(NAMESPACE_URL, event_id + '/confirmed-progress'))
            quality = {'rule_version': 'lifecycle.v1', 'reason_codes': sorted(flags), 'previous_status': prior['status'] if prior else None,
                       'previous_status_basis': 'observed_applied',
                       'applied_to_current': not bool(keep) or (old['status'],old['reason']) == (decision['status'],decision['reason']),
                       'severity': 'warning' if decision['reason'] or decision['status'] in {'Failed','Evicted'} else 'info'}
            histories.append({'id': event_id, 'cluster': cluster, 'workload': row['workload_id'], 'run': rid,
                'namespace': row['namespace_uid'], 'status': decision['status'], 'reason': decision['reason'],
                'uid': decision['source_uid'], 'version': decision['resource_version'], 'stamp': decision['source_timestamp'],
                'observed': observed, 'quality': json.dumps(quality)})
        related = [a for a in aliases if a['data']['identity_alias_for'] == rid and a['namespace_uid'] == row['namespace_uid'] and a['workload_id'] == row['workload_id']]
        scheduled = earliest([old['first_scheduled_at'] if old else None, decision['first_scheduled_at'], *[a['first_scheduled_at'] for a in related]])
        running = earliest([old['first_running_at'] if old else None, decision['first_running_at'], *[a['first_running_at'] for a in related]])
        if running is not None:
            flags.discard('FIRST_RUNNING_UNVERIFIED')
        completed = (old['completed_at'] or (decision['completed_at'] if old['status'] == decision['status'] else None)) if keep else decision['completed_at']
        valid = lambda value: value if value is not None and row['submitted_at'] <= value <= observed else None
        data = {**row['data'], 'reason_codes': sorted(flags), 'lifecycle_rule_version': 'lifecycle.v1',
                'retry_count_source': decision['retry_count_source']}
        updates.append({'run': rid, 'status': state, 'reason': reason, 'scheduled': valid(scheduled), 'running': valid(running),
            'completed': valid(completed), 'retry': max(old['retry_count'] if old else 0, decision['retry_count']), 'data': json.dumps(data)})
    if histories:
        connection.execute(text('''INSERT INTO workload_status_history(event_id,cluster_uid,workload_id,run_id,namespace_uid,
            status,reason,source,source_uid,resource_version,source_timestamp,observed_at,quality)
            VALUES (:id,:cluster,:workload,:run,:namespace,:status,:reason,'kubernetes',:uid,:version,:stamp,:observed,CAST(:quality AS jsonb))
            ON CONFLICT(event_id) DO NOTHING'''), histories)
    if updates:
        connection.execute(text('''UPDATE workload_runs SET status=:status,reason=:reason,first_scheduled_at=:scheduled,
            first_running_at=:running,completed_at=:completed,retry_count=:retry,data=CAST(:data AS jsonb) WHERE run_id=:run
            AND (status,reason,first_scheduled_at,first_running_at,completed_at,retry_count,data)
              IS DISTINCT FROM (:status,:reason,:scheduled,:running,:completed,:retry,CAST(:data AS jsonb))'''), updates)
        connection.execute(text('''UPDATE workloads w SET status=r.status,reason=r.reason,
            data=w.data || jsonb_build_object('reason_codes',r.data->'reason_codes','lifecycle_rule_version','lifecycle.v1')
            FROM workload_runs r WHERE r.cluster_uid=:cluster AND r.run_id=ANY(:ids) AND w.latest_run_id=r.run_id AND w.workload_id=r.workload_id
            AND (w.status,w.reason,w.data->'reason_codes',w.data->>'lifecycle_rule_version')
              IS DISTINCT FROM (r.status,r.reason,r.data->'reason_codes','lifecycle.v1')'''),
            {'cluster': cluster, 'ids': ids})


class LifecycleStore:
    def __init__(self, store, workload_id, run_id=None, window=None, latest=False):
        self.store = store
        self.workload = store.one('workloads', 'workload_id', workload_id)
        selected = run_id or (self.workload['latest_run_id'] if latest else None)
        self.run = store.one('workload_runs', 'run_id', selected) if selected else None
        if self.run and self.run['workload_id'] != workload_id:
            raise ApiError(404 if store.access.admin else 403, 'RUN_NOT_FOUND' if store.access.admin else 'TENANT_ACCESS_DENIED', 'run is not available in this workload')
        self.params = {'cluster': self.workload['cluster_uid'], 'workload': workload_id, 'run': self.run['run_id'] if self.run else None,
            'namespace': self.workload['namespace_uid'], 'admin': store.access.admin,
            'grants': json.dumps([{'namespace_uid': g['namespace_uid'], 'valid_from': g['valid_from'].isoformat()} for g in store.access.grants])}
        if window:
            self.window(window)

    def window(self, window):
        if not self.store.access.permits(self.workload['namespace_uid'], window.start, window.end):
            raise ApiError(403, 'TENANT_ACCESS_DENIED', 'time window is outside the active binding')
        self.params.update(start=window.start, end=window.end)

    def cte(self):
        # Include retained Pod aliases in history without broadening run/namespace authorization.
        return '''WITH runs AS (SELECT r.* FROM workload_runs r WHERE r.cluster_uid=:cluster AND r.namespace_uid=:namespace
            AND r.workload_id=:workload AND NOT r.data ? 'identity_excluded_reason'
            AND (CAST(:run AS text) IS NULL OR r.run_id=:run OR r.data->>'identity_alias_for'=:run)
            AND (:admin OR EXISTS (SELECT 1 FROM jsonb_to_recordset(CAST(:grants AS jsonb)) AS g(namespace_uid text,valid_from timestamptz)
                WHERE g.namespace_uid=r.namespace_uid AND g.valid_from<=r.submitted_at))),
            uids AS (SELECT DISTINCT jsonb_array_elements_text(data->'resource_uids') AS uid FROM runs),
            history AS (SELECT h.* FROM workload_status_history h JOIN runs r ON r.run_id=h.run_id
                WHERE h.cluster_uid=:cluster AND h.namespace_uid=:namespace AND NOT h.quality ? 'superseded_reason'),
            events AS (SELECT e.* FROM workload_events e WHERE e.cluster_uid=:cluster AND e.namespace_uid=:namespace
                AND EXISTS (SELECT 1 FROM uids u WHERE u.uid=e.involved_uid)) '''

    def history(self, paging):
        where = ' WHERE source_timestamp>=:start AND source_timestamp<=:end'
        with self.store.database.transaction() as connection:
            connection.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            total = connection.scalar(text(self.cte()+'SELECT count(*) FROM history'+where), self.params)
            rows = connection.execute(text(self.cte()+'SELECT * FROM history'+where+
                ' ORDER BY source_timestamp,observed_at,event_id LIMIT :limit OFFSET :offset'),
                {**self.params, 'limit': paging.limit, 'offset': (paging.page-1)*paging.limit}).mappings().all()
        return [transition(r) for r in rows], total

    def page(self, request, window, paging, signals, filters=None):
        target = {'workload': self.workload['workload_id'], 'run': self.params['run'], 'signals': sorted(set(signals)), 'filters': filters,
                  'path': request.url.path}
        cursor = snapshot(request, self.store.access, window, paging.cursor, target)
        self.window(cursor_window(cursor))
        clauses = []
        params = dict(self.params)
        if 'status' in signals:
            clauses.append('''SELECT 'status' AS kind,event_id,source_timestamp,observed_at,sequence,
                jsonb_build_object('run_id',run_id,'status',status,'reason',reason,'quality',quality,'source_uid',source_uid) AS payload
                FROM history WHERE sequence<=:history_max''')
        if 'event' in signals:
            clause = '''SELECT 'event' AS kind,event_id,source_timestamp,observed_at,sequence,
                jsonb_build_object('event_type',event_type,'reason',reason,'severity',CASE WHEN event_type='Warning' THEN 'warning' ELSE 'info' END,
                'message',message,'involved',jsonb_build_object('kind',involved_kind,'uid',involved_uid,
                    'name',(SELECT name FROM resource_objects o WHERE o.cluster_uid=:cluster AND o.namespace_uid=:namespace AND o.uid=events.involved_uid LIMIT 1)),
                'related',CASE WHEN related_uid IN (SELECT uid FROM uids) THEN jsonb_build_object('uid',related_uid) ELSE NULL END,
                'count',count,'first_seen',first_timestamp,'last_seen',last_timestamp,'source_uid',source_uid) AS payload
                FROM events WHERE sequence<=:events_max'''
            for name, value in (filters or {}).items():
                if value is not None:
                    if name not in {'event_type', 'reason', 'severity'}:
                        raise ValueError('unsupported event filter')
                    column = "CASE WHEN event_type='Warning' THEN 'warning' ELSE 'info' END" if name == 'severity' else name
                    clause += ' AND ' + column + '=:' + name
                    params[name] = value
            clauses.append(clause)
        if 'allocation' in signals:
            clauses.append('''SELECT 'allocation' AS kind,'allocation:'||a.allocation_id||':'||rel.relation_id AS event_id,
                lower(a.valid_time * rel.valid_time) AS source_timestamp,greatest(a.observed_at,rel.observed_at) AS observed_at,a.allocation_id AS sequence,
                jsonb_build_object('gpu_uuid',a.gpu_uuid,'partition_id',a.partition_id,'pod_uid',a.pod_uid,'run_id',r.run_id,
                    'valid_from',lower(a.valid_time * rel.valid_time),'valid_to',upper(a.valid_time * rel.valid_time),'evidence_ref',a.evidence_ref) AS payload
                FROM gpu_allocations a JOIN resource_relations rel ON rel.cluster_uid=a.cluster_uid AND rel.namespace_uid=a.namespace_uid
                    AND rel.child_uid=a.pod_uid AND rel.relation_type='run' AND rel.valid_time && a.valid_time
                JOIN runs r ON r.run_id=rel.parent_uid
                WHERE a.cluster_uid=:cluster AND a.namespace_uid=:namespace AND a.allocation_id<=:allocation_max
                    AND rel.relation_id<=:relation_max AND a.observed_at<=:captured AND rel.observed_at<=:captured
                    AND (a.run_id IS NULL OR a.run_id=r.run_id) AND (a.workload_id IS NULL OR a.workload_id=r.workload_id)
                    AND (:admin OR a.source IN ('podresources','operator_verified'))''')
        if 'session' in signals:
            # Session transitions from the profile session ledger; open sessions contribute only reached transitions.
            clauses.append('''SELECT 'session' AS kind,'session:'||s.session_id||':'||t.phase AS event_id,t.at AS source_timestamp,
                t.at AS observed_at,CAST(0 AS bigint) AS sequence,
                jsonb_build_object('profiling_session_id',s.session_id,'run_id',s.run_id,'transition',t.phase,'mode',s.mode,
                    'trigger_source',s.trigger_source,'stop_reason',CASE WHEN t.phase NOT IN ('requested','active') THEN s.stop_reason END) AS payload
                FROM profile_sessions s JOIN runs r ON r.run_id=s.run_id
                CROSS JOIN LATERAL (VALUES ('requested',s.created_at),('active',s.started_at),(s.state,s.ended_at)) AS t(phase,at)
                WHERE s.cluster_uid=:cluster AND s.namespace_uid=:namespace AND t.at IS NOT NULL AND t.at<=CAST(:captured AS timestamptz)''')
        if not clauses:
            return [], None
        with self.store.database.transaction() as connection:
            connection.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            signature = connection.scalar(text(self.cte() + '''SELECT md5(
                coalesce((SELECT jsonb_agg(jsonb_build_array(run_id,data->'identity_alias_for',data->'resource_uids') ORDER BY run_id)::text FROM runs),'') ||
                coalesce((SELECT jsonb_agg(jsonb_build_array(a.allocation_id,a.valid_time,rel.relation_id,rel.valid_time) ORDER BY a.allocation_id,rel.relation_id)::text
                    FROM gpu_allocations a JOIN resource_relations rel ON rel.cluster_uid=a.cluster_uid AND rel.namespace_uid=a.namespace_uid
                        AND rel.child_uid=a.pod_uid AND rel.relation_type='run' AND rel.valid_time && a.valid_time
                    JOIN runs r ON r.run_id=rel.parent_uid WHERE a.cluster_uid=:cluster AND a.namespace_uid=:namespace),''))'''), params)
            if cursor.get('membership', signature) != signature:
                raise ApiError(409, 'CURSOR_SOURCE_CHANGED', 'workload relations changed; start a new snapshot')
            cursor['membership'] = signature
            if 'bounds' not in cursor:
                # Persisted PostgreSQL snapshot visibility also excludes transactions that commit between pages.
                cursor['snapshot'] = connection.scalar(text('SELECT pg_current_snapshot()::text'))
                cursor['captured'] = connection.scalar(text('SELECT now()')).isoformat()
                cursor['bounds'] = dict(connection.execute(text('''SELECT
                    coalesce((SELECT max(sequence) FROM workload_status_history),0) AS history_max,
                    coalesce((SELECT max(sequence) FROM workload_events),0) AS events_max,
                    coalesce((SELECT max(allocation_id) FROM gpu_allocations),0) AS allocation_max,
                    coalesce((SELECT max(relation_id) FROM resource_relations),0) AS relation_max''')).mappings().one())
            params.update(cursor['bounds'], captured=cursor['captured'], snapshot=cursor['snapshot'], limit=paging.limit+1)
            # Full top-level transaction IDs remain valid across 32-bit xid wraparound and VACUUM.
            cte = self.cte().replace('WHERE h.cluster_uid=:cluster',
                "WHERE pg_visible_in_snapshot(h.transaction_id,CAST(:snapshot AS pg_snapshot)) AND h.cluster_uid=:cluster").replace('WHERE e.cluster_uid=:cluster',
                "WHERE pg_visible_in_snapshot(e.transaction_id,CAST(:snapshot AS pg_snapshot)) AND e.cluster_uid=:cluster")
            query = cte + ', items AS (' + ' UNION ALL '.join(clauses) + ') SELECT * FROM items WHERE source_timestamp>=:start AND source_timestamp<=:end'
            if cursor['after']:
                params.update(after_time=cursor['after'][0], after_observed=cursor['after'][1], after_id=cursor['after'][2])
                query += ' AND (source_timestamp,observed_at,event_id)>(CAST(:after_time AS timestamptz),CAST(:after_observed AS timestamptz),:after_id)'
            query += ' ORDER BY source_timestamp,observed_at,event_id LIMIT :limit'
            rows = connection.execute(text(query), params).mappings().all()
        more = len(rows) > paging.limit
        rows = rows[:paging.limit]
        next_cursor = None
        if more:
            last = rows[-1]
            cursor['after'] = [last['source_timestamp'].isoformat(), last['observed_at'].isoformat(), last['event_id']]
            next_cursor = encode(cursor)
        return [item(r) for r in rows], next_cursor


def active_session(database, cluster, run_id):
    """Latest active profile session of a run (Profiling = Running and an active diagnostic session)."""
    with database.transaction() as connection:
        row = connection.execute(text('''SELECT session_id,mode FROM profile_sessions WHERE cluster_uid=:cluster AND run_id=:run
            AND state='active' AND expires_at>now() ORDER BY created_at DESC LIMIT 1'''), {'cluster': cluster, 'run': run_id}).mappings().first()
    return dict(row) if row else None


def transition(row):
    return {**{key: row[key] for key in ('event_id','run_id','status','reason','observed_at','source','source_uid','resource_version')},
            'transition_at': row['source_timestamp'], 'previous_status': row['quality'].get('previous_status'),
            'severity': row['quality'].get('severity','info'), 'quality': row['quality']}


def item(row):
    return {'kind': row['kind'], 'event_id': row['event_id'], 'source_timestamp': row['source_timestamp'],
            'observed_at': row['observed_at'], 'ingested_at': row['observed_at'], 'payload': row['payload'],
            'evidence_ref': row['payload'].get('evidence_ref') or 'metadata://'+row['kind']+'/'+row['event_id']}

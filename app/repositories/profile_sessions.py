"""Profile session ledger: target resolution, bounded admission and state transitions."""

import json
import math
import secrets
import time
from datetime import datetime

from sqlalchemy import text

from app import settings
from app.schemas.errors import ApiError
from app.services.gpus import cluster_uid

OPEN = ('requested', 'active')
STATES = ('requested', 'active', 'expired', 'stopped', 'completed', 'failed')
STOP_REASONS = ('ttl', 'user_request', 'budget_exceeded', 'workload_finished', 'controller_error')
RUN_TERMINAL = {'Completed', 'Failed', 'Stopped', 'Evicted'}
RUN_ACTIVE = {'Running', 'Profiling'}
CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'


def new_session_id(now: float | None = None) -> str:
    # ULID: 48-bit milliseconds + 80 random bits, Crockford base32 (`ps-<ULID>`).
    value = (int((time.time() if now is None else now) * 1000) << 80) | secrets.randbits(80)
    return 'ps-' + ''.join(CROCKFORD[(value >> shift) & 31] for shift in range(125, -1, -5))


def grants_json(access) -> str:
    return json.dumps([{'namespace_uid': g['namespace_uid'], 'valid_from': g['valid_from'].isoformat()} for g in access.grants])


def resolve_target(connection, body) -> tuple[dict, dict, list[dict]]:
    """Return (workload, run, live running pods) for exactly one of workload_id/run_id/pod_uid."""
    cluster = cluster_uid()
    # Running state must come from a current Pod watch; a stale ledger cannot prove the target still runs.
    if not connection.scalar(text('''SELECT available AND synced AND observed_at>=now()-interval '120 seconds' FROM source_checkpoints
            WHERE cluster_uid=:cluster AND source='pods' '''), {'cluster': cluster}):
        raise ApiError(503, 'BACKEND_UNAVAILABLE', 'Pod state is not current; the profiling target cannot be verified',
                       {'backend': 'kubernetes'}, {'Retry-After': '5'})
    run_id = body.run_id
    if body.pod_uid:
        run_id = connection.scalar(text('''SELECT parent_uid FROM resource_relations WHERE cluster_uid=:cluster
            AND child_uid=:pod AND relation_type='run' AND upper_inf(valid_time) ORDER BY relation_id DESC LIMIT 1'''),
            {'cluster': cluster, 'pod': body.pod_uid})
    elif body.workload_id:
        run_id = connection.scalar(text('SELECT latest_run_id FROM workloads WHERE cluster_uid=:cluster AND workload_id=:id'),
                                   {'cluster': cluster, 'id': body.workload_id})
    run = connection.execute(text('SELECT * FROM workload_runs WHERE cluster_uid=:cluster AND run_id=:id'),
                             {'cluster': cluster, 'id': run_id}).mappings().first() if run_id else None
    if run and run['data'].get('identity_alias_for'):
        run = connection.execute(text('SELECT * FROM workload_runs WHERE cluster_uid=:cluster AND run_id=:id'),
                                 {'cluster': cluster, 'id': run['data']['identity_alias_for']}).mappings().first()
    if not run or body.workload_id and run['workload_id'] != body.workload_id:
        raise ApiError(404, 'WORKLOAD_NOT_FOUND', 'profiling target is not available')
    workload = connection.execute(text('SELECT * FROM workloads WHERE cluster_uid=:cluster AND workload_id=:id'),
                                  {'cluster': cluster, 'id': run['workload_id']}).mappings().one()
    live = set(connection.execute(text('''SELECT uid FROM resource_objects WHERE cluster_uid=:cluster AND resource='pods'
        AND namespace_uid=:namespace AND deleted_at IS NULL AND uid=ANY(:uids)'''),
        {'cluster': cluster, 'namespace': run['namespace_uid'], 'uids': [p['pod_uid'] for p in run['data'].get('pods', [])]}).scalars())
    pods = [p for p in run['data'].get('pods', []) if p['pod_uid'] in live and not p.get('deleted_at') and p.get('phase') == 'Running'
            and p.get('node_name') and (not body.pod_uid or p['pod_uid'] == body.pod_uid)]
    return dict(workload), dict(run), pods


def write_permitted(connection, principal, namespace_uid: str) -> bool:
    # Writes need their own binding scope; a read binding never authorizes collection changes.
    return bool(connection.scalar(text('''SELECT 1 FROM tenant_bindings WHERE cluster_uid=:cluster AND issuer=:issuer
        AND principal_sub=:subject AND namespace_uid=:namespace AND valid_time @> now()
        AND 'obs.profile.write'=ANY(access_scopes) LIMIT 1'''),
        {'cluster': cluster_uid(), 'issuer': principal.issuer, 'subject': principal.sub, 'namespace': namespace_uid}))


def retry_after(rows: list[dict], now: datetime) -> str:
    return str(max(1, math.ceil(min((r['expires_at'] - now).total_seconds() for r in rows))))


def admit(connection, values: dict, nodes: set[str], now: datetime) -> tuple[dict, bool]:
    """Insert a requested session under the cluster lock. Returns (row, replayed)."""
    cluster = cluster_uid()
    connection.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'), {'key': 'obs/profile-sessions/' + cluster})
    expire_due(connection, now)
    if values['idempotency_key']:
        existing = connection.execute(text('''SELECT * FROM profile_sessions WHERE cluster_uid=:cluster AND requested_by_issuer=:issuer
            AND requested_by_sub=:subject AND idempotency_key=:key'''),
            {'cluster': cluster, 'issuer': values['issuer'], 'subject': values['subject'], 'key': values['idempotency_key']}).mappings().first()
        if existing:
            if existing['request'] != json.loads(values['request']):
                raise ApiError(409, 'IDEMPOTENCY_KEY_REUSED', 'Idempotency-Key was used with a different request')
            return dict(existing), True
    open_rows = [dict(r) for r in connection.execute(text('''SELECT session_id,namespace_uid,node_names,expires_at FROM profile_sessions
        WHERE cluster_uid=:cluster AND state IN ('requested','active') AND expires_at>:now'''), {'cluster': cluster, 'now': now}).mappings()]
    if len(open_rows) >= settings.PROFILE_MAX_SESSIONS_PER_CLUSTER:
        raise ApiError(429, 'SESSION_LIMIT_EXCEEDED', 'cluster profile session limit reached',
                       {'scope': 'cluster', 'limit': settings.PROFILE_MAX_SESSIONS_PER_CLUSTER}, {'Retry-After': retry_after(open_rows, now)})
    same_namespace = [r for r in open_rows if r['namespace_uid'] == values['namespace']]
    if len(same_namespace) >= settings.PROFILE_MAX_SESSIONS_PER_NAMESPACE:
        raise ApiError(429, 'SESSION_LIMIT_EXCEEDED', 'namespace profile session limit reached',
                       {'scope': 'namespace', 'limit': settings.PROFILE_MAX_SESSIONS_PER_NAMESPACE}, {'Retry-After': retry_after(same_namespace, now)})
    busy = sorted(node for node in nodes if sum(node in r['node_names'] for r in open_rows) >= settings.PROFILE_MAX_SESSIONS_PER_NODE)
    if busy:
        conflicts = [r for r in open_rows if set(r['node_names']) & set(busy)]
        raise ApiError(429, 'SESSION_LIMIT_EXCEEDED', 'node profile session limit reached',
                       {'scope': 'node', 'node_names': busy, 'limit': settings.PROFILE_MAX_SESSIONS_PER_NODE}, {'Retry-After': retry_after(conflicts, now)})
    row = connection.execute(text('''INSERT INTO profile_sessions(session_id,cluster_uid,namespace_uid,workload_id,run_id,pod_uids,node_names,
        mode,state,trigger_source,trigger_event_id,requested_by_issuer,requested_by_sub,idempotency_key,request,capability_profile,
        reason_codes,created_at,expires_at,actuation,updated_at)
        VALUES (:id,:cluster,:namespace,:workload,:run,:pods,:nodes,:mode,'requested',:trigger,:trigger_event,:issuer,:subject,:idempotency_key,
            CAST(:request AS jsonb),:capability,:reasons,:now,:expires,CAST(:actuation AS jsonb),:now) RETURNING *'''),
        {**values, 'cluster': cluster, 'now': now}).mappings().one()
    return dict(row), False


def expire_due(connection, now: datetime) -> None:
    connection.execute(text('''UPDATE profile_sessions SET state='expired',stop_reason='ttl',ended_at=expires_at,updated_at=:now
        WHERE cluster_uid=:cluster AND state IN ('requested','active') AND expires_at<=:now'''), {'cluster': cluster_uid(), 'now': now})


def transition(connection, session_id: str, state: str, now: datetime, *, stop_reason: str | None = None,
               actuation: dict | None = None, reason_codes: list[str] | None = None) -> dict | None:
    """Move an open session forward. Terminal rows never change state again."""
    row = connection.execute(text('''UPDATE profile_sessions SET state=:state,
            started_at=CASE WHEN :state='active' THEN coalesce(started_at,:now) ELSE started_at END,
            ended_at=CASE WHEN :state IN ('requested','active') THEN NULL ELSE :now END,
            stop_reason=:stop_reason,
            actuation=CASE WHEN CAST(:actuation AS jsonb) IS NULL THEN actuation ELSE actuation || CAST(:actuation AS jsonb) END,
            reason_codes=CASE WHEN CAST(:reasons AS text[]) IS NULL THEN reason_codes
                ELSE ARRAY(SELECT DISTINCT unnest(reason_codes || CAST(:reasons AS text[])) ORDER BY 1) END,
            updated_at=:now
        WHERE cluster_uid=:cluster AND session_id=:id AND state IN ('requested','active') RETURNING *'''),
        {'cluster': cluster_uid(), 'id': session_id, 'state': state, 'now': now, 'stop_reason': stop_reason,
         'actuation': json.dumps(actuation) if actuation is not None else None, 'reasons': reason_codes}).mappings().first()
    return dict(row) if row else None


def update_actuation(connection, session_id: str, actuation: dict, now: datetime) -> None:
    connection.execute(text('''UPDATE profile_sessions SET actuation=actuation || CAST(:actuation AS jsonb),updated_at=:now
        WHERE cluster_uid=:cluster AND session_id=:id'''),
        {'cluster': cluster_uid(), 'id': session_id, 'actuation': json.dumps(actuation), 'now': now})


def reconcile(connection, now: datetime, limit: int = 100) -> list[dict]:
    """Close sessions past TTL or whose execution ended; return terminal sessions whose labels still need removal."""
    expire_due(connection, now)
    rows = connection.execute(text('''SELECT s.session_id,r.status AS run_status,
            (SELECT count(*) FROM resource_objects p WHERE p.cluster_uid=s.cluster_uid AND p.resource='pods'
                AND p.uid=ANY(s.pod_uids) AND p.deleted_at IS NULL) AS live_pods
        FROM profile_sessions s JOIN workload_runs r ON r.run_id=s.run_id
        WHERE s.cluster_uid=:cluster AND s.state IN ('requested','active')
        ORDER BY s.expires_at LIMIT :limit FOR UPDATE OF s SKIP LOCKED'''), {'cluster': cluster_uid(), 'limit': limit}).mappings().all()
    for row in rows:
        if row['run_status'] in RUN_TERMINAL or row['live_pods'] == 0:
            transition(connection, row['session_id'], 'completed', now, stop_reason='workload_finished')
    return [dict(r) for r in connection.execute(text('''SELECT * FROM profile_sessions WHERE cluster_uid=:cluster
        AND state NOT IN ('requested','active') AND actuation->>'state' IN ('applied','removal_failed')
        ORDER BY updated_at LIMIT :limit FOR UPDATE SKIP LOCKED'''), {'cluster': cluster_uid(), 'limit': limit}).mappings()]


# Fixed SQL only: tenant visibility and optional filters are parameters, never concatenated text.
# A tenant sees a session when one of its grants covers the namespace from before the session was created.
SESSION_BY_ID = text('''SELECT * FROM profile_sessions s WHERE s.cluster_uid=:cluster AND s.session_id=:id
    AND (CAST(:admin AS boolean) OR EXISTS (SELECT 1 FROM jsonb_to_recordset(CAST(:grants AS jsonb)) AS g(namespace_uid text,valid_from timestamptz)
        WHERE g.namespace_uid=s.namespace_uid AND g.valid_from<=s.created_at))''')
# One statement so the count and the page share the same WHERE; the LEFT JOIN keeps the count when the page is empty.
SESSION_PAGE = text('''WITH matched AS (SELECT * FROM profile_sessions s WHERE s.cluster_uid=:cluster
        AND s.created_at<=:end AND coalesce(s.ended_at,s.expires_at)>=:start
        AND (CAST(:workload_id AS text) IS NULL OR s.workload_id=:workload_id)
        AND (CAST(:run_id AS text) IS NULL OR s.run_id=:run_id)
        AND (CAST(:state AS text) IS NULL OR s.state=:state)
        AND (CAST(:mode AS text) IS NULL OR s.mode=:mode)
        AND (CAST(:trigger_source AS text) IS NULL OR s.trigger_source=:trigger_source)
        AND (CAST(:admin AS boolean) OR EXISTS (SELECT 1 FROM jsonb_to_recordset(CAST(:grants AS jsonb)) AS g(namespace_uid text,valid_from timestamptz)
            WHERE g.namespace_uid=s.namespace_uid AND g.valid_from<=s.created_at)))
    SELECT total.n AS total_count,page.* FROM (SELECT count(*) AS n FROM matched) total
    LEFT JOIN LATERAL (SELECT * FROM matched ORDER BY created_at DESC,session_id LIMIT :limit OFFSET :offset) page ON true
    ORDER BY page.created_at DESC,page.session_id''')


def scope_params(access) -> dict:
    return {'cluster': cluster_uid(), 'admin': access.admin, 'grants': '[]' if access.admin else grants_json(access)}


def get(connection, access, session_id: str) -> dict:
    row = connection.execute(SESSION_BY_ID, {**scope_params(access), 'id': session_id}).mappings().first()
    if not row:
        raise ApiError(404 if access.admin else 403, 'PROFILE_SESSION_NOT_FOUND' if access.admin else 'TENANT_ACCESS_DENIED',
                       'profile session is not available in this scope')
    return dict(row)


def records(connection, access, filters: dict, window, paging) -> tuple[list[dict], int]:
    params = {**scope_params(access), 'start': window.start, 'end': window.end, 'limit': paging.limit,
              'offset': (paging.page - 1) * paging.limit,
              **{name: filters.get(name) for name in ('workload_id', 'run_id', 'state', 'mode', 'trigger_source')}}
    result = connection.execute(SESSION_PAGE, params).mappings().all()
    rows = [{k: v for k, v in r.items() if k != 'total_count'} for r in result if r['session_id'] is not None]
    return rows, result[0]['total_count']


def open_for_runs(connection, run_ids: list[str], now: datetime) -> dict[str, dict]:
    rows = connection.execute(text('''SELECT DISTINCT ON (run_id) * FROM profile_sessions WHERE cluster_uid=:cluster
        AND run_id=ANY(:runs) AND state='active' AND expires_at>:now ORDER BY run_id,created_at DESC'''),
        {'cluster': cluster_uid(), 'runs': run_ids, 'now': now}).mappings().all()
    return {r['run_id']: dict(r) for r in rows}


def record(row: dict) -> dict:
    request = row['request']
    actuation = row['actuation']
    return {
        'profiling_session_id': row['session_id'], 'cluster_uid': row['cluster_uid'], 'state': row['state'], 'mode': row['mode'],
        'collect_mode': 'M2' if row['mode'] == 'detailed' else 'M3',
        'target': {'workload_id': row['workload_id'], 'run_id': row['run_id'], 'namespace_uid': row['namespace_uid'],
                   'pod_uids': row['pod_uids'], 'node_names': row['node_names']},
        'trigger_source': row['trigger_source'], 'trigger_event_id': row['trigger_event_id'],
        'created_at': row['created_at'], 'start_time': row['started_at'], 'expires_at': row['expires_at'], 'ended_at': row['ended_at'],
        'stop_reason': row['stop_reason'], 'expires_in_seconds': request['expires_in_seconds'], 'budget': request['budget'],
        'signal_allowlist': request['signal_allowlist'], 'accepted_fields': request['accepted_fields'],
        'capability_profile': row['capability_profile'],
        'actuation': {key: actuation.get(key) for key in ('mode', 'state', 'applied_at', 'removed_at', 'error')},
        'upload_endpoint': None, 'reason_codes': row['reason_codes'],
    }

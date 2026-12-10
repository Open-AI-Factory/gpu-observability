"""Profile sessions: the only path into detailed/diagnostic collection."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, Depends, Header, Request, Response

from app import settings
from app.adapters.catalog import load_catalog
from app.audit import audit
from app.deps.auth import require
from app.deps.params import Page, TimeWindow, page, time_window
from app.deps.tenant import Access, get_access
from app.repositories import profile_sessions as ledger
from app.schemas.auth import Principal
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError, PLANNED, not_implemented
from app.schemas.profile_sessions import ProfileSession, ProfileSessionCreate, ProfileSessionDetail
from app.services.profiling import profile_summary

router = APIRouter(prefix="/profile-sessions", tags=["profile-sessions"])
# Automatic stop on probe/throughput budget needs overhead measurement that is not collected yet.
GUARD_REASONS = {'BUDGET_GUARD_NOT_INSTRUMENTED'}


def node_capability(request: Request, node_name: str) -> str:
    profile = settings.NODE_CAPABILITY_PROFILES.get(node_name)
    if profile is None:
        node = next((n for n in request.app.state.nodes.objects.values() if n['metadata']['name'] == node_name), {})
        profile = node.get('metadata', {}).get('labels', {}).get(settings.KUBE_CAPABILITY_LABEL)
    return profile if profile in settings.CAPABILITY_PROFILES else 'unmeasured'


def respond(row: dict, request: Request, extra: dict | None = None, reasons: set[str] = frozenset()) -> Envelope:
    codes = sorted(set(row['reason_codes']) | GUARD_REASONS | reasons)
    return envelope({**ledger.record(row), **(extra or {})}, request=request, status='partial', reason_codes=codes,
                    sources=['metadata', 'kubernetes'])


async def reconcile(request: Request) -> None:
    # TTL and finished targets are closed before every read, independent of the background loop cadence.
    await request.app.state.profiles.reconcile()


@router.post("", response_model=Envelope[ProfileSession], status_code=201)
async def create_session(
    body: ProfileSessionCreate,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(None, alias="Idempotency-Key", min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$"),
    principal: Principal = Depends(require("obs.profile.write")),
) -> Envelope:
    allowed = {m.standard_name for m in load_catalog() if m.domain in {'gpu', 'ai_runtime'}}
    unknown = sorted(set(body.signal_allowlist) - allowed)
    if unknown:
        raise ApiError(400, 'UNKNOWN_STANDARD_NAME', 'signal_allowlist accepts gpu and ai_runtime catalog names', {'unknown': unknown})
    database, admin = request.app.state.database, principal.has('obs.admin')

    def admit():
        now = datetime.now(timezone.utc)
        with database.transaction() as connection:
            try:
                workload, run, pods = ledger.resolve_target(connection, body)
            except ApiError as exc:
                if admin or exc.status_code != 404:
                    raise
                raise ApiError(403, 'TENANT_ACCESS_DENIED', 'profiling target is outside the write scope') from None
            if not admin and not ledger.write_permitted(connection, principal, workload['namespace_uid']):
                raise ApiError(403, 'TENANT_ACCESS_DENIED', 'profiling target is outside the write scope')
            if run['status'] not in ledger.RUN_ACTIVE or not pods:
                raise ApiError(409, 'WORKLOAD_NOT_RUNNING', 'profiling target has no running Pod',
                               {'run_id': run['run_id'], 'status': run['status']})
            nodes = {p['node_name'] for p in pods}
            profiles = {node_capability(request, node) for node in nodes}
            normalized = {'expires_in_seconds': body.expires_in_seconds, 'budget': body.budget.model_dump(),
                          'signal_allowlist': body.signal_allowlist, 'accepted_fields': sorted(set(body.signal_allowlist)),
                          'target': body.model_dump(include={'workload_id', 'run_id', 'pod_uid'}), 'mode': body.mode.value,
                          'trigger_source': body.trigger_source, 'trigger_event_id': body.trigger_event_id}
            values = {'id': ledger.new_session_id(now.timestamp()), 'namespace': run['namespace_uid'], 'workload': run['workload_id'],
                      'run': run['run_id'], 'pods': sorted(p['pod_uid'] for p in pods), 'nodes': sorted(nodes), 'mode': body.mode.value,
                      'trigger': body.trigger_source, 'trigger_event': body.trigger_event_id, 'issuer': principal.issuer,
                      'subject': principal.sub, 'idempotency_key': idempotency_key, 'request': json.dumps(normalized),
                      'capability': next(iter(profiles)) if len(profiles) == 1 else 'unmeasured',
                      'reasons': ['DCP_DISABLED_BY_POLICY'] if 'mig_dcp_off' in profiles else [],
                      'expires': now + timedelta(seconds=body.expires_in_seconds), 'actuation': '{}'}
            row, replayed = ledger.admit(connection, values, nodes, now)
        return row, replayed, workload['namespace'], [{'pod_uid': p['pod_uid'], 'name': p['name']} for p in pods]

    row, replayed, namespace, targets = await asyncio.to_thread(admit)
    audit('profile_session.create', 'replayed' if replayed else 'success', request, principal, session_id=row['session_id'],
          namespace_uid=row['namespace_uid'], run_id=row['run_id'], mode=row['mode'], pod_uids=row['pod_uids'])
    if replayed:
        response.status_code = 200
        return respond(row, request, reasons={'IDEMPOTENT_REPLAY'})
    state, actuation, reasons = await request.app.state.profiles.apply(row['session_id'], namespace, targets)

    def record():
        now = datetime.now(timezone.utc)
        with database.transaction() as connection:
            current = ledger.transition(connection, row['session_id'], state, now,
                                        stop_reason='controller_error' if state == 'failed' else None,
                                        actuation=actuation, reason_codes=reasons)
            if current is None:
                # Stopped or expired while the labels were applied: keep the actuation so release and reconcile undo it.
                ledger.update_actuation(connection, row['session_id'], actuation, now)
                current = ledger.get(connection, Access(True), row['session_id'])
            return current

    current = await asyncio.to_thread(record)
    if current['state'] not in ledger.OPEN:
        await request.app.state.profiles.release(current)
    return respond(current, request)


@router.get("", response_model=Envelope[list[ProfileSession]])
async def list_sessions(
    request: Request,
    workload_id: str | None = None,
    run_id: str | None = None,
    state: str | None = None,
    mode: str | None = None,
    trigger_source: str | None = None,
    window: TimeWindow = Depends(time_window),
    paging: Page = Depends(page),
    access: Access = Depends(get_access),
) -> Envelope:
    if state is not None and state not in ledger.STATES or mode is not None and mode not in {'detailed', 'diagnostic'}:
        raise ApiError(400, 'INVALID_PARAMETER', 'unsupported state or mode')
    await reconcile(request)

    def read():
        with request.app.state.database.transaction() as connection:
            return ledger.records(connection, access, {'workload_id': workload_id, 'run_id': run_id, 'state': state, 'mode': mode,
                                                       'trigger_source': trigger_source}, window, paging)

    rows, total = await asyncio.to_thread(read)
    reasons = sorted({reason for row in rows for reason in row['reason_codes']} | GUARD_REASONS)
    return envelope([ledger.record(row) for row in rows], request=request, total=total, page=paging.page, limit=paging.limit,
                    status='partial', reason_codes=reasons, sources=['metadata'])


@router.get("/{session_id}", response_model=Envelope[ProfileSessionDetail])
async def get_session(session_id: str, request: Request, access: Access = Depends(get_access)) -> Envelope:
    await reconcile(request)

    def read():
        with request.app.state.database.transaction() as connection:
            return ledger.get(connection, access, session_id)

    row = await asyncio.to_thread(read)
    summary = await profile_summary(request.app.state.pyroscope, row)
    reasons = {'OVERHEAD_NOT_INSTRUMENTED', 'TRACE_NOT_INSTRUMENTED'} | ({'PROFILE_SUMMARY_UNAVAILABLE'} if summary['availability'] == 'absent' else set())
    extra = {'profile_url': None, 'trace_id_list': None, 'profile_summary': summary,
             'overhead_observed': {'availability': 'absent', 'missing_reason': 'not_instrumented'}}
    return respond(row, request, extra, reasons)


@router.post("/{session_id}:stop", response_model=Envelope[ProfileSession])
async def stop_session(session_id: str, request: Request, principal: Principal = Depends(require("obs.profile.write"))) -> Envelope:
    database, admin = request.app.state.database, principal.has('obs.admin')

    def stop():
        now = datetime.now(timezone.utc)
        with database.transaction() as connection:
            ledger.expire_due(connection, now)
            try:
                row = ledger.get(connection, Access(True), session_id)
            except ApiError:
                row = None
            if row is None or not admin and not ledger.write_permitted(connection, principal, row['namespace_uid']):
                raise ApiError(404 if admin else 403, 'PROFILE_SESSION_NOT_FOUND' if admin else 'TENANT_ACCESS_DENIED',
                               'profile session is not available in this scope')
            # A terminal session keeps its recorded outcome; :stop is idempotent.
            return ledger.transition(connection, session_id, 'stopped', now, stop_reason='user_request') or row

    row = await asyncio.to_thread(stop)
    audit('profile_session.stop', 'success', request, principal, session_id=session_id, namespace_uid=row['namespace_uid'], state=row['state'])
    await request.app.state.profiles.release(row)
    return respond(row, request)


@router.post("/{session_id}/metrics", response_model=Envelope, status_code=202, dependencies=[Depends(require("obs.profile.upload"))], openapi_extra=PLANNED)
def upload_metrics(session_id: str, records: list[dict[str, Any]]) -> Envelope:
    # Deferred: linked results are read from the shared collection store, not uploaded.
    not_implemented("profile_sessions.upload (profile upload channel, deferred)")

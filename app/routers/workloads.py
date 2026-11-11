from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, Query, Request

from app.deps.params import CursorPage, Page, QueryItem, TimeRange, TimeWindow, at_time, cursor_page, page, time_range, time_window
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError, PLANNED, not_implemented
from app.repositories.workloads import PRIMARY_TYPES, REASONS, STATES, WorkloadStore, get_workload_store
from app.schemas.workloads import Run, Workload, WorkloadDetail, run_record, workload_record
from app.services.gpus import cluster_uid
from app.repositories.lifecycle import LifecycleStore, active_session
from app.services.lifecycle import jct
from app.schemas.workloads import LifecycleStatus, StatusHistory, TimelineItem, WorkloadEvent
from app.deps.tenant import Access, get_access
from app.schemas.observations import Observation
from app.services.observations import Observations
from app.deps.params import optional_time_window

router = APIRouter(prefix="/workloads", tags=["workloads"])


@router.get("", response_model=Envelope[list[Workload]])
def list_workloads(
    request: Request,
    cluster_id: str | None = None,
    namespace: str | None = None,
    status: str | None = None,
    reason: str | None = None,
    primary_type: str | None = None,
    platform_type: str | None = None,
    owner_kind: str | None = None,
    workload_id: list[QueryItem] | None = Query(None, max_length=64, description="OR within this filter, AND with other filters; deduplicated before pagination"),
    sort: str = Query("-submitted_at", pattern=r"^-?(submitted_at|name)$"),
    window: TimeWindow | None = Depends(optional_time_window),
    paging: Page = Depends(page),
    store: WorkloadStore = Depends(get_workload_store),
) -> Envelope:
    for field, value, allowed in (('status', status, STATES), ('reason', reason, REASONS), ('primary_type', primary_type, PRIMARY_TYPES)):
        if value is not None and value not in allowed:
            raise ApiError(400, 'INVALID_PARAMETER', 'unsupported filter value', {'field': field})
    cluster_uid(cluster_id)
    filters = {'namespace': namespace, 'status': status, 'reason': reason, 'primary_type': primary_type,
               'platform_type': platform_type, 'kind': owner_kind, 'workload_id': workload_id}
    rows, total = store.records('workloads', filters=filters, window=window, paging=paging, sort=sort)
    allocations = store.allocations([row['workload_id'] for row in rows])
    quality, reasons = store.quality()
    return envelope([workload_record(row, allocations) for row in rows], request=request, total=total, page=paging.page,
                    limit=paging.limit, status=quality, reason_codes=reasons, sources=['kubernetes', 'metadata'])


@router.get("/{workload_id}", response_model=Envelope[WorkloadDetail])
def get_workload(workload_id: str, request: Request, run_id: str | None = None, as_of: datetime | None = Depends(at_time), store: WorkloadStore = Depends(get_workload_store)) -> Envelope:
    if as_of is not None and as_of > datetime.now(timezone.utc):
        raise ApiError(400, 'INVALID_TIME_RANGE', 'as_of cannot be in the future')
    row = store.one('workloads', 'workload_id', workload_id)
    if as_of is not None and as_of < row['observed_at']:
        raise ApiError(409, 'SNAPSHOT_NOT_AVAILABLE', 'historical metadata snapshots are not available')
    selected = run_id or row['latest_run_id']
    run = store.one('workload_runs', 'run_id', selected) if selected else None
    if run and run['workload_id'] != workload_id:
        raise ApiError(404 if store.access.admin else 403, 'RUN_NOT_FOUND' if store.access.admin else 'TENANT_ACCESS_DENIED', 'run is not available in this workload')
    allocations = store.allocations([workload_id], run['run_id'] if run else None)
    quality, reasons = store.quality()
    return envelope({**workload_record(row, allocations), 'run': run_record(run) if run else None, 'allocations': allocations}, request=request,
                    status=quality, reason_codes=reasons, sources=['kubernetes', 'metadata'])


@router.get("/{workload_id}/runs", response_model=Envelope[list[Run]])
def runs(workload_id: str, request: Request, paging: Page = Depends(page), store: WorkloadStore = Depends(get_workload_store)) -> Envelope:
    store.one('workloads', 'workload_id', workload_id)
    rows, total = store.records('workload_runs', key='workload_id', value=workload_id, paging=paging)
    quality, reasons = store.quality()
    return envelope([run_record(row) for row in rows], request=request, total=total, page=paging.page,
                    limit=paging.limit, status=quality, reason_codes=reasons, sources=['kubernetes', 'metadata'])


@router.get("/{workload_id}/status", response_model=Envelope[LifecycleStatus])
def status(workload_id: str, request: Request, run_id: str | None = None, store: WorkloadStore = Depends(get_workload_store)) -> Envelope:
    source = LifecycleStore(store, workload_id, run_id, latest=True)
    row = source.run or source.workload
    quality, reasons = store.quality()
    session = active_session(store.database, row['cluster_uid'], source.run['run_id']) if source.run else None
    # Profiling is a read-time overlay of Running with an active M3 session; persisted history keeps the observed status.
    current = 'Profiling' if session and session['mode'] == 'diagnostic' and row['status'] == 'Running' else row['status']
    return envelope({'workload_id': workload_id, 'run_id': source.run['run_id'] if source.run else None,
        'status': current, 'reason': row['reason'], 'observed_at': row['observed_at'], 'jct': jct(row) if source.run else None,
        'active_profile_session_id': session['session_id'] if session else None},
        request=request, status=quality, reason_codes=sorted(set(reasons) | set(row['data']['reason_codes'])), sources=['kubernetes','metadata'])


@router.get("/{workload_id}/status-history", response_model=Envelope[StatusHistory])
def status_history(workload_id: str, request: Request, run_id: str | None = None, window: TimeWindow = Depends(time_window),
                   paging: Page = Depends(page), store: WorkloadStore = Depends(get_workload_store)) -> Envelope:
    source = LifecycleStore(store, workload_id, run_id, window, latest=True)
    rows, total = source.history(paging)
    quality, reasons = store.quality()
    return envelope({'workload_id': workload_id, 'run_id': source.run['run_id'] if source.run else None, 'transitions': rows,
        'jct': jct(source.run) if source.run else None}, request=request, total=total, page=paging.page, limit=paging.limit,
        status=quality, reason_codes=reasons, sources=['kubernetes','metadata'])


@router.get("/{workload_id}/events", response_model=Envelope[list[WorkloadEvent]])
def events(
    workload_id: str,
    request: Request,
    run_id: str | None = None,
    severity: str | None = None,
    reason: str | None = None,
    event_type: str | None = None,
    window: TimeWindow = Depends(time_window),
    paging: CursorPage = Depends(cursor_page),
    store: WorkloadStore = Depends(get_workload_store),
) -> Envelope:
    if severity not in {None, 'warning', 'info'} or event_type not in {None, 'Warning', 'Normal'}:
        raise ApiError(400, 'INVALID_PARAMETER', 'Kubernetes events support warning/info severity and Warning/Normal type')
    source = LifecycleStore(store, workload_id, run_id)
    rows, next_cursor = source.page(request, window, paging, ['event'], {'severity': severity, 'reason': reason, 'event_type': event_type})
    quality, reasons = store.quality(('pods','namespaces','events'))
    data = [{**row['payload'], **{key: row[key] for key in ('event_id','source_timestamp','observed_at')},
             'reason_codes': ['LATE_ARRIVAL'] if (row['observed_at']-row['source_timestamp']).total_seconds()>30 else []} for row in rows]
    return envelope(data, request=request, next_cursor=next_cursor, limit=paging.limit, status=quality,
                    reason_codes=reasons, sources=['kubernetes','metadata'])


@router.get("/{workload_id}/gpu-usage", response_model=Envelope[list[Observation]])
async def gpu_usage(workload_id: str, request: Request, run_id: str | None = None,
                    standard_name: list[QueryItem] | None = Query(None, max_length=64),
                    window: TimeRange = Depends(time_range), access: Access = Depends(get_access)) -> Envelope:
    rows, reasons, _, total = await Observations(request, access).query('gpu', standard_name, window,
        workload_id=workload_id, run_id=run_id)
    return envelope(rows, request=request, status='partial' if reasons else 'available', reason_codes=sorted(reasons),
                    sources=['metadata','tsdb'], total=total)


@router.get("/{workload_id}/timeline", response_model=Envelope[list[TimelineItem]])
def timeline(
    workload_id: str,
    request: Request,
    run_id: str | None = None,
    signals: list[Literal["status", "allocation", "event", "session", "anomaly"]] = Query(["status", "allocation", "event", "session", "anomaly"], max_length=64),
    window: TimeWindow = Depends(time_window),
    paging: CursorPage = Depends(cursor_page),
    store: WorkloadStore = Depends(get_workload_store),
) -> Envelope:
    source = LifecycleStore(store, workload_id, run_id)
    rows, next_cursor = source.page(request, window, paging, signals)
    quality, reasons = store.quality(('pods','namespaces','events') if 'event' in signals else ('pods','namespaces'))
    reasons += ['ANOMALY_NOT_INSTRUMENTED'] if 'anomaly' in signals else []
    if 'allocation' in signals:
        reasons.append('ALLOCATION_COVERAGE_UNVERIFIED')
    return envelope(rows, request=request, next_cursor=next_cursor, limit=paging.limit, status=quality,
                    reason_codes=sorted(set(reasons)), sources=['kubernetes','metadata'])


@router.get("/{workload_id}/checkpoint-events", response_model=Envelope, openapi_extra=PLANNED)
def checkpoint_events(workload_id: str, run_id: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("workloads.checkpoint_events (source not instrumented)")


@router.get("/{workload_id}/scheduling-decisions", response_model=Envelope, openapi_extra=PLANNED)
def scheduling_decisions(workload_id: str, run_id: str | None = None, as_of: datetime | None = Depends(at_time), window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("workloads.scheduling_decisions")


@router.get("/{workload_id}/diagnosis", response_model=Envelope, openapi_extra=PLANNED)
def diagnosis(
    workload_id: str,
    run_id: str | None = None,
    type: str | None = None,
    severity: str | None = None,
    min_confidence: float | None = Query(None, ge=0, le=1),
    window: TimeWindow = Depends(time_window),
) -> Envelope:
    not_implemented("workloads.diagnosis (diag.v0)")


@router.get("/{workload_id}/correlations", response_model=Envelope, openapi_extra=PLANNED)
def correlations(workload_id: str, run_id: str | None = None, standard_name: list[QueryItem] | None = Query(None, max_length=64), event_type: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("workloads.correlations")


@router.get("/{workload_id}/behavior-fingerprint", response_model=Envelope, openapi_extra=PLANNED)
def behavior_fingerprint(workload_id: str, run_id: str | None = None, tier: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("workloads.behavior_fingerprint")


@router.get("/{workload_id}/network-fingerprint", response_model=Envelope, openapi_extra=PLANNED)
def network_fingerprint(
    workload_id: str,
    run_id: str | None = None,
    peer_scope: str | None = None,
    exclude_observer_traffic: bool = True,
    window: TimeWindow = Depends(time_window),
) -> Envelope:
    not_implemented("workloads.network_fingerprint")


@router.get("/{workload_id}/log-fingerprints", response_model=Envelope, openapi_extra=PLANNED)
def log_fingerprints(
    workload_id: str,
    run_id: str | None = None,
    category: str | None = None,
    severity: str | None = None,
    window: TimeWindow = Depends(time_window),
    paging: CursorPage = Depends(cursor_page),
) -> Envelope:
    not_implemented("workloads.log_fingerprints")


@router.get("/{workload_id}/ai-runtime", response_model=Envelope, openapi_extra=PLANNED)
def ai_runtime(workload_id: str, as_of: datetime | None = Depends(at_time)) -> Envelope:
    not_implemented("workloads.ai_runtime")

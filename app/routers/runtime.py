"""Profiling information: AI runtime context, training progress and inference saturation.

Routes keep their original tags so operation IDs stay stable after moving out of the monitoring routers.
"""

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Query, Request

from app.deps.params import TimeWindow, at_time, time_window
from app.deps.tenant import Access, get_access
from app.repositories.workloads import WorkloadStore, get_workload_store
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError
from app.schemas.runtime import AIRuntime, InferenceSaturation, TrainingProgress
from app.services.gpus import cluster_uid
from app.services.runtime import ai_runtime, saturation

router = APIRouter()


@router.get("/workloads/{workload_id}/ai-runtime", response_model=Envelope[AIRuntime], tags=["workloads"])
def ai_runtime_context(workload_id: str, request: Request, as_of: datetime | None = Depends(at_time),
                       store: WorkloadStore = Depends(get_workload_store)) -> Envelope:
    if as_of is not None and as_of > datetime.now(timezone.utc):
        raise ApiError(400, 'INVALID_TIME_RANGE', 'as_of cannot be in the future')
    workload = store.one('workloads', 'workload_id', workload_id)
    if as_of is not None and as_of < workload['observed_at']:
        raise ApiError(409, 'SNAPSHOT_NOT_AVAILABLE', 'historical metadata snapshots are not available')
    run = store.one('workload_runs', 'run_id', workload['latest_run_id']) if workload['latest_run_id'] else None
    allocations = store.allocations([workload_id], run['run_id'] if run else None)
    data, reasons = ai_runtime(workload, run, allocations)
    status, quality_reasons = store.quality()
    return envelope(data, request=request, status=status, reason_codes=sorted(set(reasons) | set(quality_reasons)),
                    sources=['kubernetes', 'metadata'])


@router.get("/training/jobs/{workload_id}/progress", response_model=Envelope[TrainingProgress], tags=["ai-platform"])
def training_progress(workload_id: str, request: Request, run_id: str | None = None,
                      store: WorkloadStore = Depends(get_workload_store)) -> Envelope:
    workload = store.one('workloads', 'workload_id', workload_id)
    selected = run_id or workload['latest_run_id']
    run = store.one('workload_runs', 'run_id', selected) if selected else None
    if run and run['workload_id'] != workload_id:
        raise ApiError(404 if store.access.admin else 403, 'RUN_NOT_FOUND' if store.access.admin else 'TENANT_ACCESS_DENIED', 'run is not available in this workload')
    # The workload SDK step adapter is not deployed; progress is reported as absent, never estimated.
    data = {'workload_id': workload_id, 'run_id': run['run_id'] if run else None, 'progress_ratio': None, 'current_step': None,
            'total_steps': None, 'eta_seconds': None, 'metrics': {}, 'source': None, 'last_updated': None,
            'field_quality': {'progress': {'availability': 'absent', 'missing_reason': 'not_instrumented'}}}
    return envelope(data, request=request, status='not_instrumented', reason_codes=['SDK_ADAPTER_NOT_INSTRUMENTED'], sources=['metadata'])


@router.get("/inference/models/saturation", response_model=Envelope[InferenceSaturation], tags=["ai-platform"])
async def inference_saturation(
    request: Request,
    model_name: str = Query(..., min_length=1, max_length=1024),
    cluster_id: str | None = None,
    signature: str | None = None,
    profile_version: str | None = None,
    window: TimeWindow = Depends(time_window),
    access: Access = Depends(get_access),
) -> Envelope:
    cluster_uid(cluster_id)
    if not access.admin:
        # vLLM series carry scrape names, not Pod UIDs; tenant attribution is unverified (routing spec §5.9).
        raise ApiError(403, 'TENANT_ACCESS_DENIED', 'model saturation requires administrator access until model identity is verified')
    if (window.end - window.start).total_seconds() > 7 * 86400:
        raise ApiError(400, 'INVALID_TIME_RANGE', 'saturation supports at most 7 days')
    data, reasons = await saturation(request.app.state.tsdb, model_name, window)
    data.update(cluster_uid=cluster_uid(), signature=signature, profile_version=profile_version)
    if signature is not None or profile_version is not None:
        reasons.add('PROFILE_VERSION_NOT_MATERIALIZED')
    return envelope(data, request=request, status='partial', reason_codes=sorted(reasons), sources=['tsdb'])

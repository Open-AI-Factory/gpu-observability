from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, Query

from app.deps.params import CursorPage, Page, QueryItem, TimeRange, TimeWindow, at_time, cursor_page, page, time_range, time_window
from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented

router = APIRouter(prefix="/workloads", tags=["workloads"])


@router.get("", response_model=Envelope, openapi_extra=PLANNED)
def list_workloads(
    cluster_id: str | None = None,
    namespace: str | None = None,
    status: str | None = None,
    reason: str | None = None,
    primary_type: str | None = None,
    platform_type: str | None = None,
    owner_kind: str | None = None,
    workload_id: list[QueryItem] | None = Query(None, max_length=64, description="OR within this filter, AND with other filters; deduplicated before pagination"),
    sort: str = Query("-submitted_at"),
    window: TimeWindow = Depends(time_window),
    paging: Page = Depends(page),
) -> Envelope:
    not_implemented("workloads.list")


@router.get("/{workload_id}", response_model=Envelope, openapi_extra=PLANNED)
def get_workload(workload_id: str, run_id: str | None = None, as_of: datetime | None = Depends(at_time)) -> Envelope:
    not_implemented("workloads.get")


@router.get("/{workload_id}/runs", response_model=Envelope, openapi_extra=PLANNED)
def runs(workload_id: str, paging: Page = Depends(page)) -> Envelope:
    not_implemented("workloads.runs")


@router.get("/{workload_id}/status", response_model=Envelope, openapi_extra=PLANNED)
def status(workload_id: str, run_id: str | None = None) -> Envelope:
    not_implemented("workloads.status")


@router.get("/{workload_id}/status-history", response_model=Envelope, openapi_extra=PLANNED)
def status_history(workload_id: str, run_id: str | None = None, window: TimeWindow = Depends(time_window), paging: Page = Depends(page)) -> Envelope:
    not_implemented("workloads.status_history (jct.v1)")


@router.get("/{workload_id}/events", response_model=Envelope, openapi_extra=PLANNED)
def events(
    workload_id: str,
    run_id: str | None = None,
    severity: str | None = None,
    reason: str | None = None,
    event_type: str | None = None,
    window: TimeWindow = Depends(time_window),
    paging: CursorPage = Depends(cursor_page),
) -> Envelope:
    not_implemented("workloads.events (Loki)")


@router.get("/{workload_id}/gpu-usage", response_model=Envelope, openapi_extra=PLANNED)
def gpu_usage(workload_id: str, run_id: str | None = None, standard_name: list[QueryItem] | None = Query(None, max_length=64), window: TimeRange = Depends(time_range)) -> Envelope:
    not_implemented("workloads.gpu_usage (allocation ledger join)")


@router.get("/{workload_id}/timeline", response_model=Envelope, openapi_extra=PLANNED)
def timeline(
    workload_id: str,
    run_id: str | None = None,
    signals: list[Literal["status", "allocation", "event", "session", "anomaly"]] = Query(["status", "allocation", "event", "session", "anomaly"], max_length=64),
    window: TimeWindow = Depends(time_window),
    paging: CursorPage = Depends(cursor_page),
) -> Envelope:
    not_implemented("workloads.timeline")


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

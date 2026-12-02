from datetime import datetime

from fastapi import APIRouter, Depends, Query

from app.deps.params import CursorPage, QueryItem, TimeWindow, at_time, cursor_page, time_window
from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented

router = APIRouter(prefix="/correlation", tags=["correlation"])


@router.get("/resolve", response_model=Envelope, openapi_extra=PLANNED)
def resolve(
    cluster_uid: str | None = None,
    node_uid: str | None = None,
    owner_uid: str | None = None,
    service_uid: str | None = None,
    endpoint_slice_uid: str | None = None,
    pod_uid: str | None = None,
    container_id: str | None = None,
    gpu_uuid: str | None = None,
    scheduler_decision_id: str | None = None,
    request_id: str | None = None,
    trace_id: str | None = None,
    as_of: datetime | None = Depends(at_time),
) -> Envelope:
    not_implemented("correlation.resolve")


@router.get("/timeline", response_model=Envelope, openapi_extra=PLANNED)
def timeline(signals: list[QueryItem] | None = Query(None, max_length=64), window: TimeWindow = Depends(time_window), paging: CursorPage = Depends(cursor_page)) -> Envelope:
    not_implemented("correlation.timeline")


@router.get("/coverage", response_model=Envelope, openapi_extra=PLANNED)
def coverage(analysis: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("correlation.coverage")


@router.get("/dependencies", response_model=Envelope, openapi_extra=PLANNED)
def dependencies(protocol: str | None = None, verdict: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("correlation.dependencies")


@router.get("/evidence/{evidence_id}", response_model=Envelope, openapi_extra=PLANNED)
def evidence(evidence_id: str) -> Envelope:
    not_implemented("correlation.evidence")

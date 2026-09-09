from fastapi import APIRouter, Depends

from app.deps.params import CursorPage, TimeRange, cursor_page, time_range
from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented

router = APIRouter(prefix="/correlation", tags=["correlation"])


@router.get("/resolve", response_model=Envelope)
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
    as_of: str | None = None,
) -> Envelope:
    not_implemented("correlation.resolve")


@router.get("/timeline", response_model=Envelope)
def timeline(signals: str | None = None, window: TimeRange = Depends(time_range), paging: CursorPage = Depends(cursor_page)) -> Envelope:
    not_implemented("correlation.timeline")


@router.get("/coverage", response_model=Envelope)
def coverage(analysis: str | None = None, window: TimeRange = Depends(time_range)) -> Envelope:
    not_implemented("correlation.coverage")


@router.get("/dependencies", response_model=Envelope)
def dependencies(protocol: str | None = None, verdict: str | None = None, window: TimeRange = Depends(time_range)) -> Envelope:
    not_implemented("correlation.dependencies")


@router.get("/evidence/{evidence_id}", response_model=Envelope)
def evidence(evidence_id: str) -> Envelope:
    not_implemented("correlation.evidence")

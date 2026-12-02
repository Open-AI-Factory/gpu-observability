"""Analysis (판독) contract skeletons: diagnosis and fingerprints. Not implemented yet.

Workload-scoped routes keep the workloads tag so operation IDs stay stable.
"""

from fastapi import APIRouter, Depends, Query

from app.deps.params import CursorPage, QueryItem, TimeWindow, cursor_page, time_window
from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented

router = APIRouter()


@router.get("/diagnosis/{diagnosis_id}", response_model=Envelope, openapi_extra=PLANNED, tags=["analysis"])
def get_diagnosis(diagnosis_id: str) -> Envelope:
    not_implemented("diagnosis.get")


@router.get("/workloads/{workload_id}/diagnosis", response_model=Envelope, openapi_extra=PLANNED, tags=["workloads"])
def diagnosis(
    workload_id: str,
    run_id: str | None = None,
    type: str | None = None,
    severity: str | None = None,
    min_confidence: float | None = Query(None, ge=0, le=1),
    window: TimeWindow = Depends(time_window),
) -> Envelope:
    not_implemented("workloads.diagnosis (diag.v0)")


@router.get("/workloads/{workload_id}/correlations", response_model=Envelope, openapi_extra=PLANNED, tags=["workloads"])
def correlations(workload_id: str, run_id: str | None = None, standard_name: list[QueryItem] | None = Query(None, max_length=64), event_type: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("workloads.correlations")


@router.get("/workloads/{workload_id}/behavior-fingerprint", response_model=Envelope, openapi_extra=PLANNED, tags=["workloads"])
def behavior_fingerprint(workload_id: str, run_id: str | None = None, tier: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("workloads.behavior_fingerprint")


@router.get("/workloads/{workload_id}/network-fingerprint", response_model=Envelope, openapi_extra=PLANNED, tags=["workloads"])
def network_fingerprint(
    workload_id: str,
    run_id: str | None = None,
    peer_scope: str | None = None,
    exclude_observer_traffic: bool = True,
    window: TimeWindow = Depends(time_window),
) -> Envelope:
    not_implemented("workloads.network_fingerprint")


@router.get("/workloads/{workload_id}/log-fingerprints", response_model=Envelope, openapi_extra=PLANNED, tags=["workloads"])
def log_fingerprints(
    workload_id: str,
    run_id: str | None = None,
    category: str | None = None,
    severity: str | None = None,
    window: TimeWindow = Depends(time_window),
    paging: CursorPage = Depends(cursor_page),
) -> Envelope:
    not_implemented("workloads.log_fingerprints")

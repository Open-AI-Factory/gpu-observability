from fastapi import APIRouter, Depends, Query

from app.deps.params import CursorPage, QueryItem, TimeRange, TimeWindow, cursor_page, time_range, time_window
from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented

router = APIRouter(tags=["ai-platform"])


@router.get("/ai-platforms/capabilities", response_model=Envelope, openapi_extra=PLANNED)
def capabilities(cluster_id: str | None = None, platform_type: str | None = None, signal_type: str | None = None) -> Envelope:
    not_implemented("ai_platforms.capabilities")


@router.get("/observations", response_model=Envelope, openapi_extra=PLANNED)
def observations(
    domain: str | None = Query(None, pattern="^(ai_runtime|gpu|node|scheduler)$"),
    standard_name: list[QueryItem] | None = Query(None, max_length=64),
    dimensions: list[QueryItem] | None = Query(None, max_length=64),
    filters: str | None = None,
    group_by: list[QueryItem] | None = Query(None, max_length=64),
    workload_id: str | None = None,
    run_id: str | None = None,
    window: TimeRange = Depends(time_range),
    paging: CursorPage = Depends(cursor_page),
) -> Envelope:
    not_implemented("observations.query")


@router.get("/training/jobs/{workload_id}/progress", response_model=Envelope, openapi_extra=PLANNED)
def training_progress(workload_id: str, run_id: str | None = None) -> Envelope:
    not_implemented("training.progress (workload SDK adapter)")


@router.get("/inference/models/saturation", response_model=Envelope, openapi_extra=PLANNED)
def inference_saturation(model_name: str = Query(..., min_length=1, max_length=1024), cluster_id: str | None = None, signature: str | None = None, profile_version: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("inference.saturation")

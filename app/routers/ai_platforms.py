from fastapi import APIRouter, Depends, Query

from app.deps.params import CursorPage, TimeRange, cursor_page, time_range
from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented

router = APIRouter(tags=["ai-platform"])


@router.get("/ai-platforms/capabilities", response_model=Envelope)
def capabilities(cluster_id: str | None = None, platform_type: str | None = None, signal_type: str | None = None) -> Envelope:
    not_implemented("ai_platforms.capabilities")


@router.get("/observations", response_model=Envelope)
def observations(
    domain: str | None = Query(None, pattern="^(ai_runtime|gpu|node|scheduler)$"),
    standard_name: list[str] | None = Query(None),
    dimensions: str | None = None,
    filters: str | None = None,
    group_by: str | None = None,
    workload_id: str | None = None,
    run_id: str | None = None,
    window: TimeRange = Depends(time_range),
    paging: CursorPage = Depends(cursor_page),
) -> Envelope:
    not_implemented("observations.query")


@router.get("/training/jobs/{workload_id}/progress", response_model=Envelope)
def training_progress(workload_id: str, run_id: str | None = None) -> Envelope:
    not_implemented("training.progress (workload SDK adapter)")


@router.get("/inference/models/{model_id:path}/saturation", response_model=Envelope)
def inference_saturation(model_id: str, signature: str | None = None, profile_version: str | None = None, window: TimeRange = Depends(time_range)) -> Envelope:
    not_implemented("inference.saturation")

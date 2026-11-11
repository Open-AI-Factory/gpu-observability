from fastapi import APIRouter, Depends, Query, Request, Response

from app.deps.params import CursorPage, QueryItem, TimeRange, TimeWindow, cursor_page, time_range, time_window
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError, PLANNED, not_implemented
from app.deps.tenant import Access, get_access
from app.schemas.observations import Observation, PlatformCapability
from app.services.observations import Observations
from app.services.quality import PLATFORMS, SIGNALS
from app.services.gpus import cluster_uid
from app.routers.catalog import cached_catalog

router = APIRouter(tags=["ai-platform"])


@router.get("/ai-platforms/capabilities", response_model=Envelope[list[PlatformCapability]], responses={304: {'description': 'Not modified'}})
def capabilities(request: Request, response: Response, cluster_id: str | None = None, platform_type: str | None = None,
                 signal_type: str | None = None, access: Access = Depends(get_access)):
    cluster_uid(cluster_id)
    if platform_type is not None and platform_type not in PLATFORMS or signal_type is not None and signal_type not in SIGNALS:
        raise ApiError(400, 'INVALID_PARAMETER', 'unknown platform_type or signal_type')
    rows = request.app.state.quality.capabilities(access, platform_type, signal_type)
    result = cached_catalog(rows, request, response)
    (result if isinstance(result, Response) else response).headers['Cache-Control'] = 'private, max-age=30'
    if isinstance(result, Envelope):
        result.quality.sources = ['metadata', 'tsdb']
        result.quality.reason_codes = sorted({reason for row in rows for reason in row['reason_codes']})
        result.quality.status = 'stale' if any(r['collection_status']=='stale' for r in rows) else 'partial' if result.quality.reason_codes else 'available'
    return result


@router.get("/observations", response_model=Envelope[list[Observation]])
async def observations(
    request: Request,
    domain: str | None = Query(None, pattern="^(ai_runtime|gpu|node|network|scheduler)$"),
    standard_name: list[QueryItem] | None = Query(None, max_length=64),
    dimensions: list[QueryItem] | None = Query(None, max_length=64),
    filters: str | None = Query(None, max_length=4096),
    group_by: list[QueryItem] | None = Query(None, max_length=64),
    workload_id: str | None = None,
    run_id: str | None = None,
    window: TimeRange = Depends(time_range),
    paging: CursorPage = Depends(cursor_page),
    access: Access = Depends(get_access),
) -> Envelope:
    rows, reasons, following, total = await Observations(request, access).query(domain, standard_name, window,
        dimensions, group_by, filters, workload_id, run_id, paging)
    return envelope(rows, request=request, status='partial' if reasons else 'available', reason_codes=sorted(reasons),
        sources=['metadata','tsdb'] if workload_id or not access.admin else ['tsdb'], next_cursor=following, total=total, limit=paging.limit)


@router.get("/training/jobs/{workload_id}/progress", response_model=Envelope, openapi_extra=PLANNED)
def training_progress(workload_id: str, run_id: str | None = None) -> Envelope:
    not_implemented("training.progress (workload SDK adapter)")


@router.get("/inference/models/saturation", response_model=Envelope, openapi_extra=PLANNED)
def inference_saturation(model_name: str = Query(..., min_length=1, max_length=1024), cluster_id: str | None = None, signature: str | None = None, profile_version: str | None = None, window: TimeWindow = Depends(time_window)) -> Envelope:
    not_implemented("inference.saturation")

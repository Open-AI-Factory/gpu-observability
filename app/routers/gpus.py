from fastapi import APIRouter, Depends, Query

from app.deps.params import Page, TimeRange, page, time_range
from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented

router = APIRouter(prefix="/gpus", tags=["gpus"])


@router.get("", response_model=Envelope)
def list_gpus(
    cluster_id: str | None = None,
    node_name: str | None = None,
    gpu_vendor: str | None = None,
    gpu_model: str | None = None,
    capability_profile: str | None = None,
    allocation_mode: str | None = Query(None, pattern="^(physical|extended_resource|mig|passthrough|dra)$"),
    allocated: bool | None = None,
    paging: Page = Depends(page),
) -> Envelope:
    not_implemented("gpus.list")


# literal segment must be declared before /{gpu_uuid}
@router.get("/anomalies", response_model=Envelope)
def anomalies(
    cluster_id: str | None = None,
    node_name: str | None = None,
    severity: str | None = None,
    reason: str | None = None,
    source: str | None = None,
    window: TimeRange = Depends(time_range),
    paging: Page = Depends(page),
) -> Envelope:
    not_implemented("gpus.anomalies")


@router.get("/{gpu_uuid}", response_model=Envelope)
def get_gpu(gpu_uuid: str) -> Envelope:
    not_implemented("gpus.get")


@router.get("/{gpu_uuid}/metrics", response_model=Envelope)
def gpu_metrics(
    gpu_uuid: str,
    metric: list[str] | None = Query(None, description="standard_name, repeatable"),
    entity_scope: str | None = Query(None, pattern="^(physical_gpu|gpu_instance)$"),
    include_native: bool = False,
    window: TimeRange = Depends(time_range),
) -> Envelope:
    not_implemented("gpus.metrics")


@router.get("/{gpu_uuid}/instances", response_model=Envelope)
def gpu_instances(gpu_uuid: str, as_of: str | None = None) -> Envelope:
    not_implemented("gpus.instances")


@router.get("/{gpu_uuid}/allocations", response_model=Envelope)
def gpu_allocations(gpu_uuid: str, window: TimeRange = Depends(time_range), paging: Page = Depends(page)) -> Envelope:
    not_implemented("gpus.allocations")

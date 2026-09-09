from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, Query, Request

from app import settings
from app.deps.params import Page, QueryItem, TimeRange, TimeWindow, at_time, page, time_range, time_window
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError, PLANNED, not_implemented
from app.schemas.resources import GPUAnomaly, GPUDetail, GPURecord, MetricSeries
from app.services.gpus import GPUService, absent, cluster_uid, get_gpu_service

router = APIRouter(prefix="/gpus", tags=["gpus"])


@router.get("", response_model=Envelope[list[GPURecord]], response_model_exclude_unset=True)
async def list_gpus(
    request: Request,
    cluster_id: str | None = None,
    node_name: str | None = None,
    gpu_vendor: str | None = None,
    gpu_model: str | None = None,
    capability_profile: str | None = Query(None, pattern="^(" + "|".join(settings.CAPABILITY_PROFILES) + ")$"),
    allocation_mode: str | None = Query(None, pattern="^(physical|extended_resource|mig|passthrough|dra)$"),
    allocated: bool | None = None,
    gpu_uuid: list[QueryItem] | None = Query(None, max_length=64, description="Physical GPU UUIDs; OR within this filter, AND with other filters"),
    include: list[Literal["metrics"]] | None = Query(None, max_length=64),
    paging: Page = Depends(page),
    service: GPUService = Depends(get_gpu_service),
) -> Envelope:
    if gpu_uuid and any(value.startswith("MIG-") for value in gpu_uuid):
        raise ApiError(400, "INVALID_PARAMETER", "gpu_uuid list filters physical GPUs; use MIG detail for an instance")
    cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    rows = service.inventory(snapshot)
    filters = {"node_name": node_name, "gpu_vendor": gpu_vendor, "gpu_model": gpu_model, "capability_profile": capability_profile, "allocation_mode": allocation_mode}
    rows = [row for row in rows if all(value is None or row.get(key) == value for key, value in filters.items())]
    if gpu_uuid is not None:
        selected_ids = set(gpu_uuid)
        rows = [row for row in rows if row["gpu_uuid"] in selected_ids]
    if allocated is not None:
        # Allocation is unknown. Neither true nor false may match an unknown value.
        rows = []
    with_metrics = "metrics" in (include or [])
    data = [{k: v for k, v in row.items() if k != "metrics" or with_metrics} for row in rows]
    offset = (paging.page - 1) * paging.limit
    selected = data[offset:offset + paging.limit]
    reasons = snapshot.reasons | {"NOT_INSTRUMENTED"}
    if with_metrics:
        reasons.update(reason for row in selected for metric in row["metrics"] for reason in metric["reason_codes"])
    return envelope(selected, request=request, total=len(data), page=paging.page, limit=paging.limit, status="stale" if snapshot.stale else "partial", reason_codes=sorted(reasons), sources=["dcgm", "kube-state-metrics"])


# literal segment must be declared before /{gpu_uuid}
@router.get("/anomalies", response_model=Envelope[list[GPUAnomaly]], response_model_exclude_unset=True)
async def anomalies(
    request: Request,
    cluster_id: str | None = None,
    node_name: str | None = None,
    severity: str | None = None,
    reason: str | None = None,
    source: str | None = None,
    window: TimeWindow = Depends(time_window),
    paging: Page = Depends(page),
    service: GPUService = Depends(get_gpu_service),
) -> Envelope:
    cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    filters = {"node_name": node_name, "severity": severity, "reason": reason, "source": source}
    rows = []
    observed = snapshot.source_observed_at.get("alerts", snapshot.observed_at)
    for row in service.anomalies(snapshot):
        detected = datetime.fromisoformat(row["detected_at"]).timestamp()
        active_until = observed if row["state"] in ("pending", "firing") else detected
        if (
            detected <= min(active_until, window.end.timestamp())
            and window.start.timestamp() <= active_until
            and all(value is None or row.get(key) == value for key, value in filters.items())
        ):
            rows.append(row)
    offset = (paging.page - 1) * paging.limit
    return envelope(rows[offset:offset + paging.limit], request=request, total=len(rows), page=paging.page, limit=paging.limit, status="stale" if snapshot.stale else "partial", reason_codes=sorted(snapshot.reasons | {"HISTORY_NOT_AVAILABLE"}), sources=["prometheus_rule"])


@router.get("/{gpu_uuid}", response_model=Envelope[GPUDetail], response_model_exclude_unset=True)
async def get_gpu(gpu_uuid: str, request: Request, service: GPUService = Depends(get_gpu_service)) -> Envelope:
    snapshot = await service.snapshot()
    gpu, child = service.resolve(snapshot, gpu_uuid)
    if child:
        gpu["mig_uuid"] = gpu_uuid
        gpu["entity_scope"] = "gpu_instance"
        gpu["gpu_instance_id"] = child
        gpu["metrics"] = [row for row in gpu["metrics"] if row["entity_scope"] == "gpu_instance" and row["labels"].get("gpu_instance_id") == child]
    gpu["events"] = absent()
    gpu["anomalies"] = [row for row in service.anomalies(snapshot) if row["gpu_uuid"] == gpu["gpu_uuid"]][:5]
    reasons = snapshot.reasons | {"NOT_INSTRUMENTED"}
    for metric in gpu["metrics"]:
        reasons.update(metric["reason_codes"])
    return envelope(gpu, request=request, status="stale" if snapshot.stale else "partial", reason_codes=sorted(reasons), sources=["dcgm", "prometheus_rule"])


@router.get("/{gpu_uuid}/metrics", response_model=Envelope[list[MetricSeries]], response_model_exclude_unset=True)
async def gpu_metrics(
    gpu_uuid: str,
    request: Request,
    standard_name: list[QueryItem] | None = Query(None, max_length=64, description="catalog standard_name, repeatable"),
    entity_scope: str | None = Query(None, pattern="^(physical_gpu|gpu_instance)$"),
    include_native: bool = True,
    window: TimeRange = Depends(time_range),
    service: GPUService = Depends(get_gpu_service),
) -> Envelope:
    rows, reasons = await service.metrics(gpu_uuid, window, standard_name, entity_scope, include_native)
    status = "partial" if reasons or any(row["availability"] != "available" for row in rows) else "available"
    if reasons == {"STALE_SAMPLE"}:
        status = "stale"
    return envelope(rows, request=request, status=status, reason_codes=sorted(reasons), sources=["dcgm"])


@router.get("/{gpu_uuid}/instances", response_model=Envelope, openapi_extra=PLANNED)
def gpu_instances(gpu_uuid: str, as_of: datetime | None = Depends(at_time)) -> Envelope:
    not_implemented("gpus.instances")


@router.get("/{gpu_uuid}/allocations", response_model=Envelope, openapi_extra=PLANNED)
def gpu_allocations(gpu_uuid: str, window: TimeWindow = Depends(time_window), paging: Page = Depends(page)) -> Envelope:
    not_implemented("gpus.allocations")

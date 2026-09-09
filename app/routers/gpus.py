from datetime import datetime

from fastapi import APIRouter, Depends, Query, Request

from app.deps.params import Page, TimeRange, page, time_range
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import not_implemented
from app.services.gpus import GPUService, absent, cluster_uid, get_gpu_service

router = APIRouter(prefix="/gpus", tags=["gpus"])


@router.get("", response_model=Envelope)
async def list_gpus(
    request: Request,
    cluster_id: str | None = None,
    node_name: str | None = None,
    gpu_vendor: str | None = None,
    gpu_model: str | None = None,
    capability_profile: str | None = None,
    allocation_mode: str | None = Query(None, pattern="^(physical|extended_resource|mig|passthrough|dra)$"),
    allocated: bool | None = None,
    paging: Page = Depends(page),
    service: GPUService = Depends(get_gpu_service),
) -> Envelope:
    cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    rows = service.inventory(snapshot)
    filters = {"node_name": node_name, "gpu_vendor": gpu_vendor, "gpu_model": gpu_model, "capability_profile": capability_profile, "allocation_mode": allocation_mode}
    rows = [row for row in rows if all(value is None or row.get(key) == value for key, value in filters.items())]
    if allocated is not None:
        # Allocation is unknown. Neither true nor false may match an unknown value.
        rows = []
    data = [{k: v for k, v in row.items() if k != "metrics"} for row in rows]
    offset = (paging.page - 1) * paging.limit
    return envelope(data[offset:offset + paging.limit], request=request, total=len(data), status="stale" if snapshot.stale else "partial", reason_codes=sorted(snapshot.reasons | {"NOT_INSTRUMENTED"}), sources=["dcgm", "kube-state-metrics"])


# literal segment must be declared before /{gpu_uuid}
@router.get("/anomalies", response_model=Envelope)
async def anomalies(
    request: Request,
    cluster_id: str | None = None,
    node_name: str | None = None,
    severity: str | None = None,
    reason: str | None = None,
    source: str | None = None,
    window: TimeRange = Depends(time_range),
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
    return envelope(rows[offset:offset + paging.limit], request=request, total=len(rows), status="stale" if snapshot.stale else "partial", reason_codes=sorted(snapshot.reasons | {"HISTORY_NOT_AVAILABLE"}), sources=["prometheus_rule"])


@router.get("/{gpu_uuid}", response_model=Envelope)
async def get_gpu(gpu_uuid: str, request: Request, service: GPUService = Depends(get_gpu_service)) -> Envelope:
    snapshot = await service.snapshot()
    gpu, child = service.resolve(snapshot, gpu_uuid)
    if child:
        gpu["entity_scope"] = "gpu_instance"
        gpu["gpu_instance_id"] = child
        gpu["metrics"] = [row for row in gpu["metrics"] if row["entity_scope"] == "gpu_instance" and row["labels"].get("gpu_instance_id") == child]
    gpu["events"] = absent()
    gpu["anomalies"] = [row for row in service.anomalies(snapshot) if row["gpu_uuid"] == gpu["gpu_uuid"]][:5]
    reasons = snapshot.reasons | {"NOT_INSTRUMENTED"}
    for metric in gpu["metrics"]:
        reasons.update(metric["reason_codes"])
    return envelope(gpu, request=request, status="stale" if snapshot.stale else "partial", reason_codes=sorted(reasons), sources=["dcgm", "prometheus_rule"])


@router.get("/{gpu_uuid}/metrics", response_model=Envelope)
async def gpu_metrics(
    gpu_uuid: str,
    request: Request,
    metric: list[str] | None = Query(None, description="standard_name, repeatable"),
    entity_scope: str | None = Query(None, pattern="^(physical_gpu|gpu_instance)$"),
    include_native: bool = True,
    window: TimeRange = Depends(time_range),
    service: GPUService = Depends(get_gpu_service),
) -> Envelope:
    rows, reasons = await service.metrics(gpu_uuid, window, metric, entity_scope, include_native)
    status = "partial" if reasons or any(row["availability"] != "available" for row in rows) else "available"
    if reasons == {"STALE_SAMPLE"}:
        status = "stale"
    return envelope(rows, request=request, status=status, reason_codes=sorted(reasons), sources=["dcgm"])


@router.get("/{gpu_uuid}/instances", response_model=Envelope)
def gpu_instances(gpu_uuid: str, as_of: str | None = None) -> Envelope:
    not_implemented("gpus.instances")


@router.get("/{gpu_uuid}/allocations", response_model=Envelope)
def gpu_allocations(gpu_uuid: str, window: TimeRange = Depends(time_range), paging: Page = Depends(page)) -> Envelope:
    not_implemented("gpus.allocations")

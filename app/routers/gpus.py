from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, Query, Request

from app import settings
from app.adapters.kube import db_call
from app.deps.params import Page, QueryItem, TimeRange, TimeWindow, at_time, page, time_range, time_window
from app.deps.tenant import Access, get_access
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError
from app.schemas.resources import AllocationEntry, GPUAnomaly, GPUDetail, GPUInstance, GPURecord, MetricSeries
from app.services import allocations
from app.services.gpus import GPUService, absent, cluster_uid, get_gpu_service

router = APIRouter(prefix="/gpus", tags=["gpus"])


def allocation_reasons(available: bool) -> set[str]:
    return {'ALLOCATION_IDENTITY_DERIVED'} if available else set()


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
    current, available = await allocations.current(request, service)
    if available:
        rows = [{**row, "allocation": allocations.field(current.get(row["gpu_uuid"], []), True)} if row["gpu_uuid"] else row for row in rows]
    if allocated is not None:
        # Unknown allocation matches neither true nor false.
        rows = [row for row in rows if row["allocation"].get("state") == ("allocated" if allocated else "unallocated")]
    with_metrics = "metrics" in (include or [])
    data = [{k: v for k, v in row.items() if k != "metrics" or with_metrics} for row in rows]
    offset = (paging.page - 1) * paging.limit
    selected = data[offset:offset + paging.limit]
    reasons = snapshot.reasons | {"NOT_INSTRUMENTED"} | allocation_reasons(available)
    if with_metrics:
        reasons.update(reason for row in selected for metric in row["metrics"] for reason in metric["reason_codes"])
    return envelope(selected, request=request, total=len(data), page=paging.page, limit=paging.limit, status="stale" if snapshot.stale else "partial", reason_codes=sorted(reasons), sources=["dcgm", "kube-state-metrics"] + (["metadata"] if available else []))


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
    current, available = await allocations.current(request, service)
    if available:
        gpu["allocation"] = allocations.field([e for e in current.get(gpu["gpu_uuid"], []) if not child or e["partition_id"] == child], True)
    gpu["events"] = absent()
    gpu["anomalies"] = [row for row in service.anomalies(snapshot) if row["gpu_uuid"] == gpu["gpu_uuid"]][:5]
    reasons = snapshot.reasons | {"NOT_INSTRUMENTED"} | allocation_reasons(available)
    for metric in gpu["metrics"]:
        reasons.update(metric["reason_codes"])
    return envelope(gpu, request=request, status="stale" if snapshot.stale else "partial", reason_codes=sorted(reasons), sources=["dcgm", "prometheus_rule"] + (["metadata"] if available else []))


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


@router.get("/{gpu_uuid}/instances", response_model=Envelope[list[GPUInstance]])
async def gpu_instances(gpu_uuid: str, request: Request, as_of: datetime | None = Depends(at_time), service: GPUService = Depends(get_gpu_service)) -> Envelope:
    if service.tenant_scoped:
        raise ApiError(403, 'TENANT_ACCESS_DENIED', 'MIG instances require verified partition ownership')
    snapshot = await service.snapshot()
    if as_of is not None and abs((as_of - datetime.fromtimestamp(snapshot.observed_at, timezone.utc)).total_seconds()) > settings.GPU_CACHE_SECONDS:
        raise ApiError(409, 'SNAPSHOT_NOT_AVAILABLE', 'MIG instance generations are not stored; only the current inventory is available')
    gpu, _ = service.resolve(snapshot, gpu_uuid)
    current, available = await allocations.current(request, service)
    found = {}
    for row in snapshot.rows("dcgm"):
        labels = row["metric"]
        child = labels.get("GPU_I_ID") or labels.get("gpu_instance_id")
        if labels.get("UUID", labels.get("gpu_uuid")) == gpu["gpu_uuid"] and child:
            found.setdefault(child, set()).add((labels.get("GPU_I_UUID"), labels.get("GPU_I_PROFILE")))
    reasons = {'GENERATION_NOT_INSTRUMENTED'} | allocation_reasons(available)
    data = []
    for child, identities in sorted(found.items()):
        if len(identities) > 1:
            reasons.add('DUPLICATE_SAMPLE_CONFLICT')
        mig_uuid, profile = next(iter(identities)) if len(identities) == 1 else (None, None)
        data.append({'gpu_uuid': gpu['gpu_uuid'], 'gpu_instance_id': child, 'mig_uuid': mig_uuid, 'profile': profile, 'node_name': gpu['node_name'],
                     'allocation': allocations.field([e for e in current.get(gpu['gpu_uuid'], []) if e['partition_id'] == child], available),
                     'field_quality': {'generation': absent(), 'valid_from': absent(),
                                       'mig_uuid': {'availability': 'available' if mig_uuid else 'absent', 'missing_reason': None if mig_uuid else 'not_exposed'}}})
    return envelope(data, request=request, status='stale' if snapshot.stale else 'partial', reason_codes=sorted(snapshot.reasons | reasons),
                    sources=['dcgm'] + (['metadata'] if available else []))


@router.get("/{gpu_uuid}/allocations", response_model=Envelope[list[AllocationEntry]])
async def gpu_allocations(gpu_uuid: str, request: Request, window: TimeWindow = Depends(time_window), paging: Page = Depends(page),
                          service: GPUService = Depends(get_gpu_service), access: Access = Depends(get_access)) -> Envelope:
    snapshot = await service.snapshot()
    gpu, child = service.resolve(snapshot, gpu_uuid)
    # Tenants see only verified intervals in their namespaces; derived exporter intervals are administrator-only.
    rows, total = await db_call(allocations.history, request.app.state.database, gpu['gpu_uuid'], window, paging,
                                not access.admin, None if access.admin else access.namespaces, child)
    reasons = {'HISTORY_INCOMPLETE'} | ({'ALLOCATION_IDENTITY_DERIVED'} if any(r['identity_status'] == 'DERIVED' for r in rows) else set())
    return envelope(rows, request=request, total=total, page=paging.page, limit=paging.limit, status='partial',
                    reason_codes=sorted(reasons), sources=['metadata'])

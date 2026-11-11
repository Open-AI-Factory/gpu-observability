from collections import Counter

from fastapi import APIRouter, Depends, Request

from app.schemas.envelope import Envelope, envelope
from app.schemas.resources import ClusterRecord, GPUSummary, NodeRecord
from app import settings
from app.deps.params import Page, page
from app.services import allocations
from app.services.gpus import GPUService, absent, cluster_uid, get_gpu_service
from app.services.infrastructure import cluster_record, node_records, quality

router = APIRouter(prefix="/clusters", tags=["clusters"])


@router.get("", response_model=Envelope[list[ClusterRecord]], response_model_exclude_unset=True)
async def list_clusters(request: Request, paging: Page = Depends(page), service: GPUService = Depends(get_gpu_service)) -> Envelope:
    snapshot = await service.snapshot()
    data = cluster_record(service, snapshot, node_records(service, snapshot))
    status, reasons = quality(snapshot, [data])
    return envelope([data] if paging.page == 1 else [], request=request, total=1, page=paging.page, limit=paging.limit, status=status, reason_codes=reasons, sources=["kube-state-metrics", "dcgm"])


@router.get("/{cluster_id}", response_model=Envelope[ClusterRecord], response_model_exclude_unset=True)
async def get_cluster(cluster_id: str, request: Request, service: GPUService = Depends(get_gpu_service)) -> Envelope:
    cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    data = cluster_record(service, snapshot, node_records(service, snapshot))
    status, reasons = quality(snapshot, [data])
    return envelope(data, request=request, status=status, reason_codes=reasons, sources=["kube-state-metrics", "dcgm"])


@router.get("/{cluster_id}/gpu-summary", response_model=Envelope[GPUSummary], response_model_exclude_unset=True)
async def gpu_summary(cluster_id: str, request: Request, service: GPUService = Depends(get_gpu_service)) -> Envelope:
    uid = cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    inventory = service.inventory(snapshot)
    physical = [row for row in inventory if row["gpu_uuid"] is not None]
    values = [m["value"] for row in physical for m in row["metrics"] if m["standard_name"] == "gpu_utilization_ratio" and m["entity_scope"] == "physical_gpu" and m["availability"] == "available" and m["value"] is not None]
    faults = {row["gpu_uuid"] for row in service.anomalies(snapshot) if row["state"] == "firing" and row["severity"] in {"critical", "high"}}
    known = {row["gpu_uuid"] for row in physical}
    total = len(physical) if physical else None
    passthrough = [row["resource_count"] for row in inventory if row["gpu_uuid"] is None]
    resource_total = sum(passthrough) if settings.PASSTHROUGH_RESOURCES and "ksm" in snapshot.parts and all(value is not None for value in passthrough) else None
    current, available = await allocations.current(request, service)
    # A physical GPU with any current whole or partition allocation counts as allocated.
    allocated = len(known & current.keys()) if available and total is not None else None
    allocation_quality = {"availability": "degraded", "missing_reason": None} if allocated is not None else absent("collector_unavailable" if not service.tenant_scoped else "not_instrumented")
    data = {
        "cluster_uid": uid,
        "total_gpus": total,
        "allocated_gpus": allocated, "available_gpus": total - allocated if allocated is not None else None,
        "faulted_gpus": len(known & faults) if "alerts" in snapshot.parts and total is not None else None,
        "avg_utilization_ratio": sum(values) / len(values) if values else None,
        "utilization_window": "instant",
        "utilization_sampled_gpus": len(values),
        "by_capability_profile": dict(Counter(row["capability_profile"] for row in physical)),
        "by_gpu_model": dict(Counter(row["gpu_model"] or "unknown" for row in physical)),
        "inventory_counts": {
            "physical_gpu": total,
            "gpu_instance": sum(len(row["gpu_instance_ids"]) for row in physical) if total is not None else None,
            "passthrough_resource": resource_total,
        },
        "field_quality": {
            "allocated_gpus": allocation_quality, "available_gpus": allocation_quality,
            "total_gpus": {"availability": "available" if total is not None else "absent", "missing_reason": None if total is not None else ("not_exposed" if "dcgm" in snapshot.parts else "collector_unavailable")},
            "faulted_gpus": {"availability": "available" if "alerts" in snapshot.parts and total is not None else "absent", "missing_reason": None if "alerts" in snapshot.parts and total is not None else "collector_unavailable"},
            "avg_utilization_ratio": {"availability": "available" if values and len(values) == len(physical) else ("degraded" if values else "absent"), "missing_reason": None if values else "not_exposed"},
        },
    }
    reasons = snapshot.reasons | {"NOT_INSTRUMENTED"} | ({"ALLOCATION_IDENTITY_DERIVED"} if allocated is not None else set())
    return envelope(data, request=request, status="stale" if snapshot.stale else "partial", reason_codes=sorted(reasons),
                    sources=["dcgm", "kube-state-metrics", "prometheus_rule"] + (["metadata"] if allocated is not None else []))


@router.get("/{cluster_id}/nodes", response_model=Envelope[list[NodeRecord]], response_model_exclude_unset=True)
async def cluster_nodes(cluster_id: str, request: Request, gpu_only: bool = False, paging: Page = Depends(page), service: GPUService = Depends(get_gpu_service)) -> Envelope:
    cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    rows = [row for row in node_records(service, snapshot) if not gpu_only or row["has_gpu"]]
    status, reasons = quality(snapshot, rows)
    offset = (paging.page - 1) * paging.limit
    return envelope(rows[offset:offset + paging.limit], request=request, total=len(rows), page=paging.page, limit=paging.limit, status=status, reason_codes=reasons, sources=["kube-state-metrics", "dcgm"])

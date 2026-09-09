from collections import Counter

from fastapi import APIRouter, Depends, Request

from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import not_implemented
from app import settings
from app.services.gpus import GPUService, absent, cluster_uid, get_gpu_service

router = APIRouter(prefix="/clusters", tags=["clusters"])


@router.get("", response_model=Envelope)
def list_clusters() -> Envelope:
    not_implemented("clusters.list")


@router.get("/{cluster_id}", response_model=Envelope)
def get_cluster(cluster_id: str) -> Envelope:
    not_implemented("clusters.get")


@router.get("/{cluster_id}/gpu-summary", response_model=Envelope)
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
    data = {
        "cluster_uid": uid,
        "total_gpus": total,
        "allocated_gpus": None, "available_gpus": None,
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
            "allocated_gpus": absent(), "available_gpus": absent(),
            "total_gpus": {"availability": "available" if total is not None else "absent", "missing_reason": None if total is not None else ("not_exposed" if "dcgm" in snapshot.parts else "collector_unavailable")},
            "faulted_gpus": {"availability": "available" if "alerts" in snapshot.parts and total is not None else "absent", "missing_reason": None if "alerts" in snapshot.parts and total is not None else "collector_unavailable"},
            "avg_utilization_ratio": {"availability": "available" if values and len(values) == len(physical) else ("degraded" if values else "absent"), "missing_reason": None if values else "not_exposed"},
        },
    }
    return envelope(data, request=request, status="stale" if snapshot.stale else "partial", reason_codes=sorted(snapshot.reasons | {"NOT_INSTRUMENTED"}), sources=["dcgm", "kube-state-metrics", "prometheus_rule"])


@router.get("/{cluster_id}/nodes", response_model=Envelope)
def cluster_nodes(cluster_id: str, gpu_only: bool = False) -> Envelope:
    not_implemented("clusters.nodes")

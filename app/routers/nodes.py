from fastapi import APIRouter, Depends, Path, Query, Request

from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError
from app.schemas.resources import GPURecord, NodeRecord
from app.deps.params import Page, page
from app.services import allocations
from app.services.gpus import GPUService, cluster_uid, get_gpu_service
from app.services.infrastructure import NODE_NAME_PATTERN, find_node, node_records, quality
from app import settings

router = APIRouter(tags=["nodes"])


@router.get("/nodes", response_model=Envelope[list[NodeRecord]], response_model_exclude_unset=True)
async def list_nodes(request: Request, cluster_id: str | None = None, capability_profile: str | None = Query(None, pattern="^(" + "|".join(settings.CAPABILITY_PROFILES) + ")$"), gpu_vendor: str | None = None, paging: Page = Depends(page), service: GPUService = Depends(get_gpu_service)) -> Envelope:
    cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    rows = [row for row in node_records(service, snapshot) if (not capability_profile or capability_profile in {row["capability_profile"], *row["capability_profiles"]}) and (not gpu_vendor or gpu_vendor in row["gpu_vendors"])]
    status, reasons = quality(snapshot, rows)
    offset = (paging.page - 1) * paging.limit
    return envelope(rows[offset:offset + paging.limit], request=request, total=len(rows), page=paging.page, limit=paging.limit, status=status, reason_codes=reasons, sources=["kube-state-metrics", "dcgm"])


@router.get("/clusters/{cluster_id}/nodes/{node_name}", response_model=Envelope[NodeRecord], response_model_exclude_unset=True)
async def get_node(request: Request, cluster_id: str, node_name: str = Path(..., max_length=253, pattern=NODE_NAME_PATTERN), service: GPUService = Depends(get_gpu_service)) -> Envelope:
    cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    rows = node_records(service, snapshot)
    if service.tenant_scoped and node_name not in {row['node_name'] for row in rows}:
        raise ApiError(403, 'TENANT_ACCESS_DENIED', 'resource is outside the verified tenant scope')
    data = find_node(rows, node_name, snapshot)
    status, reasons = quality(snapshot, [data])
    return envelope(data, request=request, status=status, reason_codes=reasons, sources=[data["source"], "dcgm"])


@router.get("/clusters/{cluster_id}/nodes/{node_name}/gpus", response_model=Envelope[list[GPURecord]], response_model_exclude_unset=True)
async def node_gpus(request: Request, cluster_id: str, node_name: str = Path(..., max_length=253, pattern=NODE_NAME_PATTERN), paging: Page = Depends(page), service: GPUService = Depends(get_gpu_service)) -> Envelope:
    cluster_uid(cluster_id)
    snapshot = await service.snapshot()
    inventory = service.inventory(snapshot)
    if service.tenant_scoped and node_name not in {row['node_name'] for row in inventory}:
        raise ApiError(403, 'TENANT_ACCESS_DENIED', 'resource is outside the verified tenant scope')
    find_node(node_records(service, snapshot), node_name, snapshot)
    current, available = await allocations.current(request, service)
    rows = [{k: v for k, v in row.items() if k != "metrics"} | ({"allocation": allocations.field(current.get(row["gpu_uuid"], []), True)} if available and row["gpu_uuid"] else {})
            for row in inventory if row["node_name"] == node_name]
    offset = (paging.page - 1) * paging.limit
    reasons = snapshot.reasons | {"NOT_INSTRUMENTED"} | ({"ALLOCATION_IDENTITY_DERIVED"} if available else set())
    return envelope(rows[offset:offset + paging.limit], request=request, total=len(rows), page=paging.page, limit=paging.limit, status="stale" if snapshot.stale else "partial", reason_codes=sorted(reasons), sources=["dcgm", "kube-state-metrics"])

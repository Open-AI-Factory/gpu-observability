from fastapi import APIRouter, Depends, Request

from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError, not_implemented
from app.services.gpus import GPUService, get_gpu_service

router = APIRouter(prefix="/nodes", tags=["nodes"])


@router.get("", response_model=Envelope)
def list_nodes(cluster_id: str | None = None, capability_profile: str | None = None, gpu_vendor: str | None = None) -> Envelope:
    not_implemented("nodes.list")


@router.get("/{node_name}", response_model=Envelope)
def get_node(node_name: str, cluster_id: str | None = None) -> Envelope:
    not_implemented("nodes.get")


@router.get("/{node_name}/gpus", response_model=Envelope)
async def node_gpus(node_name: str, request: Request, service: GPUService = Depends(get_gpu_service)) -> Envelope:
    snapshot = await service.snapshot()
    inventory = service.inventory(snapshot)
    known = {r["node_name"] for r in inventory} | {r["metadata"]["name"] for r in snapshot.nodes} | {r["metric"].get("node") for r in snapshot.rows("ksm")}
    if node_name not in known:
        if "SOURCE_UNAVAILABLE" in snapshot.reasons:
            raise ApiError(503, "BACKEND_UNAVAILABLE", "node inventory is incomplete", {"backend": "inventory"})
        raise ApiError(404, "NODE_NOT_FOUND", "node not found")
    rows = [{k: v for k, v in row.items() if k != "metrics"} for row in inventory if row["node_name"] == node_name]
    return envelope(rows, request=request, status="stale" if snapshot.stale else "partial", reason_codes=sorted(snapshot.reasons | {"NOT_INSTRUMENTED"}), sources=["dcgm", "kube-state-metrics"])

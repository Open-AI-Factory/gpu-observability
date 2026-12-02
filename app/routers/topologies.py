import hashlib
import json
import time

from fastapi import APIRouter, Depends, Query, Request, Response

from app.adapters.topology import load_topology
from app import settings
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError
from app.schemas.resources import TopologyGraph
from app.services.gpus import GPUService, cluster_uid, get_gpu_service
from app.services.topologies import topology_graph

router = APIRouter(prefix="/clusters", tags=["topologies"])


@router.get("/{cluster_id}/topology", response_model=Envelope[TopologyGraph], response_model_exclude_unset=True, responses={304: {"description": "Not modified; no body"}})
async def topology(cluster_id: str, request: Request, response: Response, version: str | None = Query(None, max_length=128), service: GPUService = Depends(get_gpu_service)):
    uid = cluster_uid(cluster_id)
    measured, evidence_digest = load_topology(uid)
    if version is not None and (measured is None or version != measured.version):
        raise ApiError(404, "TOPOLOGY_NOT_FOUND", "topology version not found")
    live = await service.snapshot()
    data, status, reasons = topology_graph(service, live, measured, evidence_digest)
    digest = hashlib.sha256(json.dumps([data, status, reasons], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    tag = f'"{digest}"'
    now = time.time()
    remaining = settings.GPU_CACHE_SECONDS - (now - live.observed_at)
    if measured:
        remaining = min(remaining, settings.TOPOLOGY_MAX_AGE_SECONDS - (now - measured.captured_at.timestamp()))
    max_age = 0 if live.stale else max(0, int(remaining))
    headers = {"ETag": "W/" + tag, "Cache-Control": f"private, max-age={max_age}", "Vary": "Authorization"}
    tags = [value.strip().removeprefix("W/") for value in request.headers.get("If-None-Match", "").split(",")]
    if tag in tags or "*" in tags:
        return Response(status_code=304, headers=headers)
    response.headers.update(headers)
    return envelope(data, request=request, status=status, reason_codes=reasons, sources=["inventory", "nvidia-smi"] if measured else ["inventory"])

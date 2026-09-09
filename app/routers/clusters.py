from fastapi import APIRouter

from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented

router = APIRouter(prefix="/clusters", tags=["clusters"])


@router.get("", response_model=Envelope)
def list_clusters() -> Envelope:
    not_implemented("clusters.list")


@router.get("/{cluster_id}", response_model=Envelope)
def get_cluster(cluster_id: str) -> Envelope:
    not_implemented("clusters.get")


@router.get("/{cluster_id}/gpu-summary", response_model=Envelope)
def gpu_summary(cluster_id: str) -> Envelope:
    not_implemented("clusters.gpu_summary")


@router.get("/{cluster_id}/nodes", response_model=Envelope)
def cluster_nodes(cluster_id: str, gpu_only: bool = False) -> Envelope:
    not_implemented("clusters.nodes")

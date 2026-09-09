from fastapi import APIRouter

from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented

router = APIRouter(prefix="/nodes", tags=["nodes"])


@router.get("", response_model=Envelope)
def list_nodes(cluster_id: str | None = None, capability_profile: str | None = None, gpu_vendor: str | None = None) -> Envelope:
    not_implemented("nodes.list")


@router.get("/{node_name}", response_model=Envelope)
def get_node(node_name: str, cluster_id: str | None = None) -> Envelope:
    not_implemented("nodes.get")


@router.get("/{node_name}/gpus", response_model=Envelope)
def node_gpus(node_name: str) -> Envelope:
    not_implemented("nodes.gpus")

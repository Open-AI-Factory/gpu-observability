from fastapi import APIRouter

from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented

router = APIRouter(prefix="/topologies", tags=["topologies"])


@router.get("/{cluster_id}", response_model=Envelope)
def topology(cluster_id: str, version: str | None = None) -> Envelope:
    not_implemented("topologies.get (link_type=SYS only in year 1)")

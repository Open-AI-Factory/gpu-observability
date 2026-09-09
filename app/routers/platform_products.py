"""Integrated data products: multicloud resources and data quality (fast path, cache only)."""

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, Query

from app.deps.params import at_time
from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented

router = APIRouter(tags=["products"])


@router.get("/multicloud/resources", response_model=Envelope, openapi_extra=PLANNED)
def multicloud_resources(cluster_id: str | None = None, provider: str | None = None, as_of: datetime | None = Depends(at_time), include: list[Literal["allocations"]] | None = Query(None, max_length=64)) -> Envelope:
    not_implemented("multicloud.resources (CapabilitySnapshot·ResourceSnapshot)")


@router.get("/data-quality", response_model=Envelope, openapi_extra=PLANNED)
def data_quality(
    product: str | None = None,
    source: str | None = None,
    scope: str | None = None,
    cluster_id: str | None = None,
    node_name: str | None = None,
    gpu_uuid: str | None = None,
    workload_id: str | None = None,
) -> Envelope:
    not_implemented("data_quality.query")

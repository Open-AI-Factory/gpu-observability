from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field

RESOLVE_MAX_CANDIDATES = 64


class Candidate(BaseModel):
    cluster_id: str
    node_name: str
    resource_name: str
    partition_count: int = 1


class ProfilesResolveRequest(BaseModel):
    request_id: str
    as_of: datetime | None = None
    workload_signature: dict[str, Any]
    candidates: list[Candidate] = Field(max_length=RESOLVE_MAX_CANDIDATES)
    required_products: list[str] = Field(default_factory=list)
    max_age_seconds: int | None = Field(default=None, ge=0)

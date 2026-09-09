from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

RESOLVE_MAX_CANDIDATES = 64


class Candidate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    cluster_id: str
    node_name: str
    resource_name: str
    partition_count: int = Field(default=1, ge=1)


class ProfilesResolveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: str
    as_of: datetime | None = None
    workload_signature: dict[str, Any]
    candidates: list[Candidate] = Field(min_length=1, max_length=RESOLVE_MAX_CANDIDATES)
    required_products: list[str] = Field(default_factory=list)
    max_age_seconds: int | None = Field(default=None, ge=0)

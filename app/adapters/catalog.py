"""Versioned declarative metric mappings. No evaluation of catalog expressions."""

import json
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app import settings
from app.schemas.errors import ApiError


class Mapping(BaseModel):
    model_config = ConfigDict(extra="forbid")
    vendor: str
    source: str
    metric_name: str = Field(pattern=r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
    mapping_version: str
    field_id: int
    canonical_field: str
    transform: float = Field(gt=0, allow_inf_nan=False)


class Expectation(BaseModel):
    availability: Literal["available", "degraded", "absent"]
    missing_reason: str | None = None


class Metric(BaseModel):
    model_config = ConfigDict(extra="forbid")
    standard_name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    unit: str
    metric_type: Literal["gauge", "counter"]
    entity_scope: list[Literal["physical_gpu", "gpu_instance"]] = Field(min_length=1)
    vendor_mappings: list[Mapping] = Field(min_length=1)
    source_collect_interval: dict[str, int]
    availability_by_capability_profile: dict[str, Expectation]

    @model_validator(mode="after")
    def intervals(self):
        if not {"M1", "M2"} <= self.source_collect_interval.keys() or any(v <= 0 for v in self.source_collect_interval.values()):
            raise ValueError("M1/M2 positive source intervals required")
        return self


def load_catalog() -> list[Metric]:
    path = Path(settings.METRIC_CATALOG_PATH) if settings.METRIC_CATALOG_PATH else Path(__file__).parents[1] / "data" / "nvidia-dcgm.v1.json"
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
        if body["schema_version"] != "gpuorc.metric-catalog.v1":
            raise ValueError("invalid catalog schema")
        rows = [Metric.model_validate(row) for row in body["metrics"]]
        if not rows or len({m.standard_name for m in rows}) != len(rows):
            raise ValueError("empty or duplicate catalog")
        return rows
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "metric catalog is unavailable", {"backend": "catalog"}) from exc

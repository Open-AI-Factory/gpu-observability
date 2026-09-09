"""Validated, operator-provided topology snapshot. This adapter never runs GPU commands."""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app import settings
from app.schemas.errors import ApiError


class TopologyGPU(BaseModel):
    model_config = ConfigDict(extra="forbid")
    gpu_uuid: str = Field(pattern=r"^GPU-[A-Za-z0-9-]+$", max_length=128)
    node_name: str = Field(min_length=1, max_length=253)
    gpu_index: int = Field(ge=0, le=2**63 - 1)
    pci_bus_id: str | None = Field(None, pattern=r"^[0-9A-Fa-f]{4,8}:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}\.[0-7]$")
    cpu_affinity: str | None = Field(None, max_length=1024)
    numa_domain: int | None = Field(None, ge=0)
    gpu_numa_id: int | None = Field(None, ge=0)


class TopologyEdge(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source: str
    target: str
    link_type: Literal["SYS", "PIX", "NVLink"]


class TopologySnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal["gpuorc.topology.v1"]
    cluster_uid: str = Field(min_length=1)
    version: str = Field(min_length=1, max_length=128)
    captured_at: datetime
    gpus: list[TopologyGPU] = Field(max_length=5000)
    edges: list[TopologyEdge] = Field(max_length=10000)

    @model_validator(mode="after")
    def validate_graph(self):
        if self.captured_at.utcoffset() != timedelta(0) or self.captured_at > datetime.now(timezone.utc) + timedelta(seconds=5):
            raise ValueError("captured_at must be a past UTC timestamp")
        nodes = {gpu.gpu_uuid: gpu.node_name for gpu in self.gpus}
        if len(nodes) != len(self.gpus) or len({(gpu.node_name, gpu.gpu_index) for gpu in self.gpus}) != len(self.gpus):
            raise ValueError("duplicate GPU identity or index")
        pairs = set()
        for edge in self.edges:
            pair = tuple(sorted((edge.source, edge.target)))
            if edge.source == edge.target or edge.source not in nodes or edge.target not in nodes or nodes[edge.source] != nodes[edge.target] or pair in pairs:
                raise ValueError("invalid or duplicate topology edge")
            pairs.add(pair)
        return self


def load_topology(cluster_uid: str) -> tuple[TopologySnapshot | None, str | None]:
    if not settings.TOPOLOGY_SNAPSHOT_PATH:
        return None, None
    try:
        with Path(settings.TOPOLOGY_SNAPSHOT_PATH).open("rb") as source:
            raw = source.read(settings.BACKEND_MAX_BYTES + 1)
        if len(raw) > settings.BACKEND_MAX_BYTES:
            raise ValueError("topology snapshot exceeds byte limit")
        snapshot = TopologySnapshot.model_validate(json.loads(raw))
        if snapshot.cluster_uid != cluster_uid:
            raise ValueError("cluster mismatch")
        return snapshot, hashlib.sha256(raw).hexdigest()
    except (OSError, ValueError, TypeError) as exc:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "topology snapshot is unavailable or invalid", {"backend": "topology"}) from exc

from datetime import datetime

from pydantic import BaseModel, Field

from app.schemas.resources import FieldQuality
from app.schemas.workloads import Allocation, Owner


class RuntimeContainer(BaseModel):
    name: str
    image: str | None
    container_id: str | None


class RuntimeReplica(BaseModel):
    pod_uid: str
    name: str
    node_name: str | None
    phase: str | None
    deleted_at: datetime | None
    containers: list[RuntimeContainer]


class Revision(BaseModel):
    uid: str
    kind: str
    name: str


class AIRuntime(BaseModel):
    workload_id: str
    run_id: str | None
    cluster_uid: str
    namespace: str
    platform_type: str | None
    platform_source: str | None = Field(description="declared label, owner API kind, or container image match")
    runtime_engines: list[str]
    owner: Owner
    revision: Revision | None
    replicas: list[RuntimeReplica]
    model_id: str | None
    gpu_allocations: list[Allocation]
    valid_from: datetime
    valid_to: datetime | None
    identity_status: str
    verification_level: str
    field_quality: dict[str, FieldQuality]


class TrainingProgress(BaseModel):
    workload_id: str
    run_id: str | None
    progress_ratio: float | None
    current_step: int | None
    total_steps: int | None
    eta_seconds: float | None
    metrics: dict[str, float | None]
    source: str | None
    last_updated: datetime | None
    field_quality: dict[str, FieldQuality]


class WindowStats(BaseModel):
    mean: float | None
    max: float | None
    p95: float | None
    sample_count: int


class InferenceSaturation(BaseModel):
    model_name: str
    cluster_uid: str
    signature: str | None
    profile_version: str | None
    window_start: datetime
    window_end: datetime
    sample_interval: int
    step: int
    replicas: int | None
    running: WindowStats
    waiting: WindowStats
    waiting_by_reason: dict[str, WindowStats]
    kv_cache_usage_ratio: WindowStats
    latency_seconds: dict[str, dict[str, float | None]] = Field(description="ttft, tpot, itl, e2e; TPOT and ITL are distinct vLLM histograms")
    throughput_tokens_per_second: dict[str, float | None]
    requests_per_second: float | None
    preemptions: float | None
    concurrency_levels: list[dict] = Field(description="Concurrency sweep results need a profile session sweep; empty until materialized")
    field_quality: dict[str, FieldQuality]

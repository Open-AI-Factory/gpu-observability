from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from app.schemas.resources import MetricSeries


class ObservationMetric(MetricSeries):
    metric_type: Literal['gauge', 'counter', 'histogram']
    entity_scope: str


class ObservationQuality(BaseModel):
    availability: Literal['available', 'degraded', 'absent']
    reason_codes: list[str]


class Observation(BaseModel):
    schema_version: Literal['gpuorc.observation.v1']
    domain: Literal['gpu', 'node', 'network', 'ai_runtime', 'scheduler']
    resource: dict[str, str | None]
    workload_id: str | None
    run_id: str | None
    metrics: list[ObservationMetric]
    window_start: datetime
    window_end: datetime
    data_quality: ObservationQuality


class PlatformSignal(BaseModel):
    signal_type: Literal['metrics', 'events', 'logs', 'profiles']
    collection_status: str


class PlatformCapability(BaseModel):
    platform_type: str
    installed_version: str | None
    resource_count: int
    adapter_version: str
    signals: list[PlatformSignal]
    verification_level: Literal['L0_contract', 'L1_installed', 'L2_telemetry']
    collection_status: str
    reason_codes: list[str]
    checked_at: datetime


class DataQuality(BaseModel):
    schema_version: Literal['gpuorc.data-quality.v1']
    source: str
    product: str | None = None
    resource: dict[str, str] = Field(default_factory=dict)
    checked_at: datetime
    observed_at: datetime | None
    freshness_seconds: float | None
    availability: Literal['available', 'degraded', 'absent']
    missing_reason: str | None
    reason_codes: list[str]
    completeness_ratio: float | None
    identity_status: str
    identity_confidence: float | None
    effective_update_interval: float | None
    scrape_count: int | None
    fresh_epoch_count: int | None
    cached_sample_count: int | None
    evidence_level: str
    target_count: int | None = None
    healthy_target_count: int | None = None
    unhealthy_target_count: int | None = None
    scrape_intervals_seconds: list[int] = Field(default_factory=list)

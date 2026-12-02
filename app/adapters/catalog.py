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
    field_id: int | None
    canonical_field: str
    transform: float = Field(gt=0, allow_inf_nan=False)

    @model_validator(mode='after')
    def dcgm_field(self):
        if self.source=='dcgm' and self.field_id is None:
            raise ValueError('DCGM field_id is required')
        return self


class Expectation(BaseModel):
    availability: Literal["available", "degraded", "absent"]
    missing_reason: str | None = None


class Metric(BaseModel):
    model_config = ConfigDict(extra="forbid")
    standard_name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    unit: str
    metric_type: Literal["gauge", "counter", "histogram"]
    entity_scope: list[Literal["physical_gpu", "gpu_instance", "node", "node_pair", "container", "model", "queue", "cluster"]] = Field(min_length=1)
    domain: Literal['gpu', 'node', 'network', 'ai_runtime', 'scheduler'] = 'gpu'
    dimensions: list[str] = Field(default_factory=lambda: ['cluster_id', 'node_name', 'gpu_uuid', 'gpu_instance_id', 'entity_scope'])
    vendor_mappings: list[Mapping] = Field(min_length=1)
    source_collect_interval: dict[str, int]
    availability_by_capability_profile: dict[str, Expectation]

    @model_validator(mode="after")
    def intervals(self):
        if not {"M1", "M2"} <= self.source_collect_interval.keys() or any(v <= 0 for v in self.source_collect_interval.values()):
            raise ValueError("positive 'M1' and 'M2' source intervals required")
        return self


DIMENSIONS = {
    'gpu': ['cluster_id', 'node_name', 'gpu_uuid', 'gpu_instance_id', 'entity_scope'],
    'node': ['cluster_id', 'node_name', 'instance', 'cpu', 'mode'],
    'network': ['cluster_id', 'source_node', 'target_node'],
    'ai_runtime': ['cluster_id', 'namespace', 'pod', 'container', 'model_name', 'finished_reason', 'engine', 'cpu'],
    'scheduler': ['cluster_id', 'queue', 'resource'],
}

# Stable public names and exact native mappings; query expressions remain in the service.
OBSERVATION_METRICS = [
    ('node', 'node_cpu_seconds_total', 'node_cpu_seconds_total', 's', 'counter', 'node', 'node-exporter'),
    ('node', 'node_memory_available_bytes', 'node_memory_MemAvailable_bytes', 'By', 'gauge', 'node', 'node-exporter'),
    ('node', 'node_memory_total_bytes', 'node_memory_MemTotal_bytes', 'By', 'gauge', 'node', 'node-exporter'),
    # Blackbox ICMP between node pairs, 30s. Target InternalIP is joined to the node name in the service.
    ('network', 'node_network_rtt_seconds', 'probe_icmp_duration_seconds', 's', 'gauge', 'node_pair', 'blackbox'),
    ('network', 'node_network_probe_success', 'probe_success', '1', 'gauge', 'node_pair', 'blackbox'),
    ('ai_runtime', 'container_cpu_seconds_total', 'container_cpu_usage_seconds_total', 's', 'counter', 'container', 'cadvisor'),
    ('ai_runtime', 'container_memory_working_set_bytes', 'container_memory_working_set_bytes', 'By', 'gauge', 'container', 'cadvisor'),
    ('ai_runtime', 'container_oom_events_total', 'container_oom_events_total', '{event}', 'counter', 'container', 'cadvisor'),
    ('ai_runtime', 'inference_requests_total', 'vllm:request_success_total', '{request}', 'counter', 'model', 'vllm'),
    ('ai_runtime', 'inference_prompt_tokens_total', 'vllm:prompt_tokens_total', '{token}', 'counter', 'model', 'vllm'),
    ('ai_runtime', 'inference_generation_tokens_total', 'vllm:generation_tokens_total', '{token}', 'counter', 'model', 'vllm'),
    ('ai_runtime', 'inference_requests_running', 'vllm:num_requests_running', '{request}', 'gauge', 'model', 'vllm'),
    ('ai_runtime', 'inference_request_latency_seconds', 'vllm:e2e_request_latency_seconds_bucket', 's', 'histogram', 'model', 'vllm'),
    ('scheduler', 'scheduler_queue_pending_groups', 'volcano_queue_pod_group_pending_count', '{group}', 'gauge', 'queue', 'volcano'),
    ('scheduler', 'scheduler_queue_running_groups', 'volcano_queue_pod_group_running_count', '{group}', 'gauge', 'queue', 'volcano'),
    ('scheduler', 'scheduler_queue_allocated_memory_bytes', 'volcano_queue_allocated_memory_bytes', 'By', 'gauge', 'queue', 'volcano'),
    ('scheduler', 'scheduler_unscheduled_jobs', 'volcano_unschedule_job_count', '{job}', 'gauge', 'cluster', 'volcano'),
]


def load_catalog() -> list[Metric]:
    path = Path(settings.METRIC_CATALOG_PATH) if settings.METRIC_CATALOG_PATH else Path(__file__).parents[1] / "data" / "nvidia-dcgm.v1.json"
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
        if body["schema_version"] != "gpuorc.metric-catalog.v1":
            raise ValueError("invalid catalog schema")
        rows = [Metric.model_validate(row) for row in body["metrics"]]
        if not rows or len({m.standard_name for m in rows}) != len(rows):
            raise ValueError("empty or duplicate catalog")
        extra = [Metric(standard_name=standard, unit=unit, metric_type=kind, entity_scope=[scope], domain=domain,
            dimensions=DIMENSIONS[domain], vendor_mappings=[Mapping(vendor='agnostic', source=source, metric_name=native,
                mapping_version='observation.v1', field_id=None, canonical_field=native, transform=1)],
            source_collect_interval={'M1': 30 if domain in {'node','network'} else 15, 'M2': 30 if domain in {'node','network'} else 10 if source=='cadvisor' else 15}, availability_by_capability_profile={})
            for domain, standard, native, unit, kind, scope, source in OBSERVATION_METRICS]
        if len({m.standard_name for m in rows+extra}) != len(rows+extra):
            raise ValueError('duplicate observation catalog mapping')
        return rows+extra
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "metric catalog is unavailable", {"backend": "catalog"}) from exc

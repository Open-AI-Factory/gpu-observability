"""Published BFF read models. Explicit nulls are preserved; optional fields may be omitted."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

NonnegativeInt64 = Annotated[int, Field(ge=0, le=2**63 - 1, json_schema_extra={"format": "int64"})]


class FieldQuality(BaseModel):
    availability: Literal["available", "degraded", "absent"]
    missing_reason: str | None
    value: None = None


class MetricSeries(BaseModel):
    standard_name: str
    unit: str
    metric_type: Literal["gauge", "counter"]
    entity_scope: Literal["physical_gpu", "gpu_instance"]
    labels: dict[str, str]
    points: list[tuple[float, float | None]] = Field(description="[Prometheus evaluation Unix seconds, normalized value]; missing values remain null")
    source_timestamps: list[tuple[float, float | None]] = Field(description="[evaluation Unix seconds, stored sample Unix seconds]; not DCGM internal collect time")
    timestamp_semantics: Literal["evaluation_time"]
    source_timestamp_semantics: Literal["prometheus_sample_time"]
    value: float | None
    availability: Literal["available", "degraded", "absent"]
    missing_reason: str | None
    value_origin: Literal["measured", "derived"]
    semantic_equivalence: str
    source: str
    source_collect_interval: int
    mapping_version: str
    capability_profile: str
    sample_count: int
    freshness_seconds: float | None
    reason_codes: list[str]
    metric_name: str | None = None
    step: int | None = None
    aggregation: str | None = None
    expected_sample_count: int | None = None
    reset_detected: bool | None = None


class GPUAnomaly(BaseModel):
    cluster_uid: str
    gpu_uuid: str | None
    node_name: str | None
    severity: str = Field(description="Source alert severity; distinct from the normalized IF-10 event taxonomy")
    reason: str
    source: str
    state: str | None
    detected_at: datetime = Field(description="Prometheus activeAt, including the pending interval; not the firing transition time")
    resolved_at: datetime | None
    evidence_ref: str | None


class PCIeLink(BaseModel):
    link_generation: NonnegativeInt64 | None
    link_width: NonnegativeInt64 | None
    max_link_generation: NonnegativeInt64 | None
    max_link_width: NonnegativeInt64 | None
    width_below_max: bool | None = Field(description="Current width below the maximum. Generation is not compared because it can drop at idle")


class AllocationEntry(BaseModel):
    partition_id: str
    mig_uuid: str | None
    pod_uid: str
    namespace_uid: str
    namespace: str | None
    pod_name: str | None
    container_name: str
    resource_name: str
    workload_id: str | None
    run_id: str | None
    valid_from: datetime
    valid_to: datetime | None = None
    observed_at: datetime
    source: Literal["podresources", "operator_verified", "dcgm_podresources"]
    identity_status: Literal["EXACT", "DERIVED"] = Field(description="DERIVED: exporter Pod name resolved to a live Pod UID at the sample time")
    evidence_ref: str


class AllocationField(FieldQuality):
    state: Literal["allocated", "unallocated"] | None = None
    current: list[AllocationEntry] = Field(default_factory=list)


class GPUInstance(BaseModel):
    gpu_uuid: str
    gpu_instance_id: str
    mig_uuid: str | None
    profile: str | None
    node_name: str | None
    allocation: AllocationField
    generation: int | None = None
    valid_from: datetime | None = None
    field_quality: dict[str, FieldQuality]


class GPURecord(BaseModel):
    cluster_uid: str
    gpu_uuid: str | None = Field(description="Physical GPU UUID; null for an extended resource count. MIG detail retains its parent GPU UUID")
    gpu_index: NonnegativeInt64 | None
    gpu_vendor: str
    node_name: str | None
    gpu_model: str | None
    driver_version: str | None
    pci_bus_id: str | None
    memory_total_bytes: NonnegativeInt64 | None
    mig_mode: bool | None
    gpu_instance_ids: list[str]
    allocation_mode: str
    entity_scope: str
    capability_profile: str
    status: str
    allocation: AllocationField
    identity_source: str
    identity_status: str
    source: str
    as_of: datetime
    observed_at: datetime
    resource_name: str | None = None
    resource_count: int | None = None
    pcie_link: PCIeLink | None = None
    guest: FieldQuality | None = None
    field_quality: dict[str, FieldQuality] = Field(default_factory=dict)
    metrics: list[MetricSeries] | None = None


class GPUDetail(GPURecord):
    metrics: list[MetricSeries]
    events: FieldQuality
    anomalies: list[GPUAnomaly]
    gpu_instance_id: str | None = None
    mig_uuid: str | None = Field(default=None, description="Requested MIG UUID after an unambiguous parent/instance lookup; omitted for physical detail")


class NodeCondition(BaseModel):
    type: str
    status: str | None
    reason: str | None
    last_transition_time: datetime | None


class SourceFreshness(BaseModel):
    observed_at: datetime
    stale: bool


class NodeRecord(BaseModel):
    cluster_uid: str
    node_uid: str | None
    node_name: str
    os_image: str | None
    kernel_version: str | None
    container_runtime_version: str | None
    kubelet_version: str | None
    system_uuid: str | None
    architecture: str | None
    conditions: list[NodeCondition]
    unschedulable: bool | None
    capacity: dict[str, float | None]
    allocatable: dict[str, float | None]
    has_gpu: bool
    gpu_count: int | None
    gpu_instance_count: int
    gpu_resources: dict[str, float | None]
    gpu_vendors: list[str]
    capability_profile: str
    capability_profiles: list[str]
    driver_versions: dict[str, list[str]]
    gpu_labels: dict[str, str] = Field(default_factory=dict, description="NVIDIA GPU Operator node labels, original key names")
    identity_source: str
    identity_status: str
    source: str
    as_of: datetime
    observed_at: datetime
    source_freshness: SourceFreshness
    field_quality: dict[str, FieldQuality]
    reason_codes: list[str]


class PassthroughResource(BaseModel):
    node_name: str
    resource_name: str
    count: int | None


class ClusterRecord(BaseModel):
    cluster_uid: str
    cluster_name: str
    aliases: list[str]
    node_count: int | None
    gpu_node_count: int | None
    gpu_count: int | None
    passthrough_resources: list[PassthroughResource]
    capability_profiles: list[str]
    kubernetes_version: str | None
    gpu_operator_version: str | None
    dcgm_exporter_version: str | None
    kubelet_versions: list[str]
    driver_versions: list[str]
    last_inventory_at: datetime
    source: str
    field_quality: dict[str, FieldQuality]


class GPUSummary(BaseModel):
    cluster_uid: str
    total_gpus: int | None
    allocated_gpus: int | None
    available_gpus: int | None
    faulted_gpus: int | None
    avg_utilization_ratio: float | None
    utilization_window: str
    utilization_sampled_gpus: int
    by_capability_profile: dict[str, int]
    by_gpu_model: dict[str, int]
    inventory_counts: dict[str, int | None]
    field_quality: dict[str, FieldQuality]


class TopologyVertex(BaseModel):
    id: str
    kind: Literal["node", "gpu", "gpu_instance", "extended_resource"]
    node_name: str | None
    parent_id: str | None
    capability_profile: str
    node_uid: str | None = None
    gpu_uuid: str | None = None
    gpu_instance_id: str | None = None
    gpu_index: NonnegativeInt64 | None = None
    gpu_model: str | None = None
    pci_bus_id: str | None = None
    cpu_affinity: str | None = None
    numa_domain: int | None = None
    gpu_numa_id: int | None = None
    mig_children: list[str] | None = None
    resource_name: str | None = None
    resource_count: int | None = None
    generation: int | None = None
    geometry: FieldQuality | None = None
    field_quality: dict[str, FieldQuality] = Field(default_factory=dict)


class TopologyLink(BaseModel):
    source: str
    target: str
    link_type: Literal["SYS", "PIX", "NVLink"]
    source_type: str
    availability: str
    bandwidth_bytes_per_second: float | None
    field_quality: dict[str, FieldQuality]


class TopologyGraph(BaseModel):
    record_type: Literal["TopologyGraph"]
    schema_version: Literal["gpuorc.topology.v1"]
    cluster_uid: str
    version: str | None
    captured_at: datetime | None
    evidence_digest: str | None
    nodes: list[TopologyVertex]
    edges: list[TopologyLink]
    coverage: dict[str, FieldQuality]


class CapabilityMetrics(BaseModel):
    name: str
    metrics: dict[str, FieldQuality]


class CapabilityCatalog(BaseModel):
    capability_profile: list[str]
    profiles: list[CapabilityMetrics]

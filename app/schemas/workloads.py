from datetime import datetime

from pydantic import BaseModel, Field

from app.schemas.resources import FieldQuality


class Owner(BaseModel):
    uid: str
    kind: str
    name: str
    api_version: str


class Container(BaseModel):
    name: str
    image: str | None
    container_id: str | None
    restart_ordinal: int | None
    resources: dict = Field(default_factory=dict)


class Pod(BaseModel):
    pod_uid: str
    name: str
    node_name: str | None
    phase: str | None
    created_at: datetime | None
    observed_at: datetime
    deleted_at: datetime | None
    containers: list[Container]


class Run(BaseModel):
    run_id: str
    requested_run_id: str | None = None
    workload_id: str
    cluster_uid: str
    namespace_uid: str
    identity_source: str
    identity_status: str
    identity_rule_version: str = 'identity.v1'
    status: str | None
    reason: str | None
    submitted_at: datetime
    first_scheduled_at: datetime | None
    first_running_at: datetime | None
    completed_at: datetime | None
    retry_count: int
    owner: Owner
    generation_uid: str
    owner_chain: list[Owner]
    pods: list[Pod]
    observed_at: datetime
    source: str = 'kubernetes'
    reason_codes: list[str]
    workload_path: str


class Workload(BaseModel):
    workload_id: str
    cluster_uid: str
    namespace_uid: str
    namespace: str
    name: str
    owner: Owner
    identity_source: str
    identity_status: str
    identity_rule_version: str = 'identity.v1'
    primary_type: str
    classification_source: str
    platform_type: str | None
    slo_class: str
    status: str | None
    reason: str | None
    submitted_at: datetime
    latest_run_id: str | None
    observed_at: datetime
    deleted_at: datetime | None
    source: str = 'kubernetes'
    as_of: datetime
    gpu_count: int | None = None
    queue_position: int | None = None
    field_quality: dict[str, FieldQuality]
    reason_codes: list[str]


class WorkloadDetail(Workload):
    run: Run | None
    allocations: list['Allocation']


class Allocation(BaseModel):
    gpu_uuid: str
    partition_id: str
    mig_uuid: str | None
    pod_uid: str
    container_name: str
    namespace_uid: str
    workload_id: str
    run_id: str
    valid_from: datetime
    valid_to: datetime | None
    source: str
    observed_at: datetime
    evidence_ref: str


def run_record(row):
    return {**{key: row[key] for key in ('run_id', 'workload_id', 'cluster_uid', 'namespace_uid', 'identity_source', 'status', 'reason',
        'submitted_at', 'first_scheduled_at', 'first_running_at', 'completed_at', 'retry_count', 'observed_at')},
        **{key: row['data'][key] for key in ('owner', 'generation_uid', 'owner_chain', 'pods', 'reason_codes')},
        'identity_status': 'EXACT' if row['identity_source'] == 'issued' else 'DERIVED',
        'requested_run_id': row.get('requested_run_id'),
        'source': 'kubernetes', 'workload_path': '/api/v1/workloads/' + row['workload_id']}


def workload_record(row, allocations=()):
    now = datetime.now().astimezone()
    active = [a for a in allocations if a['workload_id'] == row['workload_id'] and a['valid_from'] <= now
              and (a['valid_to'] is None or now < a['valid_to']) and (now-a['observed_at']).total_seconds() <= 120]
    count = len({a['gpu_uuid'] for a in active}) if active else None
    result = {**{key: row[key] for key in ('workload_id', 'cluster_uid', 'namespace_uid', 'namespace', 'name', 'identity_source',
        'primary_type', 'platform_type', 'status', 'reason', 'submitted_at', 'latest_run_id', 'observed_at', 'deleted_at')},
        **row['data'], 'identity_status': 'EXACT' if row['identity_source'] == 'issued' else 'DERIVED',
        'source': 'kubernetes', 'as_of': row['observed_at'], 'gpu_count': count, 'queue_position': None,
        'field_quality': {key: {'value': None, 'availability': 'absent', 'missing_reason': 'not_instrumented'} for key in ('gpu_count', 'queue_position')}}
    if count is not None:
        result['field_quality']['gpu_count'] = {'availability': 'degraded', 'missing_reason': None}
        result['reason_codes'] = sorted(set(result['reason_codes']) | {'ALLOCATION_COVERAGE_UNVERIFIED'})
    return result

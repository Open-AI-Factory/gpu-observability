from datetime import datetime
from enum import Enum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.schemas.resources import FieldQuality

Identifier = Field(None, min_length=1, max_length=256)


class SessionMode(str, Enum):
    detailed = "detailed"  # collect_mode 'M2'
    diagnostic = "diagnostic"  # collect_mode 'M3' (explicit request only)


class SessionBudget(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    cpu_core: float = Field(default=0.5, gt=0, le=0.5)
    memory_mib: int = Field(default=512, gt=0, le=512)
    output_mib: int = Field(default=256, gt=0, le=256)


class ProfileSessionCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    workload_id: str | None = Identifier
    run_id: str | None = Identifier
    pod_uid: str | None = Identifier
    mode: SessionMode
    trigger_source: str = Field(min_length=1, max_length=64, pattern=r"^[a-z][a-z0-9_.-]*$", examples=["aiops", "user_api", "prometheus_alert"])
    trigger_event_id: str | None = Identifier
    expires_in_seconds: int = Field(default=120, ge=1, le=600)
    signal_allowlist: list[str] = Field(default_factory=list, max_length=64, description="catalog standard_name values (gpu, ai_runtime)")
    budget: SessionBudget = Field(default_factory=SessionBudget)

    @model_validator(mode="after")
    def _one_target(self) -> "ProfileSessionCreate":
        if sum(value is not None for value in (self.workload_id, self.run_id, self.pod_uid)) != 1:
            raise ValueError("exactly one nonempty workload_id, run_id or pod_uid is required")
        return self


class SessionTarget(BaseModel):
    workload_id: str
    run_id: str
    namespace_uid: str
    pod_uids: list[str]
    node_names: list[str]


class SessionActuation(BaseModel):
    mode: str | None
    state: str | None
    applied_at: datetime | None
    removed_at: datetime | None
    error: str | None


class ProfileSession(BaseModel):
    profiling_session_id: str
    cluster_uid: str
    state: Literal["requested", "active", "expired", "stopped", "completed", "failed"]
    mode: SessionMode
    collect_mode: Literal["M2", "M3"]
    target: SessionTarget
    trigger_source: str
    trigger_event_id: str | None
    created_at: datetime
    start_time: datetime | None
    expires_at: datetime
    ended_at: datetime | None
    stop_reason: Literal["ttl", "user_request", "budget_exceeded", "workload_finished", "controller_error"] | None
    expires_in_seconds: int
    budget: SessionBudget
    signal_allowlist: list[str]
    accepted_fields: list[str]
    capability_profile: str
    actuation: SessionActuation
    upload_endpoint: None = Field(None, description="Profile upload is deferred: linked results are read from the shared store")
    reason_codes: list[str]


class ProfileSummary(FieldQuality):
    source: str = "pyroscope"
    profile_type: str | None = None
    sample_count: int | None = None
    capture_window: dict | None = None
    hot_path: list[dict] = Field(default_factory=list)


class OverheadObserved(FieldQuality):
    formula_version: str = "overhead.v1"
    probe_step_p95_pct: float | None = None
    throughput_pct: float | None = None


class ProfileSessionDetail(ProfileSession):
    profile_url: str | None
    trace_id_list: list[str] | None
    profile_summary: ProfileSummary
    overhead_observed: OverheadObserved

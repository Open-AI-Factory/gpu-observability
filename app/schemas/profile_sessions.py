from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, model_validator


class SessionMode(str, Enum):
    detailed = "detailed"  # M2
    diagnostic = "diagnostic"  # M3 (explicit request only)


class SessionBudget(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    cpu_core: float = Field(default=0.5, gt=0)
    memory_mib: int = Field(default=512, gt=0)
    output_mib: int = Field(default=256, gt=0)


class ProfileSessionCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    workload_id: str | None = None
    run_id: str | None = None
    pod_uid: str | None = None
    mode: SessionMode
    trigger_source: str = Field(examples=["aiops", "user_api", "prometheus_alert"])
    trigger_event_id: str | None = None
    expires_in_seconds: int = Field(default=120, ge=1, le=600)
    signal_allowlist: list[str] = Field(default_factory=list)
    budget: SessionBudget = Field(default_factory=SessionBudget)

    @model_validator(mode="after")
    def _one_target(self) -> "ProfileSessionCreate":
        if sum(value is not None for value in (self.workload_id, self.run_id, self.pod_uid)) != 1 or not any((self.workload_id, self.run_id, self.pod_uid)):
            raise ValueError("exactly one nonempty workload_id, run_id or pod_uid is required")
        return self

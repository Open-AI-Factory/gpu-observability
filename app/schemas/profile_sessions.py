from enum import Enum

from pydantic import BaseModel, Field, model_validator


class SessionMode(str, Enum):
    detailed = "detailed"  # M2
    diagnostic = "diagnostic"  # M3 (explicit request only)


class SessionBudget(BaseModel):
    cpu_core: float = 0.5
    memory_mib: int = 512
    output_mib: int = 256


class ProfileSessionCreate(BaseModel):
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
        if not (self.workload_id or self.run_id or self.pod_uid):
            raise ValueError("one of workload_id, run_id, pod_uid is required")
        return self

"""Catalog endpoints: contract enums consumers must not hard-code."""

from fastapi import APIRouter, Request

from app.schemas.envelope import QUALITY_STATUS, Envelope, envelope
from app.schemas.errors import not_implemented

router = APIRouter(prefix="/catalog", tags=["catalog"])

MISSING_REASON = (
    "disabled_by_policy",
    "not_exposed",
    "unsupported",
    "insufficient_samples",
    "collector_unavailable",
    "not_instrumented",
    "blank_paused",
    "stale",
    "removed",
    "unmeasured",
)
AVAILABILITY = ("available", "degraded", "absent")
IDENTITY_STATUS = ("EXACT", "DERIVED", "IDENTITY_AMBIGUOUS", "RELATION_MISSING", "SIGNAL_MISSING", "NOT_APPLICABLE", "UNSUPPORTED")
IDENTITY_SOURCE = ("issued", "derived_owner_name", "derived_pod_name", "fallback_pod_uid", "fallback_owner_uid", "absent")
CAPABILITY_PROFILE = ("full_gpu", "mig_dcp_off", "vm_passthrough", "amd_mi3xx", "amd_virtualized", "unmeasured")
WORKLOAD_STATUS = ("Pending", "Scheduled", "Initializing", "Running", "Profiling", "ResourceWait", "Completed", "Failed", "Stopped", "Evicted")
WORKLOAD_REASON = ("ImagePullBackOff", "CrashLoopBackOff", "GPUUnavailable", "InsufficientGPU", "OOMKilled", "CUDAError", "NCCLError", "XIDError", "Preempted", "NodeNotReady", "UserStopped")


@router.get("/reason-codes", response_model=Envelope)
def reason_codes(request: Request) -> Envelope:
    return envelope(
        {
            "missing_reason": MISSING_REASON,
            "availability": AVAILABILITY,
            "identity_status": IDENTITY_STATUS,
            "identity_source": IDENTITY_SOURCE,
            "quality_status": QUALITY_STATUS,
            "workload_status": WORKLOAD_STATUS,
            "workload_reason": WORKLOAD_REASON,
        },
        request=request,
        sources=["catalog"],
    )


@router.get("/capability-profiles", response_model=Envelope)
def capability_profiles(request: Request) -> Envelope:
    # ponytail: names only. Upgrade path: load supported field sets per profile from the mapping catalog.
    return envelope({"capability_profile": CAPABILITY_PROFILE}, request=request, sources=["catalog"])


@router.get("/metrics", response_model=Envelope)
def metrics(vendor: str | None = None, mapping_version: str | None = None, standard_name: str | None = None) -> Envelope:
    not_implemented("catalog.metrics (mapping catalog loader)")

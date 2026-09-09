"""Catalog endpoints: contract enums consumers must not hard-code."""

from fastapi import APIRouter, Header

from app.schemas.envelope import QUALITY_STATUS, Envelope, envelope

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
IDENTITY_STATUS = (
    "EXACT",
    "DERIVED",
    "IDENTITY_AMBIGUOUS",
    "RELATION_MISSING",
    "SIGNAL_MISSING",
    "NOT_APPLICABLE",
    "UNSUPPORTED",
)
IDENTITY_SOURCE = (
    "issued",
    "derived_owner_name",
    "derived_pod_name",
    "fallback_pod_uid",
    "fallback_owner_uid",
    "absent",
)


@router.get("/reason-codes", response_model=Envelope)
def reason_codes(x_gpuorc_correlation_id: str | None = Header(default=None)) -> Envelope:
    return envelope(
        {
            "missing_reason": MISSING_REASON,
            "availability": AVAILABILITY,
            "identity_status": IDENTITY_STATUS,
            "identity_source": IDENTITY_SOURCE,
            "quality_status": QUALITY_STATUS,
        },
        correlation_id=x_gpuorc_correlation_id,
        sources=["catalog"],
    )

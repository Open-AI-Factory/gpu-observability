"""Catalog endpoints: contract enums consumers must not hard-code."""

import hashlib
import json

from fastapi import APIRouter, Request, Response

from app import settings
from app.adapters.catalog import Metric, load_catalog

from app.schemas.envelope import QUALITY_STATUS, Envelope, envelope
from app.schemas.errors import ApiError, HTTP_CODES
from app.schemas.resources import CapabilityCatalog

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
IDENTITY_SOURCE = ("issued", "derived_owner_name", "derived_pod_name", "fallback_pod_uid", "fallback_owner_uid", "dcgm_uuid", "kubernetes_uid", "ksm_node_name", "absent")
WORKLOAD_STATUS = ("Pending", "Scheduled", "Initializing", "Running", "Profiling", "ResourceWait", "Completed", "Failed", "Stopped", "Evicted")
WORKLOAD_REASON = ("ImagePullBackOff", "CrashLoopBackOff", "GPUUnavailable", "InsufficientGPU", "OOMKilled", "CUDAError", "NCCLError", "XIDError", "Preempted", "NodeNotReady", "UserStopped")


def cached_catalog(data: object, request: Request, response: Response):
    digest = hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    etag = f'W/"{digest}"'
    headers = {"ETag": etag, "Cache-Control": "private, max-age=300", "Vary": "Authorization"}
    tags = [v.strip().removeprefix("W/") for v in request.headers.get("If-None-Match", "").split(",")]
    if '"' + digest + '"' in tags or "*" in tags:
        return Response(status_code=304, headers=headers)
    response.headers.update(headers)
    return envelope(data, request=request, sources=["catalog"])


@router.get("/reason-codes", response_model=Envelope[dict[str, list[str]]], response_model_exclude_unset=True, responses={304: {"description": "Not modified; no body"}})
def reason_codes(request: Request, response: Response):
    return cached_catalog(
        {
            "missing_reason": MISSING_REASON,
            "availability": AVAILABILITY,
            "identity_status": IDENTITY_STATUS,
            "identity_source": IDENTITY_SOURCE,
            "quality_status": QUALITY_STATUS,
            "workload_status": WORKLOAD_STATUS,
            "workload_reason": WORKLOAD_REASON,
            "error_codes": sorted(set(HTTP_CODES.values()) | {"INVALID_TIME_RANGE", "UNKNOWN_STANDARD_NAME", "INVALID_TOKEN", "INVALID_CREDENTIALS", "INVALID_SCOPE", "INSUFFICIENT_SCOPE", "TENANT_BINDING_MISSING", "CLUSTER_NOT_FOUND", "GPU_NOT_FOUND", "NODE_NOT_FOUND", "SERIES_LIMIT_EXCEEDED", "TOPOLOGY_NOT_FOUND"}),
            "reason_codes": ["STEP_CLAMPED", "UPSTREAM_WARNING", "SOURCE_UNAVAILABLE", "STALE_SAMPLE", "NO_SAMPLES", "INVALID_SAMPLE", "DUPLICATE_SAMPLE_CONFLICT", "SOURCE_TIMESTAMP_MISSING", "HISTORY_NOT_AVAILABLE", "NOT_INSTRUMENTED", "TOPOLOGY_NOT_INSTRUMENTED", "TOPOLOGY_INVENTORY_MISMATCH", "TOPOLOGY_PARTIAL_COVERAGE", "TOPOLOGY_STALE"],
        },
        request=request,
        response=response,
    )


@router.get("/capability-profiles", response_model=Envelope[CapabilityCatalog], response_model_exclude_unset=True, responses={304: {"description": "Not modified; no body"}})
def capability_profiles(request: Request, response: Response):
    rows = load_catalog()
    return cached_catalog({"capability_profile": settings.CAPABILITY_PROFILES, "profiles": [
        {"name": profile, "metrics": {row.standard_name: row.availability_by_capability_profile[profile].model_dump() for row in rows if profile in row.availability_by_capability_profile}}
        for profile in settings.CAPABILITY_PROFILES
    ]}, request, response)


@router.get("/metrics", response_model=Envelope[list[Metric]], response_model_exclude_unset=True, responses={304: {"description": "Not modified; no body"}})
def metrics(request: Request, response: Response, vendor: str | None = None, mapping_version: str | None = None, standard_name: str | None = None):
    rows = load_catalog()
    if standard_name is not None and standard_name not in {row.standard_name for row in rows}:
        raise ApiError(400, "UNKNOWN_STANDARD_NAME", "standard_name is not in the metric catalog")
    data = []
    for row in rows:
        if standard_name and row.standard_name != standard_name:
            continue
        mappings = [m.model_dump() for m in row.vendor_mappings if (not vendor or m.vendor == vendor) and (not mapping_version or m.mapping_version == mapping_version)]
        if mappings:
            data.append({**row.model_dump(), "vendor_mappings": mappings})
    return cached_catalog(data, request, response)

"""Common response envelope: {schema_version, data, quality, meta, links} and error body."""

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from fastapi import Request
from pydantic import BaseModel, Field

from app.settings import SCHEMA_VERSION

QUALITY_STATUS = (
    "available",
    "partial",
    "stale",
    "target_missing",
    "source_down",
    "unsupported",
    "not_instrumented",
    "not_tested",
)


class Quality(BaseModel):
    status: str = "available"
    reason_codes: list[str] = Field(default_factory=list)
    sources: list[str] = Field(default_factory=list)


class Meta(BaseModel):
    correlation_id: str
    generated_at: datetime
    next_cursor: str | None = None
    total: int | None = None


class Links(BaseModel):
    evidence: list[str] = Field(default_factory=list)


class Envelope(BaseModel):
    schema_version: str = SCHEMA_VERSION
    data: Any
    quality: Quality
    meta: Meta
    links: Links = Field(default_factory=Links)


class ErrorBody(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)
    correlation_id: str


def correlation_id_of(request: Request | None) -> str:
    if request is not None:
        cid = getattr(request.state, "correlation_id", None)
        if cid:
            return cid
    return str(uuid4())


def envelope(
    data: Any,
    *,
    request: Request | None = None,
    correlation_id: str | None = None,
    status: str = "available",
    reason_codes: list[str] | None = None,
    sources: list[str] | None = None,
    next_cursor: str | None = None,
    total: int | None = None,
) -> Envelope:
    """Build an envelope. Missing values are never coerced to 0; callers mark them via quality."""
    return Envelope(
        data=data,
        quality=Quality(status=status, reason_codes=reason_codes or [], sources=sources or []),
        meta=Meta(
            correlation_id=correlation_id or correlation_id_of(request),
            generated_at=datetime.now(timezone.utc),
            next_cursor=next_cursor,
            total=total,
        ),
    )

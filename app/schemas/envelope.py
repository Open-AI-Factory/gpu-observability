"""Common response envelope: {schema_version, data, quality, meta, links}."""

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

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


def envelope(
    data: Any,
    *,
    correlation_id: str | None = None,
    status: str = "available",
    reason_codes: list[str] | None = None,
    sources: list[str] | None = None,
    next_cursor: str | None = None,
) -> Envelope:
    """Build an envelope. Missing values are never coerced to 0; callers mark them via quality."""
    return Envelope(
        data=data,
        quality=Quality(status=status, reason_codes=reason_codes or [], sources=sources or []),
        meta=Meta(
            correlation_id=correlation_id or str(uuid4()),
            generated_at=datetime.now(timezone.utc),
            next_cursor=next_cursor,
        ),
    )

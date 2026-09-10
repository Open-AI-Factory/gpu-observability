"""Common response envelope: {schema_version, data, quality, meta, links} and error body."""

from datetime import datetime, timezone
import re
from typing import Annotated, Any, Generic, Literal, TypeVar
from uuid import uuid4

from fastapi import Request
from pydantic import AfterValidator, AwareDatetime, BaseModel, BeforeValidator, Field

from app.settings import SCHEMA_VERSION

def rfc3339_value(value):
    if isinstance(value, datetime) or isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})", value):
        return value
    raise ValueError("expected an RFC 3339 timestamp with timezone")


UTCDateTime = Annotated[AwareDatetime, BeforeValidator(rfc3339_value), AfterValidator(lambda value: value.astimezone(timezone.utc))]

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


class DataScope(BaseModel):
    kind: Literal['cluster', 'tenant']
    cluster_uid: str
    tenant_ids: list[str] = Field(default_factory=list)
    namespace_uids: list[str] = Field(default_factory=list)


class Meta(BaseModel):
    correlation_id: str
    generated_at: datetime
    next_cursor: str | None = None
    total: int | None = None
    page: int | None = None
    limit: int | None = None
    scope: DataScope | None = None


class Links(BaseModel):
    evidence: list[str] = Field(default_factory=list)


Data = TypeVar("Data")


class Envelope(BaseModel, Generic[Data]):
    schema_version: str = SCHEMA_VERSION
    data: Data
    quality: Quality
    meta: Meta
    links: Links = Field(default_factory=Links)


class ErrorBody(BaseModel):
    type: Literal["about:blank"] = "about:blank"
    title: str
    status: int
    detail: str
    instance: str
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
    page: int | None = None,
    limit: int | None = None,
) -> Envelope:
    """Build an envelope. Missing values are never coerced to 0; callers mark them via quality."""
    return Envelope(
        schema_version=SCHEMA_VERSION,
        data=data,
        links=Links(evidence=[]),
        quality=Quality(status=status, reason_codes=reason_codes or [], sources=sources or []),
        meta=Meta(
            correlation_id=correlation_id or correlation_id_of(request),
            generated_at=datetime.now(timezone.utc),
            next_cursor=next_cursor,
            total=total,
            page=page,
            limit=limit,
            scope=getattr(request.state, 'data_scope', None) if request else None,
        ),
    )

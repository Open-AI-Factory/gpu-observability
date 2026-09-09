"""Shared query-parameter dependencies (routing spec §5.2, §5.4)."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum

from fastapi import Query

from app import settings
from app.schemas.errors import ApiError


class Aggregation(str, Enum):
    raw = "raw"
    last = "last"
    mean = "mean"
    min = "min"
    max = "max"
    sum = "sum"
    p50 = "p50"
    p95 = "p95"
    p99 = "p99"
    rate = "rate"


@dataclass
class TimeRange:
    start: datetime | None
    end: datetime | None
    step: int | None
    aggregation: Aggregation | None


def time_range(
    start: datetime | None = Query(None, description="ISO 8601 UTC. default end-1h"),
    end: datetime | None = Query(None, description="ISO 8601 UTC. default now"),
    step: int | None = Query(None, ge=1, description="seconds; clamped to the source collect interval"),
    aggregation: Aggregation | None = Query(None),
) -> TimeRange:
    for value in (start, end):
        if value is not None and (value.tzinfo is None or value.utcoffset() != timedelta(0)):
            raise ApiError(400, "INVALID_TIME_RANGE", "timestamps must include UTC timezone")
    end = end or datetime.now(timezone.utc)
    start = start or end - timedelta(hours=1)
    if start and end and start >= end:
        raise ApiError(400, "INVALID_TIME_RANGE", "start must be earlier than end", {"start": str(start), "end": str(end)})
    return TimeRange(start, end, step, aggregation)


@dataclass
class Page:
    page: int
    limit: int


def page(
    page: int = Query(1, ge=1),
    limit: int = Query(settings.PAGE_LIMIT_DEFAULT, ge=1, le=settings.PAGE_LIMIT_MAX),
) -> Page:
    return Page(page, limit)


@dataclass
class CursorPage:
    cursor: str | None
    limit: int


def cursor_page(
    cursor: str | None = Query(None, description="opaque; expires after 7d"),
    limit: int = Query(settings.CURSOR_LIMIT_DEFAULT, ge=1, le=settings.PAGE_LIMIT_MAX),
) -> CursorPage:
    return CursorPage(cursor, limit)

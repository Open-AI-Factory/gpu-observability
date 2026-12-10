"""Shared query-parameter dependencies."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Annotated

from fastapi import Depends, Query, Request
from pydantic import Field

from app import settings
from app.schemas.errors import ApiError
from app.schemas.envelope import UTCDateTime

QueryItem = Annotated[str, Field(min_length=1, max_length=256, pattern=r"^[^\s,]+$")]
# Query timestamps outside this range are rejected before any date arithmetic can overflow.
EARLIEST = datetime(2000, 1, 1, tzinfo=timezone.utc)
LATEST = datetime(2100, 1, 1, tzinfo=timezone.utc)
# Offset paging stops here (at most PAGE_MAX * PAGE_LIMIT_MAX rows deep); narrow the filters or time range instead.
PAGE_MAX = 1000


def in_range(value: datetime) -> datetime:
    if not EARLIEST <= value < LATEST:
        raise ApiError(400, "INVALID_TIME_RANGE", "timestamps must be in [2000-01-01, 2100-01-01)")
    return value


def at_time(as_of: UTCDateTime | None = Query(None, description="Timezone required; normalized to UTC. Omitted means current state")) -> datetime | None:
    return as_of if as_of is None else in_range(as_of)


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
class TimeWindow:
    start: datetime
    end: datetime


@dataclass
class TimeRange(TimeWindow):
    step: int | None
    aggregation: Aggregation | None


def time_window(
    start: datetime | None = Query(None, description="RFC 3339 with timezone, normalized to UTC. default end-1h"),
    end: datetime | None = Query(None, description="RFC 3339 with timezone, normalized to UTC. default now"),
) -> TimeWindow:
    for value in (start, end):
        if value is not None and value.utcoffset() is None:
            raise ApiError(400, "INVALID_TIME_RANGE", "timestamps must include a timezone")
    end = in_range(end.astimezone(timezone.utc)) if end is not None else datetime.now(timezone.utc)
    start = in_range(start.astimezone(timezone.utc)) if start is not None else end - timedelta(hours=1)
    if start >= end:
        raise ApiError(400, "INVALID_TIME_RANGE", "start must be earlier than end", {"start": str(start), "end": str(end)})
    return TimeWindow(start, end)


def optional_time_window(
    start: datetime | None = Query(None, description='Latest run submission filter; omit both bounds for no time filter'),
    end: datetime | None = Query(None, description='Latest run submission filter; one omitted bound uses the common time-window default'),
) -> TimeWindow | None:
    return None if start is None and end is None else time_window(start, end)


def time_range(
    window: TimeWindow = Depends(time_window),
    step: int | None = Query(None, ge=1, description="seconds; clamped to the source collect interval"),
    aggregation: Aggregation | None = Query(None),
) -> TimeRange:
    return TimeRange(window.start, window.end, step, aggregation)


def validate_query(request: Request) -> None:
    """Use the published parameter contract; never silently discard a filter or duplicate scalar."""
    paths = request.app.openapi()["paths"]
    path = request.scope["route"].path_format
    # Included routers can retain their local path in the request scope.
    operation = (paths.get(path) or paths[settings.API_PREFIX + path])[request.method.lower()]
    parameters = {p["name"]: p["schema"] for p in operation.get("parameters", []) if p["in"] == "query"}
    unknown = request.query_params.keys() - parameters.keys()
    repeated = []
    for name in request.query_params.keys() & parameters.keys():
        schema = parameters[name]
        is_array = any(part.get("type") == "array" for part in [schema, *schema.get("anyOf", [])])
        if len(request.query_params.getlist(name)) > 1 and not is_array:
            repeated.append(name)
    if unknown or repeated:
        raise ApiError(400, "INVALID_PARAMETER", "unknown query parameter or repeated scalar",
                       {"unknown": sorted(unknown), "repeated": sorted(repeated)})


@dataclass
class Page:
    page: int
    limit: int


def page(
    page: int = Query(1, ge=1, le=PAGE_MAX),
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

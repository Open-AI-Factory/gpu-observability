"""Event cursor pull for downstream automation consumers."""

from fastapi import APIRouter, Depends, Query

from app.deps.auth import require
from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented

router = APIRouter(prefix="/events", tags=["events"], dependencies=[Depends(require("obs.events.pull"))])


@router.get("", response_model=Envelope, openapi_extra=PLANNED)
def events(
    cursor: str | None = Query(None, description="opaque cursor; omitted = now-24h"),
    event_type: str | None = Query(None, pattern="^(correlatedMetric|anomalyEvent|rootCandidate)$"),
    severity: str | None = Query(None, pattern="^(critical|high|medium|info)$"),
    cluster_id: str | None = None,
    limit: int = Query(100, ge=1, le=500),
) -> Envelope:
    not_implemented("events.pull (outbox)")

from fastapi import APIRouter, Depends

from app.deps.auth import require
from app.deps.params import CursorPage, TimeWindow, cursor_page, time_window
from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented
from app.schemas.scheduler import ProfilesResolveRequest

router = APIRouter(tags=["scheduler"], dependencies=[Depends(require("obs.scheduler.resolve"))])


# literal colon: custom-method style path (IF-14). deadline 500ms, cache only.
@router.post("/scheduler/profiles:resolve", response_model=Envelope, openapi_extra=PLANNED)
def profiles_resolve(body: ProfilesResolveRequest) -> Envelope:
    not_implemented("scheduler.profiles_resolve (materialized cache)")


@router.get("/scheduler/decisions/{decision_id}", response_model=Envelope, openapi_extra=PLANNED)
def decision(decision_id: str) -> Envelope:
    not_implemented("scheduler.decision")


@router.get("/queues/{queue_id}/ledger", response_model=Envelope, openapi_extra=PLANNED)
def queue_ledger(queue_id: str, scheduler_name: str = "volcano", window: TimeWindow = Depends(time_window), paging: CursorPage = Depends(cursor_page)) -> Envelope:
    not_implemented("queues.ledger")


@router.get("/performance-profiles/{profile_id}", response_model=Envelope, openapi_extra=PLANNED)
def performance_profile(profile_id: str, version: str | None = None) -> Envelope:
    not_implemented("performance_profiles.get")

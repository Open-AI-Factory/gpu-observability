from fastapi import APIRouter, Depends

from app.deps.auth import require
from app.deps.params import CursorPage, TimeRange, cursor_page, time_range
from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented
from app.schemas.scheduler import ProfilesResolveRequest

router = APIRouter(tags=["scheduler"], dependencies=[Depends(require("obs.scheduler.resolve"))])


# literal colon: custom-method style path (IF-14). deadline 500ms, cache only.
@router.post("/scheduler/profiles:resolve", response_model=Envelope)
def profiles_resolve(body: ProfilesResolveRequest) -> Envelope:
    not_implemented("scheduler.profiles_resolve (materialized cache)")


@router.get("/scheduler/decisions/{decision_id}", response_model=Envelope)
def decision(decision_id: str) -> Envelope:
    not_implemented("scheduler.decision")


@router.get("/queues/{queue_id}/ledger", response_model=Envelope)
def queue_ledger(queue_id: str, scheduler_name: str = "volcano", window: TimeRange = Depends(time_range), paging: CursorPage = Depends(cursor_page)) -> Envelope:
    not_implemented("queues.ledger")


@router.get("/performance-profiles/{profile_id}", response_model=Envelope)
def performance_profile(profile_id: str, version: str | None = None) -> Envelope:
    not_implemented("performance_profiles.get")

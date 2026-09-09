from typing import Any

from fastapi import APIRouter, Depends

from app.deps.auth import require
from app.deps.params import Page, TimeRange, page, time_range
from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented
from app.schemas.profile_sessions import ProfileSessionCreate

router = APIRouter(prefix="/profile-sessions", tags=["profile-sessions"])


@router.post("", response_model=Envelope, status_code=201, dependencies=[Depends(require("obs.profile.write"))])
def create_session(body: ProfileSessionCreate) -> Envelope:
    not_implemented("profile_sessions.create (M2/M3 entry)")


@router.get("", response_model=Envelope, dependencies=[Depends(require("obs.read"))])
def list_sessions(
    workload_id: str | None = None,
    run_id: str | None = None,
    state: str | None = None,
    mode: str | None = None,
    trigger_source: str | None = None,
    window: TimeRange = Depends(time_range),
    paging: Page = Depends(page),
) -> Envelope:
    not_implemented("profile_sessions.list")


@router.get("/{session_id}", response_model=Envelope, dependencies=[Depends(require("obs.read"))])
def get_session(session_id: str) -> Envelope:
    not_implemented("profile_sessions.get")


@router.delete("/{session_id}", response_model=Envelope, dependencies=[Depends(require("obs.profile.write"))])
def stop_session(session_id: str) -> Envelope:
    not_implemented("profile_sessions.stop")


@router.post("/{session_id}/metrics", response_model=Envelope, status_code=202, dependencies=[Depends(require("obs.profile.upload"))])
def upload_metrics(session_id: str, records: list[dict[str, Any]]) -> Envelope:
    not_implemented("profile_sessions.upload (IF-09 profile channel)")

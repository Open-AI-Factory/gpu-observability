from typing import Any

from fastapi import APIRouter, Depends

from app.deps.auth import require
from app.deps.params import Page, TimeWindow, page, time_window
from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented
from app.schemas.profile_sessions import ProfileSessionCreate

router = APIRouter(prefix="/profile-sessions", tags=["profile-sessions"])


@router.post("", response_model=Envelope, status_code=201, dependencies=[Depends(require("obs.profile.write"))], openapi_extra=PLANNED)
def create_session(body: ProfileSessionCreate) -> Envelope:
    not_implemented("profile_sessions.create (M2/M3 entry)")


@router.get("", response_model=Envelope, dependencies=[Depends(require("obs.read"))], openapi_extra=PLANNED)
def list_sessions(
    workload_id: str | None = None,
    run_id: str | None = None,
    state: str | None = None,
    mode: str | None = None,
    trigger_source: str | None = None,
    window: TimeWindow = Depends(time_window),
    paging: Page = Depends(page),
) -> Envelope:
    not_implemented("profile_sessions.list")


@router.get("/{session_id}", response_model=Envelope, dependencies=[Depends(require("obs.read"))], openapi_extra=PLANNED)
def get_session(session_id: str) -> Envelope:
    not_implemented("profile_sessions.get")


@router.post("/{session_id}:stop", response_model=Envelope, dependencies=[Depends(require("obs.profile.write"))], openapi_extra=PLANNED)
def stop_session(session_id: str) -> Envelope:
    not_implemented("profile_sessions.stop")


@router.post("/{session_id}/metrics", response_model=Envelope, status_code=202, dependencies=[Depends(require("obs.profile.upload"))], openapi_extra=PLANNED)
def upload_metrics(session_id: str, records: list[dict[str, Any]]) -> Envelope:
    not_implemented("profile_sessions.upload (IF-09 profile channel)")

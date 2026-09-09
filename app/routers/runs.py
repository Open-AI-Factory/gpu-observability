from fastapi import APIRouter

from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented

router = APIRouter(prefix="/runs", tags=["workloads"])


@router.get("/{run_id}", response_model=Envelope, openapi_extra=PLANNED)
def get_run(run_id: str) -> Envelope:
    not_implemented("runs.get (run -> workload resolve)")

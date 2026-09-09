from fastapi import APIRouter

from app.schemas.envelope import Envelope
from app.schemas.errors import PLANNED, not_implemented

router = APIRouter(prefix="/diagnosis", tags=["analysis"])


@router.get("/{diagnosis_id}", response_model=Envelope, openapi_extra=PLANNED)
def get_diagnosis(diagnosis_id: str) -> Envelope:
    not_implemented("diagnosis.get")

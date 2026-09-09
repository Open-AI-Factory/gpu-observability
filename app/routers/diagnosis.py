from fastapi import APIRouter

from app.schemas.envelope import Envelope
from app.schemas.errors import not_implemented

router = APIRouter(prefix="/diagnosis", tags=["analysis"])


@router.get("/{diagnosis_id}", response_model=Envelope)
def get_diagnosis(diagnosis_id: str) -> Envelope:
    not_implemented("diagnosis.get")

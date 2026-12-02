from fastapi import APIRouter, Depends, Request

from app.schemas.envelope import Envelope, envelope
from app.schemas.workloads import Run, run_record
from app.repositories.workloads import WorkloadStore, get_workload_store

router = APIRouter(prefix="/runs", tags=["workloads"])


@router.get("/{run_id}", response_model=Envelope[Run])
def get_run(run_id: str, request: Request, store: WorkloadStore = Depends(get_workload_store)) -> Envelope:
    row = store.one('workload_runs', 'run_id', run_id)
    quality, reasons = store.quality()
    return envelope(run_record(row), request=request, status=quality, reason_codes=reasons, sources=['kubernetes', 'metadata'])

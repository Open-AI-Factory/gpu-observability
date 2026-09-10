"""Operational endpoints outside /api/v1: liveness and readiness (no auth, cluster-internal)."""

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from app.schemas.errors import ApiError

router = APIRouter(tags=["ops"])


@router.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
def readyz(request: Request):
    cache = getattr(request.app.state, 'quality', None)
    try:
        rows = cache.read()['rows'] if cache else []
    except ApiError:
        rows = []
    required = {'postgresql', 'tsdb', 'loki', 'pyroscope', 'kubernetes'}
    ready = len([r for r in rows if r['source'] in required and r['availability']=='available']) == len(required)
    return JSONResponse({'status':'ok' if ready else 'not_ready'}, status_code=200 if ready else 503)

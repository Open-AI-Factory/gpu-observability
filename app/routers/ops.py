"""Operational endpoints outside /api/v1: liveness and readiness."""

from fastapi import APIRouter, Response

from app import settings

router = APIRouter(tags=["ops"])


@router.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
def readyz(response: Response) -> dict[str, object]:
    # ponytail: readiness only reports configuration until backend adapters exist.
    # Upgrade path: probe Prometheus/Loki/Pyroscope/PostgreSQL reachability and return 503 on failure.
    backends = {
        "prometheus": bool(settings.PROMETHEUS_URL),
        "loki": bool(settings.LOKI_URL),
        "pyroscope": bool(settings.PYROSCOPE_URL),
        "metadata_db": bool(settings.DATABASE_URL),
    }
    response.status_code = 200
    return {"status": "ok", "configured": backends}

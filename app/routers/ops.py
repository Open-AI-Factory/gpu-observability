"""Operational endpoints outside /api/v1: liveness and readiness (no auth, cluster-internal)."""

from fastapi import APIRouter

from app import settings

router = APIRouter(tags=["ops"])


@router.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
def readyz() -> dict[str, object]:
    # ponytail: reports configuration only until backend adapters exist.
    # Upgrade path: probe Prometheus/Loki/Pyroscope/PostgreSQL and return 503 on failure.
    return {
        "status": "ok",
        "auth_mode": settings.AUTH_MODE,
        "configured": {
            "prometheus": bool(settings.PROMETHEUS_URL),
            "loki": bool(settings.LOKI_URL),
            "pyroscope": bool(settings.PYROSCOPE_URL),
            "metadata_db": bool(settings.DATABASE_URL),
            "oidc": bool(settings.OIDC_ISSUER),
        },
    }

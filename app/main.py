"""FastAPI application entry point.

Layout (routing spec §3/§7): operational endpoints at root, everything else under /api/v1.
Auth is a dependency layer: every /api/v1 router except /auth requires a valid JWT with
obs.read; write/bulk routes add their own scope. Middleware handles correlation ids only.
"""

from fastapi import Depends, FastAPI

from app.deps.auth import require
from app.middleware.correlation import CorrelationIdMiddleware
from app.routers import (
    ai_platforms,
    auth,
    catalog,
    clusters,
    correlation,
    diagnosis,
    events,
    gpus,
    nodes,
    ops,
    platform_products,
    profile_sessions,
    runs,
    scheduler,
    topologies,
    workloads,
)
from app.schemas.errors import install_exception_handlers
from app.settings import API_PREFIX

app = FastAPI(
    title="gpu-orchestration-backend",
    version="0.1.0",
    description="GPU 클러스터 관측·프로파일링 Provider API (obs-api). Authorize 버튼에서 username/password로 로그인하면 /api/v1/auth/token으로 토큰을 받아 자동 첨부한다.",
    swagger_ui_parameters={"persistAuthorization": True},
)
app.add_middleware(CorrelationIdMiddleware)
install_exception_handlers(app)

app.include_router(ops.router)
app.include_router(auth.router, prefix=API_PREFIX)

READ = [Depends(require("obs.read"))]
# declaration order matters where literal segments share a prefix with path params (see gpus.py)
for r in (
    clusters.router,
    topologies.router,
    nodes.router,
    gpus.router,
    workloads.router,
    runs.router,
    profile_sessions.router,
    diagnosis.router,
    correlation.router,
    ai_platforms.router,
    platform_products.router,
    scheduler.router,
    events.router,
    catalog.router,
):
    app.include_router(r, prefix=API_PREFIX, dependencies=READ)

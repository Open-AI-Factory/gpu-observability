"""FastAPI application entry point.

Layout (routing spec §3/§7): operational endpoints at root, everything else under /api/v1.
Auth is a dependency layer: read routes require obs.read, dedicated routes their own scope.
Middleware handles correlation ids only.
"""

from contextlib import AsyncExitStack, asynccontextmanager
import logging
import ssl

import httpx
from fastapi import Depends, FastAPI

from app import settings
from app.adapters.kube import NodeCache
from app.adapters.loki import Loki
from app.adapters.tsdb import TSDB
from app.services.gpus import GPUService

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

@asynccontextmanager
async def lifespan(app: FastAPI):
    if settings.AUTH_MODE == "dev" and settings.DEV_JWT_SECRET == "dev-secret-change-me":
        logging.getLogger(__name__).warning("OBS_JWT_SECRET uses the default development key; set a unique secret before sharing this service")
    async with AsyncExitStack() as stack:
        tsdb_client = await stack.enter_async_context(httpx.AsyncClient(base_url=settings.PROMETHEUS_URL.rstrip("/") + "/", timeout=settings.BACKEND_TIMEOUT_SECONDS))
        loki_client = await stack.enter_async_context(httpx.AsyncClient(base_url=settings.LOKI_URL.rstrip("/") + "/", timeout=settings.BACKEND_TIMEOUT_SECONDS))
        kube_client = None
        if settings.KUBE_API_URL:
            tls = ssl.create_default_context(cafile=settings.KUBE_CA_FILE or None)
            kube_client = await stack.enter_async_context(httpx.AsyncClient(base_url=settings.KUBE_API_URL.rstrip("/") + "/", verify=tls, timeout=settings.BACKEND_TIMEOUT_SECONDS))
        app.state.nodes = NodeCache(kube_client)
        app.state.tsdb = TSDB(tsdb_client)
        app.state.loki = Loki(loki_client)
        app.state.gpus = GPUService(app.state.tsdb, app.state.nodes)
        app.state.nodes.start()
        try:
            yield
        finally:
            await app.state.nodes.stop()


app = FastAPI(
    title="gpu-orchestration-backend",
    version="0.1.0",
    description="GPU 클러스터 관측·프로파일링 Provider API (obs-api). Authorize 버튼에서 username/password로 로그인하면 /api/v1/auth/token으로 토큰을 받아 자동 첨부한다.",
    swagger_ui_parameters={"persistAuthorization": True},
    lifespan=lifespan,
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
    diagnosis.router,
    correlation.router,
    ai_platforms.router,
    platform_products.router,
    catalog.router,
):
    app.include_router(r, prefix=API_PREFIX, dependencies=READ)

for r in (profile_sessions.router, scheduler.router, events.router):
    app.include_router(r, prefix=API_PREFIX)

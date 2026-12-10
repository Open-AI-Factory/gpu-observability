"""FastAPI application entry point.

Layout: operational endpoints at root, everything else under /api/v1.
Auth is a dependency layer: read routes require obs.read, dedicated routes their own scope.
Middleware handles correlation ids only.
"""

from contextlib import AsyncExitStack, asynccontextmanager

import httpx
from fastapi import Depends, FastAPI
from fastapi.openapi.utils import get_openapi

from app import settings
from app.adapters.kube import KubeCollector, KubernetesAPI
from app.adapters.loki import Loki
from app.adapters.tsdb import TSDB
from app.components import route_component
from app.services.allocations import AllocationCollector
from app.services.gpus import GPUService
from app.services.profiling import ProfileController
from app.repositories.database import Database
from app.repositories.resources import ResourceStore
from app.services.quality import QualityCache

from app.deps.auth import check_startup, require
from app.deps.params import validate_query
from app.middleware.body_limit import BodyLimitMiddleware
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
    runtime,
    scheduler,
    topologies,
    workloads,
)
from app.schemas.errors import HTTP_CODES, install_exception_handlers
from app.schemas.envelope import ErrorBody
from app.settings import API_PREFIX

@asynccontextmanager
async def lifespan(app: FastAPI):
    check_startup()  # fail closed: refuse to start on an unknown auth mode or unsafe auth settings
    async with AsyncExitStack() as stack:
        app.state.database = Database(settings.DATABASE_URL)
        stack.callback(app.state.database.close)
        tsdb_client = await stack.enter_async_context(httpx.AsyncClient(base_url=settings.PROMETHEUS_URL.rstrip("/") + "/", timeout=settings.BACKEND_TIMEOUT_SECONDS))
        loki_client = await stack.enter_async_context(httpx.AsyncClient(base_url=settings.LOKI_URL.rstrip("/") + "/", timeout=settings.BACKEND_TIMEOUT_SECONDS))
        pyroscope_client = await stack.enter_async_context(httpx.AsyncClient(base_url=settings.PYROSCOPE_URL.rstrip("/") + "/", timeout=settings.BACKEND_TIMEOUT_SECONDS))
        kube_client = await KubernetesAPI.configured()
        if kube_client:
            stack.push_async_callback(kube_client.close)
        store = ResourceStore(app.state.database, settings.CLUSTER_UID, settings.CLUSTER_NAME) if settings.DATABASE_URL else None
        app.state.collector = KubeCollector(kube_client, store)
        app.state.nodes = app.state.collector.caches["nodes"]
        app.state.tsdb = TSDB(tsdb_client)
        app.state.loki = Loki(loki_client)
        app.state.gpus = GPUService(app.state.tsdb, app.state.nodes)
        app.state.pyroscope = pyroscope_client
        app.state.quality = QualityCache(app.state.database, app.state.tsdb, loki_client, pyroscope_client)
        app.state.allocations = AllocationCollector(app.state.database, app.state.tsdb)
        app.state.profiles = ProfileController(app.state.database, kube_client)
        workers = (app.state.quality, app.state.collector, app.state.allocations, app.state.profiles)
        for worker in workers:
            worker.start()
        try:
            yield
        finally:
            for worker in workers:
                await worker.stop()


app = FastAPI(
    title="gpu-observability",
    version="0.1.0",
    description="GPU 클러스터 관측·프로파일링 Provider API. dev는 로컬 로그인, OIDC는 Keycloak Authorization Code + PKCE를 사용한다. 외부 서비스는 Keycloak에서 토큰을 직접 발급받는다.",
    # None also drops /docs, /redoc and /docs/oauth2-redirect (they need the schema URL).
    openapi_url="/openapi.json" if settings.API_DOCS else None,
    swagger_ui_parameters={"persistAuthorization": True},
    swagger_ui_init_oauth={"clientId": settings.OIDC_SWAGGER_CLIENT_ID, "usePkceWithAuthorizationCodeGrant": True} if settings.AUTH_MODE == "oidc" else None,
    responses={status: {"model": ErrorBody} for status in HTTP_CODES},
    generate_unique_id_function=lambda route: f"{route.tags[0].replace('-', '_')}_{route.name}",
    lifespan=lifespan,
)
app.add_middleware(BodyLimitMiddleware)
app.add_middleware(CorrelationIdMiddleware)  # added last = outermost, so 413 replies carry the correlation id
install_exception_handlers(app)

app.include_router(ops.router)
QUERY = [Depends(validate_query)]
app.include_router(auth.router, prefix=API_PREFIX, dependencies=QUERY)
if settings.AUTH_MODE == "dev":
    app.include_router(auth.dev_router, prefix=API_PREFIX, dependencies=QUERY)

READ = [Depends(require("obs.read"))]
# declaration order matters where literal segments share a prefix with path params (see gpus.py)
for r in (
    clusters.router,
    topologies.router,
    nodes.router,
    gpus.router,
    workloads.router,
    runs.router,
    runtime.router,
    diagnosis.router,
    correlation.router,
    ai_platforms.router,
    platform_products.router,
    catalog.router,
):
    app.include_router(r, prefix=API_PREFIX, dependencies=READ + QUERY)

for r in (profile_sessions.router, scheduler.router, events.router):
    app.include_router(r, prefix=API_PREFIX, dependencies=QUERY)


def contract_openapi():
    if app.openapi_schema is None:
        schema = get_openapi(title=app.title, version=app.version, openapi_version=app.openapi_version,
                             description=app.description, routes=app.routes, servers=app.servers)
        schema["info"]["x-contract-stage"] = "pre-integration"
        for path, operations in schema["paths"].items():
            for operation in operations.values():
                operation["x-sw-component"] = route_component(path)
                for response in operation.get("responses", {}).values():
                    content = response.get("content", {})
                    if content.get("application/json", {}).get("schema", {}).get("$ref") == "#/components/schemas/ErrorBody":
                        content["application/problem+json"] = content.pop("application/json")
                for parameter in operation.get("parameters", []):
                    field = parameter.get("schema", {})
                    if parameter["in"] == "query" and any(part.get("type") == "array" for part in [field, *field.get("anyOf", [])]):
                        parameter.update(style="form", explode=True)
            if not path.startswith(API_PREFIX + "/"):
                continue
            for operation in operations.values():
                planned = operation.get("x-implementation-status") == "planned"
                operation.setdefault("x-implementation-status", "implemented")
                if planned:
                    operation["summary"] = "[planned] " + operation.get("summary", "")
                    operation["description"] = (operation.get("description", "") + "\n\n계약 골격입니다. 유효 요청도 501 NOT_IMPLEMENTED를 반환합니다.").strip()
        app.openapi_schema = schema
    return app.openapi_schema


app.openapi = contract_openapi

"""FastAPI application entry point.

Router layout follows the routing specification: operational endpoints at root,
everything else under /api/v1. Add routers here in declaration order
(literal segments such as /gpus/anomalies before /gpus/{gpu_uuid}).
"""

from fastapi import FastAPI

from app.routers import catalog, ops
from app.settings import API_PREFIX

app = FastAPI(title="gpu-orchestration-backend", version="0.1.0")

app.include_router(ops.router)
app.include_router(catalog.router, prefix=API_PREFIX)

"""Correlation id middleware: accept X-GPUORC-Correlation-Id or mint one, echo it on every response."""

from uuid import uuid4

from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from app.settings import CORRELATION_HEADER


class CorrelationIdMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        # ponytail: uuid4 until the runtime offers uuid7 (spec asks UUIDv7 for time-ordered ids).
        cid = request.headers.get(CORRELATION_HEADER) or str(uuid4())
        request.state.correlation_id = cid
        response = await call_next(request)
        response.headers[CORRELATION_HEADER] = cid
        return response

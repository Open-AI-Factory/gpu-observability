"""Correlation id middleware: accept X-GPUORC-Correlation-Id or mint one, echo it on every response.

Every API request also leaves one access audit line (who, what, result) once the response is known.
"""

import re
from uuid import uuid4

from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from app.audit import audit
from app.settings import API_PREFIX, CORRELATION_HEADER

# Same character set as Idempotency-Key: no spaces, quotes or line breaks reach response headers, bodies or logs.
CORRELATION_ID = re.compile(r"[A-Za-z0-9._:-]{1,64}")


class CorrelationIdMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        cid = request.headers.get(CORRELATION_HEADER, "")
        if not CORRELATION_ID.fullmatch(cid):
            # TODO: uuid4 until the runtime offers uuid7 (spec asks UUIDv7 for time-ordered ids).
            cid = str(uuid4())
        request.state.correlation_id = cid
        try:
            response = await call_next(request)
        except Exception:
            access(request, 500)
            raise
        response.headers[CORRELATION_HEADER] = cid
        access(request, response.status_code)
        return response


def access(request: Request, status: int) -> None:
    if not request.url.path.startswith(API_PREFIX + "/"):
        return
    outcome = "success" if status < 400 else "denied" if status in {401, 403, 429} else "failure"
    audit("api.access", outcome, request, status=status, **getattr(request.state, "error", {}))

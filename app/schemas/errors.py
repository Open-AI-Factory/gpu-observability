"""API error type and exception handlers producing the common error body."""

from typing import Any, NoReturn
from http import HTTPStatus
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from app.schemas.envelope import ErrorBody, correlation_id_of

HTTP_CODES = {
    400: "INVALID_PARAMETER",
    401: "UNAUTHENTICATED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "STATE_CONFLICT",
    410: "CURSOR_EXPIRED",
    413: "PAYLOAD_TOO_LARGE",
    422: "VALIDATION_ERROR",
    429: "RATE_LIMITED",
    501: "NOT_IMPLEMENTED",
    503: "BACKEND_UNAVAILABLE",
}

PLANNED = {"x-implementation-status": "planned"}


class ApiError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details or {}
        self.headers = headers or {}


def not_implemented(feature: str) -> NoReturn:
    """Prototype stub: the route exists in the contract but has no backend yet."""
    raise ApiError(501, "NOT_IMPLEMENTED", f"{feature} is not implemented yet", {"feature": feature})


def _response(request: Request, status: int, code: str, message: str, details: dict[str, Any], headers: dict[str, str]) -> JSONResponse:
    # The access audit line (correlation middleware) reports the code; "error" carries a token failure class name.
    request.state.error = {"code": code, **({"reason": details["error"]} if isinstance(details.get("error"), str) else {})}
    body = ErrorBody(title=HTTPStatus(status).phrase, status=status, detail=message, instance=f"urn:uuid:{uuid4()}",
                     code=code, message=message, details=details, correlation_id=correlation_id_of(request))
    return JSONResponse(status_code=status, content=body.model_dump(), headers=headers, media_type="application/problem+json")


def install_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def _api_error(request: Request, exc: ApiError) -> JSONResponse:
        return _response(request, exc.status_code, exc.code, exc.message, exc.details, exc.headers)

    @app.exception_handler(HTTPException)
    async def _http_error(request: Request, exc: HTTPException) -> JSONResponse:
        code = HTTP_CODES.get(exc.status_code, "HTTP_ERROR")
        return _response(request, exc.status_code, code, str(exc.detail), {}, dict(exc.headers or {}))

    @app.exception_handler(RequestValidationError)
    async def _validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = exc.errors()
        # body validation -> 422; path/query/header -> 400
        body_only = bool(errors) and all(e.get("loc", [None])[0] == "body" for e in errors)
        status = 422 if body_only else 400
        details = {"errors": [{"loc": list(e.get("loc", [])), "msg": e.get("msg"), "type": e.get("type")} for e in errors]}
        return _response(request, status, HTTP_CODES[status], "request validation failed", details, {})

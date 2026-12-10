"""Request body cap: 413 before routing, authentication and body parsing read an oversized body."""

from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app import settings
from app.schemas.errors import _response


class BodyTooLarge(Exception):
    pass


class BodyLimitMiddleware:
    """Reject by declared Content-Length, and count streamed (chunked) bodies as they arrive."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        limit = settings.MAX_BODY_BYTES
        declared = dict(scope["headers"]).get(b"content-length")
        if declared is not None and (not declared.isdigit() or int(declared) > limit):
            await self.reject(scope, receive, send, limit)
            return
        received, exceeded, started = 0, False, False

        async def limited_receive() -> Message:
            nonlocal received, exceeded
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    exceeded = True
                    raise BodyTooLarge
            return message

        async def guarded_send(message: Message) -> None:
            nonlocal started
            if exceeded:
                return  # the app's reply to the aborted read is replaced by the 413 below
            started = True
            await send(message)

        try:
            await self.app(scope, limited_receive, guarded_send)
        except BodyTooLarge:
            pass
        if exceeded and not started:
            await self.reject(scope, receive, send, limit)

    @staticmethod
    async def reject(scope: Scope, receive: Receive, send: Send, limit: int) -> None:
        response = _response(Request(scope), 413, "PAYLOAD_TOO_LARGE", "request body exceeds the size limit",
                             {"limit_bytes": limit}, {"Connection": "close"})
        await response(scope, receive, send)

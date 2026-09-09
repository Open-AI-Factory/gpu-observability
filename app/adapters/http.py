"""Bounded backend JSON reads; never expose upstream bodies or credentials in errors."""

import json

import httpx

from app import settings
from app.schemas.errors import ApiError


async def get_json(client: httpx.AsyncClient, path: str, params: dict | None, backend: str, headers: dict | None = None) -> dict:
    try:
        async with client.stream("GET", path, params=params, headers=headers, timeout=settings.BACKEND_TIMEOUT_SECONDS) as response:
            response.raise_for_status()
            body = bytearray()
            async for chunk in response.aiter_bytes():
                body.extend(chunk)
                if len(body) > settings.BACKEND_MAX_BYTES:
                    raise ApiError(429, "SERIES_LIMIT_EXCEEDED", "backend response exceeds byte limit", {"backend": backend}, {"Retry-After": "30"})
        data = json.loads(body)
        if not isinstance(data, dict):
            raise ValueError("expected object")
        return data
    except (httpx.HTTPError, ValueError, UnicodeError) as exc:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "backend response unavailable", {"backend": backend}, {"Retry-After": "5"}) from exc

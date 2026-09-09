"""Read-only Loki stream queries. Tenant and identity resolution belong to the service."""

import httpx

from app.adapters.http import get_json
from app.schemas.errors import ApiError


class Loki:
    def __init__(self, client: httpx.AsyncClient):
        self.client = client

    async def query_range(self, query: str, start_ns: int, end_ns: int, limit: int = 100, tenant_id: str | None = None) -> dict:
        if start_ns >= end_ns or not 1 <= limit <= 500:
            raise ApiError(400, "INVALID_PARAMETER", "invalid Loki range or limit")
        # tenant_id requires a dedicated client; never mutate shared headers across requests.
        path = "loki/api/v1/query_range"
        params = {"query": query, "start": str(start_ns), "end": str(end_ns), "limit": limit, "direction": "forward"}
        headers = {"X-Scope-OrgID": tenant_id} if tenant_id else None
        body = await get_json(self.client, path, params, "loki", headers=headers)
        data = body.get("data")
        if body.get("status") != "success" or not isinstance(data, dict) or data.get("resultType") != "streams" or not isinstance(data.get("result"), list):
            raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid Loki response", {"backend": "loki"})
        count = 0
        for stream in data["result"]:
            if not isinstance(stream, dict) or not isinstance(stream.get("stream"), dict) or not all(isinstance(v, str) for v in stream["stream"].values()) or not isinstance(stream.get("values"), list):
                raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid Loki stream", {"backend": "loki"})
            for row in stream["values"]:
                if not isinstance(row, list) or len(row) not in (2, 3) or not isinstance(row[0], str) or not row[0].isdigit() or not isinstance(row[1], str):
                    raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid Loki entry", {"backend": "loki"})
                if len(row) == 3 and (not isinstance(row[2], dict) or not all(isinstance(v, str) for v in row[2].values())):
                    raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid Loki metadata", {"backend": "loki"})
            count += len(stream["values"])
        if count > limit:
            raise ApiError(429, "SERIES_LIMIT_EXCEEDED", "Loki result exceeds line limit", headers={"Retry-After": "30"})
        return {**data, "truncated": count == limit}

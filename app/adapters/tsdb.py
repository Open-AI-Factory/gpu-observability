"""Prometheus HTTP API. Query text is generated internally, never accepted from a public route."""

import json
import math
import re
from dataclasses import dataclass, field

import httpx

from app import settings
from app.adapters.http import get_json
from app.schemas.errors import ApiError

LABELS = {"cluster_id", "node_name", "gpu_uuid", "gpu_vendor", "gpu_model", "namespace", "gpu_instance_id", "entity_scope", "UUID", "Hostname", "GPU_I_ID", "GPU_I_UUID", "resource", "node", "job"}
LABELS.update({'pod', 'container', 'model_name', 'finished_reason', 'engine', 'cpu', 'mode', 'instance', 'queue_name', 'nodename'})
LABELS.update({'phase', 'src_node', 'reason'})


def selector(names: list[str], labels: dict[str, str] | None = None) -> str:
    if not names or any(not re.fullmatch(r"[a-zA-Z_:][a-zA-Z0-9_:]*", name) for name in names):
        raise ValueError("invalid metric name")
    matchers = [f'__name__=~{json.dumps("|".join(names))}']
    for name, value in sorted((labels or {}).items()):
        if name not in LABELS:
            raise ValueError("label is not allowed")
        matchers.append(f"{name}={json.dumps(value)}")
    return "{" + ",".join(matchers) + "}"


def named(expression: str) -> str:
    return f'label_replace({expression}, "metric_name", "$1", "__name__", "(.+)")'


def sample_timestamps(names: list[str], labels: dict[str, str]) -> str:
    # timestamp must receive a raw selector. Applying label_replace first loses sample time.
    return " or ".join(f'label_replace(timestamp({selector([name], labels)}), "metric_name", {json.dumps(name)}, "", "")' for name in names)


def check_query(expression: str) -> None:
    # This is a guard for our own templates, not a PromQL parser or a public query firewall.
    constants = re.findall(r"\bvector\s*\(\s*([+\-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+\-]?\d+)?)\s*\)", expression, re.I)
    if re.search(r"\bcoalesce\s*\(", expression, re.I) or any(float(value) == 0 for value in constants):
        raise ApiError(400, "INVALID_PARAMETER", "queries may not fill missing values with zero")


@dataclass
class QueryResult:
    data: dict
    reason_codes: list[str] = field(default_factory=list)
    step: int | None = None


class TSDB:
    def __init__(self, client: httpx.AsyncClient):
        self.client = client

    async def _get(self, endpoint: str, params: dict | None = None) -> QueryResult:
        body = await get_json(self.client, "api/v1/" + endpoint, params, "tsdb")
        if body.get("status") != "success" or not isinstance(body.get("data"), dict):
            raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid TSDB response", {"backend": "tsdb"})
        data = body["data"]
        if endpoint in {"query", "query_range"}:
            result = data.get("result")
            expected = "matrix" if endpoint == "query_range" else "vector"
            if data.get("resultType") != expected or not isinstance(result, list):
                raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid TSDB result", {"backend": "tsdb"})
            points = 0
            for row in result:
                if not isinstance(row, dict) or not isinstance(row.get("metric"), dict) or not all(isinstance(v, str) for v in row["metric"].values()):
                    raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid TSDB series", {"backend": "tsdb"})
                values = row.get("values") if expected == "matrix" else [row.get("value")]
                if not isinstance(values, list):
                    raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid TSDB samples", {"backend": "tsdb"})
                for point in values:
                    if not isinstance(point, list) or len(point) != 2 or not isinstance(point[0], (int, float)) or not math.isfinite(point[0]) or not isinstance(point[1], str):
                        raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid TSDB sample", {"backend": "tsdb"})
                points += len(values)
            if len(result) > settings.TSDB_MAX_SERIES or points > settings.TSDB_MAX_POINTS:
                raise ApiError(429, "SERIES_LIMIT_EXCEEDED", "TSDB result exceeds configured limit", headers={"Retry-After": "30"})
        key = {"targets": "activeTargets", "alerts": "alerts"}.get(endpoint)
        if key and (not isinstance(data.get(key), list) or not all(isinstance(r, dict) for r in data[key])):
            raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid TSDB metadata", {"backend": "tsdb"})
        if endpoint == "alerts" and any(not isinstance(row.get("labels"), dict) or not all(isinstance(v, str) for v in row["labels"].values()) or not isinstance(row.get("activeAt"), str) for row in data["alerts"]):
            raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid TSDB alert", {"backend": "tsdb"})
        reasons = ["UPSTREAM_WARNING"] if body.get("warnings") or body.get("infos") else []
        return QueryResult(data, reasons)

    async def query(self, expression: str, at: float | None = None) -> QueryResult:
        check_query(expression)
        params = {"query": expression, "timeout": settings.BACKEND_TIMEOUT_SECONDS}
        if at is not None:
            params["time"] = at
        return await self._get("query", params)

    async def query_range(self, expression: str, start: float, end: float, step: int | None, source_collect_interval: int, *, series_count: int = 1) -> QueryResult:
        check_query(expression)
        if not all(math.isfinite(v) for v in (start, end)) or start >= end or end - start > settings.METRICS_MAX_RANGE_SECONDS:
            raise ApiError(400, "INVALID_TIME_RANGE", "invalid range or range exceeds maximum")
        if source_collect_interval <= 0 or (step is not None and step <= 0):
            raise ApiError(400, "INVALID_PARAMETER", "step and source interval must be positive")
        if series_count < 1:
            raise ValueError("series_count must be positive")
        effective = max(step or source_collect_interval, source_collect_interval)
        if series_count > settings.TSDB_MAX_SERIES or (int((end - start) / effective) + 1) * series_count > settings.TSDB_MAX_POINTS:
            raise ApiError(429, "SERIES_LIMIT_EXCEEDED", "requested range exceeds point limit", headers={"Retry-After": "30"})
        result = await self._get("query_range", {"query": expression, "start": start, "end": end, "step": effective, "timeout": settings.BACKEND_TIMEOUT_SECONDS})
        result.step = effective
        if step is not None and step < effective:
            result.reason_codes.append("STEP_CLAMPED")
        return result

    async def targets(self) -> QueryResult:
        return await self._get("targets", {"state": "active"})

    async def alerts(self) -> QueryResult:
        return await self._get("alerts")

import asyncio
import json

import httpx
import pytest

from app import settings
from app.adapters.kube import NodeCache
from app.adapters.loki import Loki
from app.adapters.tsdb import TSDB, check_query, selector
from app.schemas.errors import ApiError


def test_tsdb_clamps_step_and_preserves_zero_and_missing(monkeypatch):
    monkeypatch.setattr(settings, "BACKEND_TIMEOUT_SECONDS", 5.25)
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(200, json={"status": "success", "warnings": ["partial"], "data": {"resultType": "matrix", "result": [{"metric": {"UUID": "GPU-test"}, "values": [[1000, "0"], [1030, "NaN"]]}]}})

    async def run():
        async with httpx.AsyncClient(base_url="https://tsdb.example/", transport=httpx.MockTransport(respond)) as client:
            result = await TSDB(client).query_range("metric", 1000, 1100, 5, 30)
            assert result.step == 30
            assert result.reason_codes == ["UPSTREAM_WARNING", "STEP_CLAMPED"]
            assert result.data["result"][0]["values"] == [[1000, "0"], [1030, "NaN"]]
    asyncio.run(run())
    assert requests[0].url.params["step"] == "30"
    assert requests[0].url.params["timeout"] == "5.25"  # Prometheus rejects fractional unit literals such as 5.25s.


@pytest.mark.parametrize("query", ["a or vector(0)", "a OR on() vector(0.0)", "coalesce(a, 0)", "a or vector(-0e+1)"])
def test_zero_fill_is_rejected(query):
    with pytest.raises(ApiError) as exc:
        check_query(query)
    assert exc.value.status_code == 400


def test_selector_escapes_values_and_rejects_identity_labels():
    assert 'UUID="GPU-\\\"x"' in selector(["test"], {"UUID": 'GPU-"x'})
    with pytest.raises(ValueError):
        selector(["test"], {"workload_id": "w"})


@pytest.mark.parametrize("payload,status", [({"status": "error", "error": "private"}, 200), ({"status": "success", "data": {"resultType": "vector", "result": [{}]}}, 200), ({}, 503), ([1], 200)])
def test_tsdb_bad_response_is_sanitized(payload, status):
    async def run():
        async with httpx.AsyncClient(base_url="https://tsdb.example/", transport=httpx.MockTransport(lambda r: httpx.Response(status, json=payload))) as client:
            with pytest.raises(ApiError) as exc:
                await TSDB(client).query("test")
            assert exc.value.status_code == 503
            assert "private" not in exc.value.message
    asyncio.run(run())


def test_tsdb_point_limit(monkeypatch):
    monkeypatch.setattr(settings, "TSDB_MAX_POINTS", 2)
    async def run():
        async with httpx.AsyncClient(base_url="https://tsdb.example/") as client:
            with pytest.raises(ApiError) as exc:
                await TSDB(client).query_range("test", 0, 100, 30, 30)
            assert exc.value.code == "SERIES_LIMIT_EXCEEDED"
    asyncio.run(run())


def test_tsdb_response_limit_still_checks_historical_series(monkeypatch):
    monkeypatch.setattr(settings, "TSDB_MAX_POINTS", 2)
    async def run():
        payload = {"status": "success", "data": {"resultType": "matrix", "result": [
            {"metric": {"instance": str(i)}, "values": [[0, "1"], [30, "1"]]} for i in range(2)
        ]}}
        async with httpx.AsyncClient(base_url="https://tsdb.example/", transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload))) as client:
            with pytest.raises(ApiError) as exc:
                await TSDB(client).query_range("test", 0, 30, 30, 30, series_count=1)
            assert exc.value.code == "SERIES_LIMIT_EXCEEDED"
    asyncio.run(run())


def test_loki_preserves_structured_metadata_and_nanoseconds():
    async def run():
        def respond(request):
            assert request.headers["X-Scope-OrgID"] == "tenant-a"
            assert request.url.params["start"] == "1234567890123456789"
            return httpx.Response(200, json={"status": "success", "data": {"resultType": "streams", "result": [{"stream": {"namespace": "test"}, "values": [["1234567890123456789", "line", {"pod_uid": "uid"}]]}]}})
        async with httpx.AsyncClient(base_url="https://loki.example/", transport=httpx.MockTransport(respond)) as client:
            result = await Loki(client).query_range('{namespace="test"}', 1234567890123456789, 1234567890123456799, 1, "tenant-a")
            assert result["truncated"]
            assert result["result"][0]["values"][0][2] == {"pod_uid": "uid"}
            assert "X-Scope-OrgID" not in client.headers
    asyncio.run(run())


def test_node_relist_watch_delete_and_expired_version():
    async def run():
        calls = []
        def respond(request):
            calls.append(request)
            if not request.url.params["continue"]:
                return httpx.Response(200, json={"metadata": {"resourceVersion": "10", "continue": "next"}, "items": [{"metadata": {"uid": "u1", "name": "node-a"}}]})
            return httpx.Response(200, json={"metadata": {"resourceVersion": "10"}, "items": [{"metadata": {"uid": "u2", "name": "node-b"}}]})
        async with httpx.AsyncClient(base_url="https://kube.example/", transport=httpx.MockTransport(respond)) as client:
            cache = NodeCache(client)
            await cache.relist()
            assert len(calls) == 2 and len(cache.nodes) == 2 and cache.version == "10"
            cache.apply_event({"type": "DELETED", "object": {"metadata": {"uid": "u1", "resourceVersion": "11"}}})
            assert list(cache.nodes) == ["u2"]
            snapshot, available, _ = cache.snapshot()
            snapshot[0]["metadata"]["name"] = "changed"
            assert cache.nodes["u2"]["metadata"]["name"] == "node-b" and available
            with pytest.raises(ValueError):
                cache.apply_event({"type": "ERROR", "object": {"code": 410}})
            assert cache.version == ""
    asyncio.run(run())


def test_node_watch_task_cancels_and_closes_stream(monkeypatch):
    monkeypatch.setattr(settings, "KUBE_TOKEN_FILE", "")
    async def run():
        received, closed = asyncio.Event(), asyncio.Event()
        class Stream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield (json.dumps({"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": "2"}}}) + "\n").encode()
                received.set()
                await asyncio.Event().wait()

            async def aclose(self):
                closed.set()

        def respond(request):
            if "watch" in request.url.params:
                return httpx.Response(200, stream=Stream())
            return httpx.Response(200, json={"metadata": {"resourceVersion": "1"}, "items": []})

        async with httpx.AsyncClient(base_url="https://kube.example/", transport=httpx.MockTransport(respond)) as client:
            cache = NodeCache(client)
            cache.start()
            await asyncio.wait_for(received.wait(), 1)
            assert cache.version == "2" and cache.synced
            await cache.stop()
            assert cache.task.cancelled() and closed.is_set()
    asyncio.run(run())


def test_node_limit_is_independent_and_failed_relist_preserves_cache(monkeypatch):
    monkeypatch.setattr(settings, "TSDB_MAX_SERIES", 1)
    monkeypatch.setattr(settings, "KUBE_MAX_NODES", 2)
    async def run():
        payload = {"metadata": {"resourceVersion": "10"}, "items": [
            {"metadata": {"uid": str(i), "name": f"node-{i}"}} for i in range(2)
        ]}
        async with httpx.AsyncClient(base_url="https://kube.example/", transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload))) as client:
            cache = NodeCache(client)
            await cache.relist()
            assert len(cache.nodes) == 2
            event = {"type": "ADDED", "object": {"metadata": {"uid": "2", "name": "node-2", "resourceVersion": "11"}}}
            with pytest.raises(ValueError, match="cache limit"):
                cache.apply_event(event)
            assert len(cache.nodes) == 2 and cache.version == "10"
            payload["items"].append(event["object"])
            with pytest.raises(ValueError, match="node cache limit"):
                await cache.relist()
            assert len(cache.nodes) == 2 and cache.version == "10"
    asyncio.run(run())

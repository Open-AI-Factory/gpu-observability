import asyncio
import copy
import json
import threading

from aiohttp import web
from kubernetes_asyncio.client.exceptions import ApiException
import pytest
from sqlalchemy import text

from app import settings
from app.adapters.kube import KubeCollector, KubernetesAPI, NodeCache, RESOURCES, ResourceCache, clean_object, db_call
from app.repositories.resources import ResourceStore


def obj(uid, name, namespace=None, version="10", **extra):
    meta = {"uid": uid, "name": name, "resourceVersion": version, "creationTimestamp": "2026-09-10T00:00:00Z"}
    if namespace:
        meta["namespace"] = namespace
    return {"metadata": meta, **extra}


class FakeAPI:
    def __init__(self, pages):
        self.pages, self.calls = pages, []

    async def list(self, resource, **params):
        self.calls.append((resource.name, params))
        page = self.pages[resource.name][int(params.get("_continue") or 0)]
        if isinstance(page, Exception):
            raise page
        return copy.deepcopy(page)


def page(items, version="10", continuation=""):
    return {"metadata": {"resourceVersion": version, "continue": continuation}, "items": items}


def test_node_pagination_delete_expiry_and_copy(monkeypatch):
    monkeypatch.setattr(settings, "KUBE_MAX_NODES", 2)
    monkeypatch.setattr(settings, "TSDB_MAX_SERIES", 1)
    async def run():
        api = FakeAPI({"nodes": [page([obj("u1", "node-a")], continuation="1"), page([obj("u2", "node-b")])]})
        cache = NodeCache(api)
        await cache.relist()
        assert len(cache.nodes) == 2 and len(api.calls) == 2
        with pytest.raises(ValueError, match="cache limit"):
            await cache.apply_event({"type": "ADDED", "object": obj("u3", "node-c", version="11")})
        assert cache.version == "10"
        api.pages["nodes"][1] = page([obj("u2", "node-b"), obj("u3", "node-c")])
        with pytest.raises(ValueError, match="cache limit"):
            await cache.relist()
        assert len(cache.nodes) == 2
        await cache.apply_event({"type": "DELETED", "object": obj("u1", "node-a", version="11")})
        snapshot, available, _ = cache.snapshot()
        snapshot[0]["metadata"]["name"] = "changed"
        assert cache.nodes["u2"]["metadata"]["name"] == "node-b" and available
        with pytest.raises(ApiException):
            await cache.apply_event({"type": "ERROR", "object": {"code": 410}})
        assert cache.version == ""
    asyncio.run(run())


def test_cancel_closes_watch_stream():
    async def run():
        received, closed = asyncio.Event(), asyncio.Event()
        class API(FakeAPI):
            async def stream(self, resource, version):
                try:
                    yield {"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": "11"}}}
                    received.set()
                    await asyncio.Event().wait()
                finally:
                    closed.set()
        cache = NodeCache(API({"nodes": [page([])]}))
        cache.start()
        await asyncio.wait_for(received.wait(), 2)
        assert cache.version == "11"
        await cache.stop()
        assert closed.is_set() and cache.task is None
    asyncio.run(run())


def test_allowlist_drops_secrets_and_preserves_owner_status_and_gpu_requests():
    pod = obj("pod", "job-0", "team", spec={"nodeName": "node", "containers": [{"name": "main", "image": "image:v1", "resources": {"limits": {"nvidia.com/gpu": "1"}}, "env": [{"name": "TOKEN", "value": "private"}], "command": ["private"], "args": ["private"]}]}, status={"phase": "Running", "containerStatuses": [{"name": "main", "restartCount": 1, "state": {"terminated": {"exitCode": 137, "reason": "OOMKilled", "message": "private"}}}]})
    pod["metadata"].update(annotations={"secret": "private"}, managedFields=["private"], ownerReferences=[{"uid": "job", "name": "job", "kind": "Job", "apiVersion": "batch/v1", "controller": True}])
    result = clean_object(pod, next(r for r in RESOURCES if r.name == "pods"))
    assert "private" not in json.dumps(result)
    assert result["metadata"]["ownerReferences"][0]["uid"] == "job"
    assert result["spec"]["containers"][0]["resources"]["limits"]["nvidia.com/gpu"] == "1"
    assert result["status"]["containerStatuses"][0]["state"]["terminated"]["exitCode"] == 137


def test_snapshot_checkpoint_restart_and_event_dedup(database):
    async def run():
        store = ResourceStore(database, "cluster")
        api = FakeAPI({"namespaces": [page([obj("cluster", "kube-system"), obj("ns", "team")])],
                       "pods": [page([obj("p1", "same", "team")], continuation="1"), page([obj("p2", "second", "team")])]})
        caches = {r.name: ResourceCache(api, r, store) for r in RESOURCES}
        await caches["namespaces"].relist()
        await caches["pods"].relist()
        old = ResourceCache(api, caches["pods"].resource, store)
        await old.restore()
        assert set(old.objects) == {"p1", "p2"} and old.synced and not old.available and old.version == ""
        api.pages["pods"] = [page([obj("p3", "same", "team", version="12")], version="12")]
        await old.relist()
        with database.transaction() as connection:
            assert connection.scalar(text("SELECT count(*) FROM resource_objects WHERE resource='pods' AND deleted_at IS NOT NULL")) == 2
            assert connection.scalar(text("SELECT namespace_uid FROM resource_objects WHERE uid='p3'")) == "ns"
            assert connection.scalar(text("SELECT resource_version FROM source_checkpoints WHERE source='pods'")) == "12"
        event = obj("event", "event", "team", regarding={"uid": "p3", "kind": "Pod"}, reason="Started", type="Normal", note="started", eventTime="2026-09-10T00:01:00Z")
        for _ in range(2):
            await caches["events"].apply_event({"type": "ADDED", "object": event})
        with database.transaction() as connection:
            assert connection.scalar(text("SELECT count(*) FROM workload_events")) == 1
        await old.apply_event({"type": "DELETED", "object": obj("p3", "same", "team", version="13")})
        assert not old.objects
    asyncio.run(run())


def test_failed_list_does_not_publish_partial_snapshot_or_checkpoint(database):
    async def run():
        store = ResourceStore(database, "cluster")
        api = FakeAPI({"nodes": [page([obj("node", "node")])]})
        cache = NodeCache(api, store)
        await cache.relist()
        api.pages["nodes"] = [page([obj("other", "other")], version="11", continuation="1"), ApiException(status=410)]
        with pytest.raises(ApiException):
            await cache.relist()
        objects, checkpoint = store.read("nodes")
        assert [o["metadata"]["uid"] for o in objects] == ["node"] and checkpoint["resource_version"] == "10"
        assert list(cache.nodes) == ["node"]
    asyncio.run(run())


def test_collector_has_single_database_leader_and_releases_lock(database):
    first, second = ResourceStore(database, "cluster"), ResourceStore(database, "cluster")
    try:
        assert first.acquire() and not second.acquire()
        first.release()
        assert second.acquire()
    finally:
        first.release()
        second.release()


def test_cluster_uid_mismatch_is_rejected_before_persisting(database):
    async def run():
        store = ResourceStore(database, "expected")
        api = FakeAPI({"namespaces": [page([obj("different", "kube-system")])]})
        cache = ResourceCache(api, RESOURCES[0], store)
        with pytest.raises(ValueError, match="cluster UID mismatch"):
            await cache.relist()
        assert not store.read("namespaces")[0]
    asyncio.run(run())


def test_native_sdk_list_watch_and_token_rotation(monkeypatch, tmp_path):
    token = tmp_path / "token"
    token.write_text("first")
    monkeypatch.setattr(settings, "KUBE_CONFIG", "")
    monkeypatch.setattr(settings, "KUBE_TOKEN_FILE", str(token))
    async def run():
        calls = []
        async def serve(request):
            calls.append((request.method, request.headers.get("Authorization"), dict(request.query)))
            if request.query.get("watch"):
                return web.Response(text=json.dumps({"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": "11"}}}) + "\n")
            return web.json_response(page([obj("node", "node")]))
        app = web.Application()
        app.router.add_get("/api/v1/nodes", serve)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        monkeypatch.setattr(settings, "KUBE_API_URL", f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}")
        api = await KubernetesAPI.configured()
        try:
            cache = NodeCache(api)
            await cache.relist()
            token.write_text("second")
            events = api.stream(cache.resource, cache.version)
            event = await anext(events)
            await events.aclose()
            assert event["type"] == "BOOKMARK"
            assert calls[0][1] == "Bearer first" and calls[1][1] == "Bearer second"
            assert all(call[0] == "GET" for call in calls) and calls[1][2]["resourceVersion"] == "10"
        finally:
            await api.close()
            await runner.cleanup()
    asyncio.run(run())


def test_expired_watch_relists_and_recovers(database):
    async def run():
        recovered = asyncio.Event()
        class API(FakeAPI):
            watches = 0
            async def stream(self, resource, version):
                self.watches += 1
                if self.watches == 1:
                    self.pages["nodes"] = [page([obj("new", "node")], version="20")]
                    raise ApiException(status=410)
                recovered.set()
                yield {"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": "21"}}}
                await asyncio.Event().wait()
        store = ResourceStore(database, "cluster")
        api = API({"nodes": [page([obj("old", "node")])]})
        cache = NodeCache(api, store)
        cache.start()
        try:
            await asyncio.wait_for(recovered.wait(), 4)
        finally:
            await cache.stop()
        objects, checkpoint = store.read("nodes")
        assert [o["metadata"]["uid"] for o in objects] == ["new"]
        assert checkpoint["generation"] == 2 and checkpoint["gap_since"] is not None
    asyncio.run(run())


def test_cancellation_waits_for_database_transaction_before_returning():
    async def run():
        started, finish, done = threading.Event(), threading.Event(), threading.Event()
        def transaction():
            started.set()
            finish.wait(2)
            done.set()
        task = asyncio.create_task(db_call(transaction))
        await asyncio.to_thread(started.wait, 1)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        finish.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert done.is_set()
    asyncio.run(run())


def test_crd_discovery_uses_served_version_and_allowlist():
    async def run():
        collector = KubeCollector(None, None)
        collector.caches["customresourcedefinitions"].objects = {
            "definition": {"metadata": {"name": "pytorchjobs.kubeflow.org"}, "spec": {"group": "kubeflow.org", "names": {"plural": "pytorchjobs", "kind": "PyTorchJob"}, "versions": [{"name": "v1", "served": True, "storage": True}]}},
            "ignored": {"metadata": {"name": "secrets.example.org"}, "spec": {}},
        }
        await collector._custom_resources()
        assert collector.caches["pytorchjobs.kubeflow.org"].resource.path == "/apis/kubeflow.org/v1/pytorchjobs"
        assert "secrets.example.org" not in collector.caches
    asyncio.run(run())

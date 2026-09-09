"""Node list/watch cache for BFF v0. No cluster mutation or per-request Kubernetes reads.

ponytail: bounded HTTP informer for Nodes only. Use the Kubernetes client/controller
when M1 adds Pod owner traversal, CRDs, Events and leader election.
"""

import asyncio
import copy
import json
import logging
import time
from pathlib import Path

import httpx

from app import settings
from app.adapters.http import get_json
from app.schemas.errors import ApiError

log = logging.getLogger(__name__)


class NodeCache:
    def __init__(self, client: httpx.AsyncClient | None):
        self.client = client
        self.nodes: dict[str, dict] = {}
        self.version = ""
        self.observed_at: float | None = None
        self.available = False
        self.synced = False
        self.task: asyncio.Task | None = None

    def snapshot(self) -> tuple[list[dict], bool, float | None]:
        return copy.deepcopy(list(self.nodes.values())), self.available, self.observed_at

    def headers(self) -> dict[str, str]:
        if not settings.KUBE_TOKEN_FILE:
            return {}
        # Read on every reconnect so projected service-account token rotation works.
        token = Path(settings.KUBE_TOKEN_FILE).read_text(encoding="utf-8").strip()
        return {"Authorization": "Bearer " + token}

    async def relist(self) -> None:
        nodes = {}
        cursor = ""
        version = ""
        while True:
            body = await get_json(self.client, "api/v1/nodes", {"limit": 500, "continue": cursor}, "kube", headers=self.headers())
            version = body["metadata"]["resourceVersion"]
            for node in body["items"]:
                uid = node["metadata"]["uid"]
                if not isinstance(uid, str) or not node["metadata"].get("name"):
                    raise ValueError("invalid node metadata")
                nodes[uid] = node
            if len(nodes) > settings.TSDB_MAX_SERIES:
                raise ValueError("node cache limit")
            next_cursor = body["metadata"].get("continue", "")
            if not next_cursor:
                break
            if next_cursor == cursor:
                raise ValueError("repeated continuation")
            cursor = next_cursor
        self.nodes, self.version = nodes, version
        self.synced = self.available = True
        self.observed_at = time.time()

    def apply_event(self, event: dict) -> None:
        kind, obj = event["type"], event["object"]
        if kind == "ERROR":
            if obj.get("code") == 410:
                self.version = ""
            raise ValueError("watch status error")
        metadata = obj["metadata"]
        version = metadata["resourceVersion"]
        if not isinstance(version, str) or (kind != "BOOKMARK" and not isinstance(metadata.get("uid"), str)):
            raise ValueError("invalid watch metadata")
        if kind in {"ADDED", "MODIFIED"}:
            if not isinstance(metadata.get("name"), str) or (metadata["uid"] not in self.nodes and len(self.nodes) >= settings.TSDB_MAX_SERIES):
                raise ValueError("invalid node or cache limit")
            self.nodes[metadata["uid"]] = obj
        elif kind == "DELETED":
            self.nodes.pop(metadata["uid"], None)
        elif kind != "BOOKMARK":
            raise ValueError("unknown watch event")
        self.version = version
        self.available = True
        self.observed_at = time.time()

    async def run(self) -> None:
        delay = 1
        while True:
            try:
                if not self.version:
                    await self.relist()
                params = {"watch": "true", "allowWatchBookmarks": "true", "resourceVersion": self.version, "timeoutSeconds": 30}
                async with self.client.stream("GET", "api/v1/nodes", params=params, headers=self.headers(), timeout=40) as response:
                    if response.status_code == 410:
                        self.version = ""
                    response.raise_for_status()
                    buffer = b""
                    async for chunk in response.aiter_bytes():
                        buffer += chunk
                        if len(buffer) > settings.BACKEND_MAX_BYTES:
                            raise ValueError("watch event limit")
                        while b"\n" in buffer:
                            line, buffer = buffer.split(b"\n", 1)
                            if line.strip():
                                self.apply_event(json.loads(line))
                    if buffer.strip():
                        self.apply_event(json.loads(buffer))
                self.available = True
                self.observed_at = time.time()
                delay = 1
                await asyncio.sleep(0.1)
            except (ApiError, httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError, OSError) as exc:
                self.available = False
                log.warning("Node watch unavailable (%s); retry in %ss", type(exc).__name__, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)

    def start(self) -> None:
        if self.client is not None:
            self.task = asyncio.create_task(self.run())

    async def stop(self) -> None:
        if self.task is not None:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass

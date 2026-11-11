"""Kubernetes client, bounded caches, and PostgreSQL collector leadership.

Collection is read-only. The only write is the profile controller's Pod label patch (routing spec §4.5),
which runs only when OBS_PROFILE_ACTUATION=pod_label.
"""

import asyncio
import copy
import json
import logging
import re
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote

from kubernetes_asyncio import client, config, watch
from kubernetes_asyncio.client.exceptions import ApiException

from app import settings
from app.repositories.resources import ResourceStore

log = logging.getLogger(__name__)


async def db_call(function, *args, **kwargs):
    task = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        # Finish an in-flight transaction before releasing collector leadership.
        await task
        raise


@dataclass(frozen=True)
class Resource:
    name: str
    path: str
    kind: str
    api_version: str


RESOURCES = (
    Resource("namespaces", "/api/v1/namespaces", "Namespace", "v1"),
    Resource("nodes", "/api/v1/nodes", "Node", "v1"),
    Resource("pods", "/api/v1/pods", "Pod", "v1"),
    Resource("jobs", "/apis/batch/v1/jobs", "Job", "batch/v1"),
    Resource("cronjobs", "/apis/batch/v1/cronjobs", "CronJob", "batch/v1"),
    *(Resource(plural, "/apis/apps/v1/" + plural, kind, "apps/v1") for plural, kind in (
        ("deployments", "Deployment"), ("replicasets", "ReplicaSet"), ("statefulsets", "StatefulSet"),
        ("daemonsets", "DaemonSet"), ("controllerrevisions", "ControllerRevision"))),
    Resource("services", "/api/v1/services", "Service", "v1"),
    Resource("events", "/apis/events.k8s.io/v1/events", "Event", "events.k8s.io/v1"),
    Resource("customresourcedefinitions", "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", "CustomResourceDefinition", "apiextensions.k8s.io/v1"),
)
CRD_ALLOWLIST = {
    "pytorchjobs.kubeflow.org", "tfjobs.kubeflow.org", "trainjobs.trainer.kubeflow.org",
    "rayjobs.ray.io", "rayclusters.ray.io", "jobs.batch.volcano.sh", "podgroups.scheduling.volcano.sh",
    "trials.kubeflow.org", "inferenceservices.serving.kserve.io", "services.serving.knative.dev",
    "revisions.serving.knative.dev", "notebooks.kubeflow.org", "virtualmachines.kubevirt.io", "virtualmachineinstances.kubevirt.io",
    "configurations.serving.knative.dev",
}
LABELS = {"gpuorc.io/workload-id", "gpuorc.io/run-id", "gpuorc.io/slo-class", "gpuorc.io/primary-type",
          "gpuorc.io/platform-type", "gpuorc.io/collect-mode", "gpuorc.io/profile-session", "app.kubernetes.io/name",
          "app.kubernetes.io/part-of", "app", "controller-revision-hash",
          # GPU Operator node labels published through the KSM label allowlist.
          "nvidia.com/gpu.present", "nvidia.com/gpu.workload.config", "nvidia.com/gpu.product", "nvidia.com/gpu.count",
          "nvidia.com/gpu.memory", "nvidia.com/mig.capable", "nvidia.com/mig.strategy", "nvidia.com/mig.config",
          "nvidia.com/mig.config.state", "nvidia.com/gpu.sharing-strategy", "nvidia.com/gpu.replicas", "nvidia.com/mps.capable"}


def pick(value, keys):
    return {key: copy.deepcopy(value[key]) for key in keys if key in value} if isinstance(value, dict) else {}


def clean_object(obj: dict, resource: Resource) -> dict:
    if not isinstance(obj, dict) or not isinstance(obj.get("metadata"), dict):
        raise ValueError("invalid Kubernetes object")
    meta = obj["metadata"]
    for key in ("uid", "name", "resourceVersion"):
        if not isinstance(meta.get(key), str) or not meta[key] or len(meta[key]) > 1024:
            raise ValueError("invalid Kubernetes metadata")
    clean = {"apiVersion": resource.api_version, "kind": resource.kind,
             "metadata": pick(meta, ("uid", "name", "namespace", "resourceVersion", "creationTimestamp", "deletionTimestamp", "generation"))}
    labels = meta.get("labels") or {}
    clean["metadata"]["labels"] = {key: value for key, value in labels.items()
        if key in LABELS | {settings.KUBE_CAPABILITY_LABEL} and isinstance(value, str) and len(value) <= 256}
    clean["metadata"]["ownerReferences"] = [pick(ref, ("apiVersion", "kind", "name", "uid", "controller")) for ref in meta.get("ownerReferences", [])]
    spec, status = obj.get("spec") or {}, obj.get("status") or {}
    clean["spec"] = pick(spec, ("nodeName", "schedulerName", "serviceAccountName", "priority", "replicas", "completions", "parallelism", "backoffLimit", "suspend", "unschedulable"))
    clean["status"] = pick(status, ("phase", "reason", "startTime", "completionTime", "active", "succeeded", "failed", "ready", "replicas", "readyReplicas", "availableReplicas", "latestReadyRevisionName", "observedGeneration"))
    clean["status"]["conditions"] = [pick(c, ("type", "status", "reason", "lastTransitionTime", "lastProbeTime")) for c in status.get("conditions", [])]
    if resource.kind == "Node":
        clean["status"].update(pick(status, ("capacity", "allocatable", "nodeInfo")))
    elif resource.kind == "Pod":
        for key in ("containers", "initContainers"):
            clean["spec"][key] = [pick(c, ("name", "image", "resources", "restartPolicy")) for c in spec.get(key, [])]
        clean["spec"].update(pick(spec, ("resourceClaims",)))
        for key in ("containerStatuses", "initContainerStatuses"):
            clean["status"][key] = []
            for container in status.get(key, []):
                item = pick(container, ("name", "containerID", "imageID", "restartCount", "ready", "started"))
                for state in ("state", "lastState"):
                    item[state] = {name: pick(value, ("startedAt", "finishedAt", "exitCode", "signal", "reason"))
                                   for name, value in (container.get(state) or {}).items() if name in {"running", "waiting", "terminated"}}
                clean["status"][key].append(item)
    elif resource.kind == "Service":
        clean["spec"].update(pick(spec, ("selector", "type", "ports")))
    elif resource.kind == "CustomResourceDefinition":
        clean["spec"] = pick(spec, ("group", "names", "scope"))
        clean["spec"]["versions"] = [pick(v, ("name", "served", "storage")) for v in spec.get("versions", [])]
    elif resource.kind == "Event":
        clean.update(pick(obj, ("regarding", "related", "reason", "type", "eventTime", "deprecatedCount", "deprecatedFirstTimestamp", "deprecatedLastTimestamp", "series")))
        clean["note"] = str(obj.get("note", ""))[:4096]
    # Pod templates, env, command/args, managedFields and arbitrary annotations are never retained.
    if len(json.dumps(clean, allow_nan=False).encode()) > settings.KUBE_MAX_OBJECT_BYTES:
        raise ValueError("Kubernetes object exceeds size limit")
    return clean


class KubernetesAPI:
    def __init__(self, api: client.ApiClient):
        self.api = api

    @classmethod
    async def configured(cls):
        if not (settings.KUBE_API_URL or settings.KUBE_CONFIG):
            return None
        configuration = client.Configuration()
        if settings.KUBE_CONFIG:
            await config.load_kube_config(config_file=settings.KUBE_CONFIG, client_configuration=configuration)
        else:
            configuration.host = settings.KUBE_API_URL.rstrip("/")
            configuration.ssl_ca_cert = settings.KUBE_CA_FILE or None
            if settings.KUBE_TOKEN_FILE:
                def refresh(cfg):
                    cfg.api_key["BearerToken"] = Path(settings.KUBE_TOKEN_FILE).read_text(encoding="utf-8").strip()
                configuration.api_key["BearerToken"] = ""
                configuration.api_key_prefix["BearerToken"] = "Bearer"
                configuration.refresh_api_key_hook = refresh
        return cls(client.ApiClient(configuration))

    async def list(self, resource: Resource, *, limit=None, _continue=None, resource_version=None,
                   watch=False, allow_watch_bookmarks=False, timeout_seconds=None, _preload_content=True):
        """Read a resource collection, or return its native watch response."""
        params = {"limit": limit, "continue": _continue, "resourceVersion": resource_version,
                  "watch": "true" if watch else None, "allowWatchBookmarks": "true" if allow_watch_bookmarks else None,
                  "timeoutSeconds": timeout_seconds}
        response = await self.api.call_api(resource.path, "GET", query_params=[(k, v) for k, v in params.items() if v is not None],
            header_params={"Accept": "application/json"}, auth_settings=["BearerToken"], response_types_map={"200": "object"},
            _preload_content=False, _return_http_data_only=True, _request_timeout=(settings.BACKEND_TIMEOUT_SECONDS, (timeout_seconds or 0) + settings.BACKEND_TIMEOUT_SECONDS))
        if not _preload_content:
            return response
        return await self._read(response)

    @staticmethod
    async def _read(response):
        try:
            data = bytearray()
            async for chunk in response.content.iter_chunked(16384):
                data.extend(chunk)
                if len(data) > settings.BACKEND_MAX_BYTES:
                    raise ValueError("Kubernetes response exceeds byte limit")
            return json.loads(data)
        finally:
            response.close()

    async def pod(self, namespace: str, name: str, operations: "list[dict] | None" = None) -> dict:  # `list` is shadowed above
        """GET a Pod, or apply a JSON Patch to it when operations are given."""
        headers = {"Accept": "application/json"}
        if operations is not None:
            headers["Content-Type"] = "application/json-patch+json"
        response = await self.api.call_api(f"/api/v1/namespaces/{quote(namespace, safe='')}/pods/{quote(name, safe='')}",
            "PATCH" if operations is not None else "GET", header_params=headers, body=operations, auth_settings=["BearerToken"],
            response_types_map={"200": "object"}, _preload_content=False, _return_http_data_only=True,
            _request_timeout=settings.BACKEND_TIMEOUT_SECONDS)
        if not 200 <= response.status <= 299:
            response.close()
            raise ApiException(status=response.status, reason="Kubernetes Pod request failed")
        return await self._read(response)

    async def stream(self, resource: Resource, version: str):
        async with watch.Watch(return_type="object") as events:
            async for event in events.stream(self.list, resource, resource_version=version, allow_watch_bookmarks=True, timeout_seconds=30):
                yield event

    async def close(self):
        await self.api.close()


class ResourceCache:
    def __init__(self, api: KubernetesAPI | None, resource: Resource, store: ResourceStore | None = None):
        self.client, self.resource, self.store = api, resource, store
        self.objects: dict[str, dict] = {}
        self.version = ""
        self.observed_at = None
        self.available = self.synced = False
        self.reason_code = None
        self.task = None
        self.limit = settings.KUBE_MAX_NODES if resource.name == "nodes" else settings.KUBE_MAX_OBJECTS

    def snapshot(self):
        return copy.deepcopy(list(self.objects.values())), self.available, self.observed_at

    async def relist(self):
        objects, seen = {}, set()
        cursor, version = "", None
        while True:
            body = await self.client.list(self.resource, limit=100, _continue=cursor)
            metadata = body["metadata"]
            if not isinstance(metadata.get("resourceVersion"), str) or not metadata["resourceVersion"]:
                raise ValueError("missing list resourceVersion")
            if version is not None and metadata["resourceVersion"] != version:
                raise ValueError("inconsistent paginated resourceVersion")
            version = metadata["resourceVersion"]
            for obj in body["items"]:
                clean = clean_object(obj, self.resource)
                objects[clean["metadata"]["uid"]] = clean
            if len(objects) > self.limit:
                raise ValueError("resource cache limit")
            cursor = metadata.get("continue", "")
            if not cursor:
                break
            if cursor in seen:
                raise ValueError("repeated continuation")
            seen.add(cursor)
        if self.resource.name == "namespaces" and self.store:
            actual = next((o["metadata"]["uid"] for o in objects.values() if o["metadata"]["name"] == "kube-system"), None)
            if actual != self.store.cluster_uid:
                raise ValueError("cluster UID mismatch")
        if self.store:
            await db_call(self.store.save, self.resource.name, list(objects.values()), version, relist=True)
        self.objects, self.version = objects, version
        self.synced = self.available = True
        self.reason_code = None
        self.observed_at = time.time()

    async def apply_event(self, event):
        kind, obj = event["type"], event["object"]
        if kind == "ERROR":
            if obj.get("code") == 410:
                self.version = ""
            raise ApiException(status=obj.get("code", 500), reason="watch status error")
        version = obj.get("metadata", {}).get("resourceVersion")
        if not isinstance(version, str) or not version:
            raise ValueError("invalid watch resourceVersion")
        if kind == "BOOKMARK":
            clean = None
        elif kind in {"ADDED", "MODIFIED", "DELETED"}:
            clean = clean_object(obj, self.resource)
            if kind != "DELETED" and clean["metadata"]["uid"] not in self.objects and len(self.objects) >= self.limit:
                raise ValueError("resource cache limit")
        else:
            raise ValueError("unknown watch event")
        if self.store:
            await db_call(self.store.save, self.resource.name, [clean] if clean else [], version, deleted=kind == "DELETED")
        if clean:
            if kind == "DELETED":
                self.objects.pop(clean["metadata"]["uid"], None)
            else:
                self.objects[clean["metadata"]["uid"]] = clean
        self.version = version
        self.available = True
        self.observed_at = time.time()

    async def restore(self, follower=False):
        if self.store:
            objects, saved = await db_call(self.store.read, self.resource.name)
            self.objects = {obj["metadata"]["uid"]: obj for obj in objects}
            self.synced = bool(saved and saved["synced"])
            self.observed_at = saved["last_success_at"].timestamp() if saved and saved["last_success_at"] else None
            self.available = bool(follower and saved and saved["available"] and self.observed_at and time.time() - self.observed_at <= settings.GPU_CACHE_STALE_SECONDS)
            self.version = ""  # Restart LISTs; reconcile deletion during downtime.

    async def run(self):
        delay = 1
        while True:
            try:
                if not self.version:
                    await self.relist()
                async for event in self.client.stream(self.resource, self.version):
                    await self.apply_event(event)
                if self.store:
                    await db_call(self.store.save, self.resource.name, [], self.version)
                self.available = True
                self.observed_at = time.time()
                delay = 1
                await asyncio.sleep(0.1)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                status = exc.status if isinstance(exc, ApiException) else None
                if status == 410:
                    self.version = ""
                self.available = False
                self.reason_code = {403: "SOURCE_FORBIDDEN", 404: "NOT_EXPOSED", 410: "HISTORY_GAP"}.get(status, "SOURCE_UNAVAILABLE")
                if self.store:
                    try:
                        await db_call(self.store.checkpoint, self.resource.name, False, self.reason_code)
                    except Exception:
                        log.warning("Kubernetes checkpoint unavailable for %s", self.resource.name)
                log.warning("Kubernetes %s unavailable (%s); retry in %ss", self.resource.name, type(exc).__name__, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)

    def start(self):
        if self.client is not None and self.task is None:
            self.task = asyncio.create_task(self.run())

    async def stop(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None


class NodeCache(ResourceCache):
    def __init__(self, api, store=None):
        super().__init__(api, next(resource for resource in RESOURCES if resource.name == "nodes"), store)

    @property
    def nodes(self):
        return self.objects

    @nodes.setter
    def nodes(self, value):
        self.objects = value


class KubeCollector:
    def __init__(self, api, store):
        self.api, self.store = api, store
        if store:
            store.require_leader = True
        self.caches = {resource.name: ResourceCache(api, resource, store) for resource in RESOURCES}
        self.caches["nodes"] = NodeCache(api, store)
        self.task = None

    async def _custom_resources(self):
        definitions = self.caches["customresourcedefinitions"].objects.values()
        for obj in definitions:
            if obj["metadata"]["name"] not in CRD_ALLOWLIST:
                continue
            spec = obj["spec"]
            versions = [v for v in spec["versions"] if v.get("served")]
            versions.sort(key=lambda v: not v.get("storage", False))
            if versions:
                api = spec["group"] + "/" + versions[0]["name"]
                name = obj["metadata"]["name"]
                if name != spec["names"]["plural"] + "." + spec["group"] or not re.fullmatch(r"[a-z][a-z0-9]*", versions[0]["name"]):
                    raise ValueError("invalid custom resource discovery")
                path = "/apis/" + api + "/" + spec["names"]["plural"]
                if name in self.caches and self.caches[name].resource.path != path:
                    await self.caches[name].stop()
                    del self.caches[name]
                if name not in self.caches:
                    resource = Resource(name, path, spec["names"]["kind"], api)
                    self.caches[name] = ResourceCache(self.api, resource, self.store)
                    self.caches[name].start()

    async def run(self):
        while True:
            try:
                if self.store and not await db_call(self.store.acquire):
                    await self.caches["nodes"].restore(follower=True)
                    await asyncio.sleep(5)
                    continue
                for cache in self.caches.values():
                    await cache.restore()
                if self.store:
                    await self.caches["namespaces"].relist()
                for cache in self.caches.values():
                    cache.start()
                while True:
                    await asyncio.sleep(5)
                    if self.store:
                        await db_call(self.store.acquire)
                        await db_call(self.store.retry_projections)
                    await self._custom_resources()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("Kubernetes collector unavailable (%s)", type(exc).__name__)
            finally:
                await asyncio.gather(*(cache.stop() for cache in self.caches.values()))
                if self.store:
                    try:
                        await db_call(self.store.release)
                    except Exception:
                        log.warning("Collector lock connection lost; retrying")
            await asyncio.sleep(5)

    def start(self):
        if self.api:
            self.task = asyncio.create_task(self.run())

    async def stop(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)

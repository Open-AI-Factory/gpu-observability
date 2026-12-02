"""BFF GPU reads from a bounded snapshot. PG allocation fields remain explicitly absent."""

import asyncio
import copy
import json
import math
import re
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from fastapi import Depends, Request

from app import settings
from app.adapters.catalog import load_catalog
from app.adapters.kube import NodeCache
from app.adapters.tsdb import QueryResult, TSDB, named, sample_timestamps, selector
from app.deps.tenant import Access, get_access, gpu_grants
from app.deps.params import TimeRange
from app.schemas.errors import ApiError
from app.services.metrics import aggregate, instance_id, label_key, normalize, samples


def cluster_uid(cluster_id: str | None = None) -> str:
    if not settings.CLUSTER_UID:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "cluster identity is not configured", {"backend": "inventory"})
    if cluster_id is not None and cluster_id not in {settings.CLUSTER_UID, *settings.CLUSTER_ALIASES}:
        raise ApiError(404, "CLUSTER_NOT_FOUND", "cluster not found")
    return settings.CLUSTER_UID


def cluster_labels() -> dict[str, str]:
    return {"cluster_id": settings.PROMETHEUS_CLUSTER_ID} if settings.PROMETHEUS_CLUSTER_ID else {}


def absent(reason: str = "not_instrumented") -> dict:
    return {"value": None, "availability": "absent", "missing_reason": reason}


def nonnegative_int64(value) -> int | None:
    try:
        number = Decimal(str(value))
        if number.is_finite() and 0 <= number <= 2**63 - 1 and number == number.to_integral_value():
            return int(number)
    except InvalidOperation:
        pass
    return None


def nvidia_catalog():
    result = []
    for metric in load_catalog():
        mappings = [m for m in metric.vendor_mappings if m.vendor == "nvidia" and m.source == "dcgm"]
        if mappings:
            result.append(metric.model_copy(update={"vendor_mappings": mappings}))
    if not result:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "NVIDIA catalog is not configured", {"backend": "catalog"})
    return result


def iso(stamp: float | None) -> str | None:
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat() if stamp is not None else None


@dataclass
class Snapshot:
    parts: dict[str, QueryResult] = field(default_factory=dict)
    source_observed_at: dict[str, float] = field(default_factory=dict)
    inventory_rows: list[dict] = field(default_factory=list)
    nodes: list[dict] = field(default_factory=list)
    reasons: set[str] = field(default_factory=set)
    observed_at: float = 0
    stale: bool = False

    def rows(self, source: str) -> list[dict]:
        return self.parts[source].data["result"] if source in self.parts else []


class GPUService:
    tenant_scoped = False

    def __init__(self, tsdb: TSDB, nodes: NodeCache):
        self.tsdb, self.nodes = tsdb, nodes
        self.cached: Snapshot | None = None
        self.saved: dict[str, tuple[float, QueryResult]] = {}
        self.lock = asyncio.Lock()

    async def snapshot(self) -> Snapshot:
        cluster_uid()
        # ponytail: request-refreshed process cache. Upgrade to products materialization in M1.
        async with self.lock:
            now = time.time()
            if self.cached is not None and now - self.cached.observed_at < settings.GPU_CACHE_SECONDS:
                return self.cached
            metrics = nvidia_catalog()
            names = [m.vendor_mappings[0].metric_name for m in metrics]
            expression = named(selector(names, cluster_labels()))
            calls = {
                "dcgm": self.tsdb.query(expression, now),
                "timestamps": self.tsdb.query(sample_timestamps(names, cluster_labels()), now),
                "ksm": self.tsdb.query(selector([
                    "kube_node_status_allocatable", "kube_node_status_capacity", "kube_node_info",
                    "kube_node_status_condition", "kube_node_spec_unschedulable", "node_uname_info", "kube_node_labels",
                    "kubernetes_build_info", "gpu_operator_build_info", "dcgm_exporter_build_info",
                ], cluster_labels()), now),
                "alerts": self.tsdb.alerts(),
            }
            results = await asyncio.gather(*calls.values(), return_exceptions=True)
            snapshot = Snapshot(observed_at=now)
            for name, result in zip(calls, results):
                if isinstance(result, Exception):
                    if not isinstance(result, ApiError) or result.status_code != 503:
                        raise result
                    snapshot.reasons.add("SOURCE_UNAVAILABLE")
                    saved = self.saved.get(name)
                    if saved and now - saved[0] <= settings.GPU_CACHE_STALE_SECONDS:
                        snapshot.parts[name] = saved[1]
                        snapshot.source_observed_at[name] = saved[0]
                        snapshot.stale = True
                else:
                    snapshot.parts[name] = result
                    snapshot.source_observed_at[name] = now
                    self.saved[name] = (now, result)
                    snapshot.reasons.update(result.reason_codes)
            snapshot.nodes, available, node_observed = self.nodes.snapshot()
            if self.nodes.client is not None and not available:
                snapshot.reasons.add("SOURCE_UNAVAILABLE")
                if node_observed is None or now - node_observed > settings.GPU_CACHE_STALE_SECONDS:
                    snapshot.nodes = []
                snapshot.stale |= bool(snapshot.nodes)
            if not ({"dcgm", "ksm"} & snapshot.parts.keys()) and not (available and self.nodes.synced):
                raise ApiError(503, "BACKEND_UNAVAILABLE", "GPU inventory sources are unavailable", {"backend": "inventory"}, {"Retry-After": "5"})
            snapshot.inventory_rows, snapshot.reasons = self._build_inventory(snapshot)
            self.cached = snapshot
            return snapshot

    def inventory(self, snapshot: Snapshot) -> list[dict]:
        # Shared read-only rows; resolve copies records that detail routes customize.
        return snapshot.inventory_rows

    def _build_inventory(self, snapshot: Snapshot) -> tuple[list[dict], set[str]]:
        reasons = set(snapshot.reasons)
        uid = cluster_uid()
        nodes = {n["metadata"]["name"]: n for n in snapshot.nodes}
        grouped = defaultdict(list)
        for row in snapshot.rows("dcgm"):
            labels = row["metric"]
            gpu = labels.get("UUID", labels.get("gpu_uuid", ""))
            if gpu.startswith("GPU-"):
                grouped[gpu].append(labels)
        rows = []
        catalog = nvidia_catalog()
        for gpu, labels in sorted(grouped.items()):
            def unique(*names):
                values = {label[name] for label in labels for name in names if label.get(name)}
                return next(iter(values)) if len(values) == 1 else None
            node_name = unique("Hostname", "node_name")
            node = nodes.get(node_name, {})
            node_labels = node.get("metadata", {}).get("labels", {})
            instances = sorted({instance_id(label) for label in labels if instance_id(label)})
            capability = settings.NODE_CAPABILITY_PROFILES.get(node_name, node_labels.get(settings.KUBE_CAPABILITY_LABEL, "unmeasured" if instances else "full_gpu"))
            if capability not in settings.CAPABILITY_PROFILES:
                capability = "unmeasured"
            metrics = normalize(snapshot.rows("dcgm"), snapshot.rows("timestamps"), catalog, gpu, capability)
            memory_metrics = [r for r in metrics if r["entity_scope"] == "physical_gpu" and r["standard_name"] in {"gpu_framebuffer_free_bytes", "gpu_framebuffer_used_bytes", "gpu_framebuffer_reserved_bytes", "gpu_framebuffer_total_bytes"}]
            memory = {r["standard_name"]: r["value"] for r in memory_metrics if r["availability"] == "available"}
            memory_parts = [memory.get("gpu_framebuffer_" + kind + "_bytes") for kind in ("free", "used", "reserved")]
            index_raw = unique("gpu")
            gpu_index = nonnegative_int64(index_raw)
            integer_parts = [nonnegative_int64(value) for value in memory_parts]
            reported_total = memory.get("gpu_framebuffer_total_bytes")
            # DCGM FB_TOTAL (field 250) is authoritative; the free+used+reserved sum is the fallback.
            memory_total = nonnegative_int64(reported_total) if reported_total is not None else \
                nonnegative_int64(sum(integer_parts)) if all(value is not None for value in integer_parts) else None
            invalid_index = index_raw is not None and gpu_index is None
            invalid_memory = (
                any("INVALID_SAMPLE" in row["reason_codes"] for row in memory_metrics)
                or (reported_total is not None and memory_total is None)
                or (reported_total is None and any(raw is not None and value is None for raw, value in zip(memory_parts, integer_parts)))
                or (reported_total is None and all(value is not None for value in integer_parts) and memory_total is None)
            )
            link = {r["standard_name"]: r["value"] for r in metrics if r["entity_scope"] == "physical_gpu" and r["availability"] == "available"
                    and r["standard_name"].startswith("gpu_pcie_") and r["standard_name"].endswith(("_generation", "_width"))}
            pcie_link = {key: nonnegative_int64(link.get("gpu_pcie_" + key)) for key in ("link_generation", "link_width", "max_link_generation", "max_link_width")}
            # Width only: the link generation can drop at idle for power saving. Reported, not judged as a fault.
            pcie_link["width_below_max"] = pcie_link["link_width"] < pcie_link["max_link_width"] \
                if None not in (pcie_link["link_width"], pcie_link["max_link_width"]) else None
            if invalid_index or invalid_memory:
                reasons.add("INVALID_SAMPLE")
            rows.append({
                "cluster_uid": uid, "gpu_uuid": gpu, "gpu_index": gpu_index, "gpu_vendor": "nvidia",
                "node_name": node_name, "gpu_model": unique("modelName", "gpu_model"),
                "driver_version": unique("DCGM_FI_DRIVER_VERSION"), "pci_bus_id": unique("pci_bus_id"),
                "memory_total_bytes": memory_total,
                "mig_mode": True if instances else None, "gpu_instance_ids": instances,
                "allocation_mode": "mig" if instances else "physical", "entity_scope": "physical_gpu",
                "capability_profile": capability, "status": "unknown", "allocation": absent(),
                "identity_source": "dcgm_uuid", "identity_status": "EXACT", "source": "dcgm",
                "as_of": iso(snapshot.observed_at), "observed_at": iso(snapshot.observed_at),
                "metrics": metrics, "pcie_link": pcie_link,
                "field_quality": {
                    "gpu_index": {"availability": "available" if gpu_index is not None else "absent", "missing_reason": None if gpu_index is not None else ("unmeasured" if invalid_index else "not_exposed")},
                    "memory_total_bytes": {"availability": "available" if memory_total is not None else "absent", "missing_reason": None if memory_total is not None else ("unmeasured" if invalid_memory else "not_exposed")},
                    "pcie_link": {"availability": "available" if pcie_link["width_below_max"] is not None else "absent", "missing_reason": None if pcie_link["width_below_max"] is not None else "not_exposed"},
                },
            })
        # KSM repeats across replicas; do not add replica values or invent UUIDs for a resource count.
        resources = {re.sub(r"[^a-zA-Z0-9_]", "_", name): name for name in settings.PASSTHROUGH_RESOURCES}
        passthrough = defaultdict(set)
        for sample in snapshot.rows("ksm"):
            labels = sample["metric"]
            if labels.get("__name__") != "kube_node_status_allocatable":
                continue
            if labels.get("resource") not in resources or not labels.get("node"):
                continue
            try:
                count = float(sample["value"][1])
                if math.isfinite(count) and count >= 0 and count.is_integer():
                    passthrough[(labels["node"], labels["resource"])].add(int(count))
            except (ValueError, TypeError):
                continue
        for (node, resource), counts in sorted(passthrough.items()):
            count = next(iter(counts)) if len(counts) == 1 else None
            if count == 0:
                continue
            if count is None:
                reasons.add("DUPLICATE_SAMPLE_CONFLICT")
            rows.append({
                "cluster_uid": uid, "gpu_uuid": None, "gpu_index": None, "gpu_vendor": "nvidia",
                "node_name": node, "gpu_model": None, "driver_version": None, "pci_bus_id": None,
                "memory_total_bytes": None, "mig_mode": None, "gpu_instance_ids": [],
                "allocation_mode": "passthrough", "entity_scope": "extended_resource",
                "resource_name": resources[resource], "resource_count": count,
                "capability_profile": "vm_passthrough", "status": "unknown", "allocation": absent(),
                "guest": absent(), "identity_source": "absent", "identity_status": "SIGNAL_MISSING",
                "source": "kube-state-metrics", "as_of": iso(snapshot.observed_at), "observed_at": iso(snapshot.observed_at),
                "metrics": [],
            })
        return rows, reasons

    def resolve(self, snapshot: Snapshot, gpu_uuid: str) -> tuple[dict, str | None]:
        parent, child = gpu_uuid, None
        if gpu_uuid.startswith("MIG-"):
            matches = {(r["metric"].get("UUID", r["metric"].get("gpu_uuid")), r["metric"].get("GPU_I_ID") or r["metric"].get("gpu_instance_id"))
                       for r in snapshot.rows("dcgm") if r["metric"].get("GPU_I_UUID") == gpu_uuid}
            if matches:
                if len(matches) != 1 or any(not parent or not parent.startswith("GPU-") or not child for parent, child in matches):
                    raise ApiError(503, "BACKEND_UNAVAILABLE", "MIG parent and instance identity is missing or ambiguous", {"backend": "inventory"})
                parent, child = next(iter(matches))
        for gpu in self.inventory(snapshot):
            if gpu["gpu_uuid"] == parent:
                return copy.deepcopy(gpu), child
        if "dcgm" not in snapshot.parts:
            raise ApiError(503, "BACKEND_UNAVAILABLE", "GPU source unavailable", {"backend": "tsdb"})
        raise ApiError(404, "GPU_NOT_FOUND", "GPU not found")

    def anomalies(self, snapshot: Snapshot) -> list[dict]:
        rows = []
        for alert in snapshot.parts.get("alerts", QueryResult({"alerts": []})).data["alerts"]:
            labels = alert.get("labels", {})
            if not isinstance(labels, dict) or not isinstance(alert.get("activeAt"), str):
                continue
            if settings.PROMETHEUS_CLUSTER_ID and labels.get("cluster_id") != settings.PROMETHEUS_CLUSTER_ID:
                continue
            gpu = labels.get("UUID", labels.get("gpu_uuid"))
            node = labels.get("Hostname", labels.get("node_name", labels.get("node")))
            name = labels.get("alertname", "")
            if not gpu and not any(word in name.lower() for word in ("gpu", "dcgm", "hardware", "edac", "rasdaemon", "ipmi")):
                continue
            try:
                detected = datetime.fromisoformat(alert["activeAt"].replace("Z", "+00:00"))
                if detected.tzinfo is None:
                    continue
            except ValueError:
                continue
            rows.append({"cluster_uid": cluster_uid(), "gpu_uuid": gpu, "node_name": node,
                         "severity": labels.get("severity", "info"), "reason": name,
                         "source": "prometheus_rule", "state": alert.get("state"),
                         "detected_at": detected.isoformat(), "resolved_at": None,
                         "evidence_ref": None})
        return sorted(rows, key=lambda r: (r["detected_at"], r["reason"], r["gpu_uuid"] or ""), reverse=True)

    def filter_samples(self, rows: list[dict], timestamps: list[dict]) -> list[dict]:
        return rows

    async def metrics(self, gpu_uuid: str, window: TimeRange, names: list[str] | None, scope: str | None, include_native: bool) -> tuple[list[dict], set[str]]:
        catalog = nvidia_catalog()
        requested = set(names) if names else {m.standard_name for m in catalog}
        unknown = requested - {m.standard_name for m in catalog}
        if unknown:
            raise ApiError(400, "UNKNOWN_STANDARD_NAME", "metric is not in the catalog", {"unknown": sorted(unknown)})
        selected = [m for m in catalog if m.standard_name in requested]
        aggregation = window.aggregation.value if window.aggregation else "raw"
        if aggregation == "rate" and any(m.metric_type != "counter" for m in selected):
            raise ApiError(400, "INVALID_PARAMETER", "rate requires counter metrics")
        if aggregation not in {"raw", "last", "rate"} and any(m.metric_type == "counter" for m in selected):
            raise ApiError(400, "INVALID_PARAMETER", "counter supports raw, last or rate")
        start, end = window.start.timestamp(), window.end.timestamp()
        if end - start > settings.METRICS_MAX_RANGE_SECONDS:
            raise ApiError(400, "INVALID_TIME_RANGE", "metrics range exceeds maximum")
        snapshot = await self.snapshot()
        gpu, child = self.resolve(snapshot, gpu_uuid)
        if child:
            if scope == "physical_gpu":
                raise ApiError(400, "INVALID_PARAMETER", "MIG UUID selects gpu_instance scope")
            scope = "gpu_instance"
        labels = {**cluster_labels(), "UUID": gpu["gpu_uuid"]}
        metric_names = [m.vendor_mappings[0].metric_name for m in selected]
        # Count raw series, including replicas and other MIG instances fetched before scope filtering.
        counts = Counter(
            row["metric"].get("metric_name", row["metric"].get("__name__"))
            for row in snapshot.rows("dcgm") if row["metric"].get("UUID") == gpu["gpu_uuid"]
        )
        series_count = sum(max(1, counts[name]) for name in metric_names)
        expression = named(selector(metric_names, labels))
        source_expression = sample_timestamps(metric_names, labels)
        interval = max(m.source_collect_interval["M1"] for m in selected)
        if aggregation == "rate":
            terms = []
            for m in selected:
                name = m.vendor_mappings[0].metric_name
                raw = selector([name], labels)
                rate_window = max(4 * interval, window.step or interval)
                expression = f"(rate({raw}[{rate_window}s]) and (max_over_time({raw}[{rate_window}s]) < 9223372036854775792))"
                terms.append(f'label_replace({expression}, "metric_name", {json.dumps(name)}, "", "")')
            expression = " or ".join(terms)
        results = await asyncio.gather(
            self.tsdb.query_range(expression, start, end, window.step, interval, series_count=series_count),
            self.tsdb.query_range(source_expression, start, end, window.step, interval, series_count=series_count),
            return_exceptions=True,
        )
        reasons = set()
        valid = []
        for result in results:
            if isinstance(result, Exception):
                if not isinstance(result, ApiError) or result.status_code != 503:
                    raise result
                reasons.add("SOURCE_UNAVAILABLE")
                valid.append([])
            else:
                reasons.update(result.reason_codes)
                valid.append(result.data["result"])
        rows = normalize(self.filter_samples(valid[0], valid[1]), valid[1], selected, gpu["gpu_uuid"], gpu["capability_profile"], entity_scope=scope, instance=child, include_native=include_native, source_available=not isinstance(results[0], Exception))
        aggregate(rows, aggregation)
        for row in rows:
            row["step"] = max(window.step or interval, interval)
            row["aggregation"] = aggregation
            row["expected_sample_count"] = math.floor((end - start) / row["source_collect_interval"]) + 1
            row["labels"]["cluster_id"] = settings.PROMETHEUS_CLUSTER_ID or cluster_uid()
            if gpu["node_name"]:
                row["labels"]["node_name"] = gpu["node_name"]
            if aggregation == "rate":
                row.update(unit=row["unit"] + "/s", value_origin="derived", reset_detected=None)
            reasons.update(row["reason_codes"])
        return rows, reasons


class TenantGPUService(GPUService):
    tenant_scoped = True

    def __init__(self, base: GPUService, grants: dict[str, dict]):
        self.base, self.grants = base, grants
        self.tsdb, self.nodes = base.tsdb, base.nodes

    def allows(self, gpu: str, stamp: float) -> bool:
        grant = self.grants.get(gpu)
        return bool(grant and math.isfinite(stamp) and grant['valid_from'].timestamp() <= stamp
                    and (grant['valid_to'] is None or stamp < grant['valid_to'].timestamp()))

    def filter_samples(self, rows: list[dict], timestamps: list[dict]) -> list[dict]:
        source_times = {}
        for row in timestamps:
            for evaluated, value in samples(row):
                try:
                    stamp = float(value)
                    if math.isfinite(stamp) and stamp <= evaluated:
                        source_times[(label_key(row['metric']), evaluated)] = stamp
                except (TypeError, ValueError):
                    continue
        output = []
        for row in rows:
            gpu = row['metric'].get('UUID', row['metric'].get('gpu_uuid'))
            valid = [point for point in samples(row) if self.allows(gpu, point[0])
                     and self.allows(gpu, source_times.get((label_key(row['metric']), point[0]), float('nan')))]
            if valid:
                output.append({'metric': row['metric'], 'values': valid} if 'values' in row
                              else {'metric': row['metric'], 'value': valid[0]})
        return output

    async def snapshot(self) -> Snapshot:
        if not self.grants:
            return Snapshot(parts={'dcgm': QueryResult({'result': []})}, reasons={'GPU_OWNERSHIP_UNVERIFIED'}, observed_at=time.time())
        live = await self.base.snapshot()
        # A physical grant does not authorize metrics aggregated across MIG tenants.
        allowed = {row['gpu_uuid'] for row in live.inventory_rows
                   if row['gpu_uuid'] in self.grants and not row['gpu_instance_ids']}
        hosts = {row['node_name'] for row in live.inventory_rows if row['gpu_uuid'] in allowed}
        parts = {}
        for key, part in live.parts.items():
            if key == 'alerts':
                alerts = []
                for alert in part.data['alerts']:
                    gpu = alert.get('labels', {}).get('UUID', alert.get('labels', {}).get('gpu_uuid'))
                    try:
                        stamp = datetime.fromisoformat(alert.get('activeAt', '').replace('Z', '+00:00'))
                        if stamp.tzinfo is not None and gpu in allowed and self.allows(gpu, stamp.timestamp()):
                            alerts.append(alert)
                    except (TypeError, ValueError):
                        continue
                parts[key] = replace(part, data={'alerts': alerts})
            else:
                rows = [r for r in part.data['result'] if
                        (r['metric'].get('UUID', r['metric'].get('gpu_uuid')) in allowed if key != 'ksm' else
                         r['metric'].get('node', r['metric'].get('nodename')) in hosts and
                         r['metric'].get('__name__') not in {'kube_node_status_capacity', 'kube_node_status_allocatable'})]
                if key == 'dcgm':
                    rows = self.filter_samples(rows, live.rows('timestamps'))
                parts[key] = replace(part, data={**part.data, 'result': rows})
        nodes = copy.deepcopy([n for n in live.nodes if n['metadata']['name'] in hosts])
        for node in nodes:
            node.setdefault('status', {}).update(capacity={}, allocatable={})
        scoped = replace(live, parts=parts, nodes=nodes, inventory_rows=[], reasons=set(live.reasons))
        scoped.inventory_rows, scoped.reasons = self._build_inventory(scoped)
        return scoped

    def resolve(self, snapshot: Snapshot, gpu_uuid: str) -> tuple[dict, str | None]:
        if gpu_uuid not in {row['gpu_uuid'] for row in snapshot.inventory_rows}:
            raise ApiError(403, 'TENANT_ACCESS_DENIED', 'resource is outside the verified tenant scope')
        return super().resolve(snapshot, gpu_uuid)

    async def metrics(self, gpu_uuid, window, names, scope, include_native):
        lookback = 0
        if window.aggregation and window.aggregation.value == 'rate':
            lookback = max(4 * max(m.source_collect_interval['M1'] for m in nvidia_catalog()), window.step or 0)
        if not self.allows(gpu_uuid, window.start.timestamp() - lookback) or not self.allows(gpu_uuid, window.end.timestamp()):
            raise ApiError(403, 'TENANT_ACCESS_DENIED', 'time range is outside the verified tenant scope')
        return await super().metrics(gpu_uuid, window, names, scope, include_native)


def get_gpu_service(request: Request, access: Access = Depends(get_access)) -> GPUService:
    base = request.app.state.gpus
    return base if access.admin else TenantGPUService(base, gpu_grants(request, access))

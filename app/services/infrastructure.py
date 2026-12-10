"""Cluster and Node BFF views over the shared, bounded source snapshot."""

import math
import re
from collections import defaultdict
from decimal import Decimal, InvalidOperation

from app import settings
from app.schemas.errors import ApiError
from app.services.gpus import GPUService, Snapshot, cluster_uid, iso

NODE_NAME_PATTERN = r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*$"
NODE_GPU_LABELS = (
    "nvidia.com/gpu.present", "nvidia.com/gpu.workload.config", "nvidia.com/gpu.product", "nvidia.com/gpu.count",
    "nvidia.com/gpu.memory", "nvidia.com/mig.capable", "nvidia.com/mig.strategy", "nvidia.com/mig.config",
    "nvidia.com/mig.config.state", "nvidia.com/gpu.sharing-strategy", "nvidia.com/gpu.replicas", "nvidia.com/mps.capable",
)


def quantity(raw) -> int | float | None:
    match = re.fullmatch(r"([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)([numkKMGTPE]|[KMGTPE]i)?", str(raw))
    if not match:
        return None
    suffix = match[2] or ""
    powers = {"n": -9, "u": -6, "m": -3, "": 0, "k": 3, "K": 3, "M": 6, "G": 9, "T": 12, "P": 15, "E": 18}
    factor = Decimal(1024) ** ("KMGTPE".index(suffix[0]) + 1) if suffix.endswith("i") else Decimal(10) ** powers[suffix]
    try:
        value = Decimal(match[1]) * factor
        if not value.is_finite() or value < 0 or value > 2**63 - 1:
            return None
        return int(value) if value == value.to_integral_value() else float(value)
    except InvalidOperation:
        return None


def field_quality(value, reason="not_exposed") -> dict:
    return {"availability": "available" if value is not None else "absent", "missing_reason": None if value is not None else reason}


def number(sample: dict) -> float | None:
    try:
        value = float(sample["value"][1])
        return value if math.isfinite(value) and value >= 0 else None
    except (ValueError, TypeError):
        return None


def unique(values):
    values = set(values)
    return next(iter(values)) if len(values) == 1 else None


def gpu_labels(rows: list[dict], watch: dict | None) -> dict[str, str]:
    """GPU Operator node labels: Watch metadata first, else KSM kube_node_labels (label allowlist)."""
    watched = (watch or {}).get("metadata", {}).get("labels", {})
    published = {}
    for sample in rows:
        if sample["metric"].get("__name__") == "kube_node_labels" and number(sample) == 1:
            published.update({key: value for key, value in sample["metric"].items() if key.startswith("label_") and value})
    result = {}
    for key in NODE_GPU_LABELS:
        value = watched.get(key) or published.get("label_" + re.sub(r"[^a-zA-Z0-9_]", "_", key))
        if value:
            result[key] = value
    return result


def is_gpu_resource(resource: str) -> bool:
    return resource.startswith(("nvidia.com/", "nvidia_com_", "amd.com/", "amd_com_"))


# Host fingerprint and patch levels of a node shared with other tenants; cluster-wide (admin) reads keep them.
TENANT_HIDDEN_NODE_FIELDS = ("os_image", "kernel_version", "container_runtime_version", "kubelet_version", "system_uuid")


def node_records(service: GPUService, snapshot: Snapshot) -> list[dict]:
    metadata = defaultdict(list)
    names = set()
    for sample in snapshot.rows("ksm"):
        labels = sample["metric"]
        name = labels.get("node", labels.get("nodename"))
        if name:
            metadata[name].append(sample)
            names.add(name)
    watched = {node["metadata"]["name"]: node for node in snapshot.nodes}
    names.update(watched)
    devices = defaultdict(list)
    for gpu in service.inventory(snapshot):
        if gpu["node_name"]:
            devices[gpu["node_name"]].append(gpu)
            names.add(gpu["node_name"])
    if service.nodes.available and service.nodes.synced:
        names = set(watched)
    output = []
    for name in sorted(names):
        rows = metadata[name]
        watch = watched.get(name)
        status = watch.get("status", {}) if watch else {}
        node_info = status.get("nodeInfo", {})
        infos = [r["metric"] for r in rows if r["metric"].get("__name__") == "kube_node_info" and number(r) == 1]
        uname = [r["metric"] for r in rows if r["metric"].get("__name__") == "node_uname_info" and number(r) == 1]
        reasons = set()
        def info(key, watch_key=None):
            if node_info.get(watch_key or key):
                return node_info[watch_key or key]
            values = {row[key] for row in infos if row.get(key)}
            if len(values) > 1:
                reasons.add("DUPLICATE_SAMPLE_CONFLICT")
            return unique(values)
        resources = {}
        for metric_name, field in (("kube_node_status_allocatable", "allocatable"), ("kube_node_status_capacity", "capacity")):
            candidates = defaultdict(set)
            for sample in rows:
                labels = sample["metric"]
                if labels.get("__name__") == metric_name and labels.get("resource"):
                    candidates[labels["resource"]].add(number(sample))
            resources[field] = {resource: unique(values) for resource, values in sorted(candidates.items())}
            if any(len(values) > 1 for values in candidates.values()):
                reasons.add("DUPLICATE_SAMPLE_CONFLICT")
            if watch and field in status:
                resources[field] = {resource: quantity(value) for resource, value in status[field].items()}
                if any(value is None for value in resources[field].values()):
                    reasons.add("INVALID_SAMPLE")
        conditions = []
        if watch:
            conditions = [{"type": c["type"], "status": c["status"], "reason": c.get("reason"), "last_transition_time": c.get("lastTransitionTime")} for c in status.get("conditions", [])]
        else:
            candidates = defaultdict(set)
            for sample in rows:
                labels = sample["metric"]
                if labels.get("__name__") == "kube_node_status_condition" and number(sample) == 1 and labels.get("status") in {"true", "false", "unknown"} and labels.get("condition"):
                    candidates[labels["condition"]].add(labels["status"].capitalize())
            for condition, values in sorted(candidates.items()):
                value = unique(values)
                if value is None:
                    reasons.add("DUPLICATE_SAMPLE_CONFLICT")
                conditions.append({"type": condition, "status": value, "reason": None, "last_transition_time": None})
        physical = [gpu for gpu in devices[name] if gpu["gpu_uuid"]]
        gpu_resources = {key: value for key, value in resources["allocatable"].items() if is_gpu_resource(key)}
        watched_gpu = {key: quantity(value) for key, value in status.get("allocatable", {}).items() if is_gpu_resource(key)}
        has_gpu = bool(physical) or any(value is not None and value > 0 for value in gpu_resources.values()) or any(value is not None and value > 0 for value in watched_gpu.values())
        gpu_count = len(physical) if physical else (0 if not has_gpu and (infos or watch) else None)
        profiles = sorted({gpu["capability_profile"] for gpu in devices[name]})
        override = settings.NODE_CAPABILITY_PROFILES.get(name) or (watch or {}).get("metadata", {}).get("labels", {}).get(settings.KUBE_CAPABILITY_LABEL)
        profile = override or (profiles[0] if len(profiles) == 1 else "unmeasured")
        if profile not in settings.CAPABILITY_PROFILES:
            profile = "unmeasured"
        vendors = {gpu["gpu_vendor"] for gpu in devices[name]}
        for resource in {*gpu_resources, *watched_gpu}:
            if resource.startswith(("nvidia", "amd")):
                vendors.add(resource.split(".")[0].split("_")[0])
        unschedulable = unique(number(r) for r in rows if r["metric"].get("__name__") == "kube_node_spec_unschedulable")
        if watch:
            unschedulable = watch.get("spec", {}).get("unschedulable", False)
        elif unschedulable in (0, 1):
            unschedulable = bool(unschedulable)
        else:
            unschedulable = None
        uid = watch["metadata"]["uid"] if watch else None
        fields = {
            "node_uid": uid, "os_image": info("os_image", "osImage"), "kernel_version": info("kernel_version", "kernelVersion"),
            "container_runtime_version": info("container_runtime_version", "containerRuntimeVersion"),
            "kubelet_version": info("kubelet_version", "kubeletVersion"), "system_uuid": info("system_uuid", "systemUUID"),
            "architecture": node_info.get("architecture") or unique(r.get("machine") for r in uname if r.get("machine")),
        }
        hidden = TENANT_HIDDEN_NODE_FIELDS if service.tenant_scoped else ()
        fields.update(dict.fromkeys(hidden))
        record = {
            "cluster_uid": cluster_uid(), "node_name": name, **fields, "conditions": conditions,
            "unschedulable": unschedulable, **resources, "has_gpu": has_gpu, "gpu_count": gpu_count,
            "gpu_instance_count": sum(len(gpu["gpu_instance_ids"]) for gpu in physical),
            "gpu_resources": gpu_resources, "gpu_vendors": sorted(vendors), "capability_profile": profile,
            "capability_profiles": sorted(set(profiles) | ({override} if override else set())),
            "driver_versions": {"nvidia": sorted({gpu["driver_version"] for gpu in physical if gpu["driver_version"]})},
            "gpu_labels": gpu_labels(rows, watch),
            "identity_source": "kubernetes_uid" if uid else "ksm_node_name", "identity_status": "EXACT" if uid else "DERIVED",
            "source": "kubernetes" if watch else "kube-state-metrics", "as_of": iso(snapshot.observed_at),
            "observed_at": iso(snapshot.observed_at),
            "source_freshness": {"observed_at": iso(min((r["value"][0] for r in rows), default=snapshot.observed_at)), "stale": snapshot.stale},
            "field_quality": {key: field_quality(value, "disabled_by_policy" if key in hidden else "not_instrumented" if key == "node_uid" else "not_exposed")
                              for key, value in fields.items()},
            "reason_codes": sorted(reasons),
        }
        record["field_quality"].update(gpu_count=field_quality(gpu_count), conditions=field_quality(conditions if conditions else None), allocatable=field_quality(resources["allocatable"] or None), capacity=field_quality(resources["capacity"] or None))
        output.append(record)
    return output


def find_node(rows: list[dict], name: str, snapshot: Snapshot) -> dict:
    for row in rows:
        if row["node_name"] == name:
            return row
    if "SOURCE_UNAVAILABLE" in snapshot.reasons:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "node inventory is incomplete", {"backend": "inventory"})
    raise ApiError(404, "NODE_NOT_FOUND", "node not found")


def cluster_record(service: GPUService, snapshot: Snapshot, nodes: list[dict]) -> dict:
    inventory = service.inventory(snapshot)
    physical = [gpu for gpu in inventory if gpu["gpu_uuid"]]
    def version(metric, key, job=None):
        values = [r["metric"][key] for r in snapshot.rows("ksm") if r["metric"].get("__name__") == metric and r["metric"].get(key) and number(r) == 1 and (job is None or r["metric"].get("job") == job)]
        return unique(values)
    versions = {"kubernetes_version": version("kubernetes_build_info", "git_version", "apiserver"), "gpu_operator_version": version("gpu_operator_build_info", "version"), "dcgm_exporter_version": version("dcgm_exporter_build_info", "version")}
    has_node_inventory = any(r["metric"].get("__name__") == "kube_node_info" for r in snapshot.rows("ksm")) or (service.nodes.available and service.nodes.synced)
    node_count = len(nodes) if has_node_inventory else None
    gpu_count = len(physical) if physical else None
    return {"cluster_uid": cluster_uid(), "cluster_name": settings.CLUSTER_NAME or cluster_uid(), "aliases": list(settings.CLUSTER_ALIASES),
            "node_count": node_count, "gpu_node_count": sum(row["has_gpu"] for row in nodes) if node_count is not None else None,
            "gpu_count": gpu_count, "passthrough_resources": [{"node_name": g["node_name"], "resource_name": g["resource_name"], "count": g["resource_count"]} for g in inventory if g["gpu_uuid"] is None],
            "capability_profiles": sorted({g["capability_profile"] for g in inventory}), **versions,
            "kubelet_versions": sorted({row["kubelet_version"] for row in nodes if row["kubelet_version"]}),
            "driver_versions": sorted({g["driver_version"] for g in physical if g["driver_version"]}),
            "last_inventory_at": iso(snapshot.observed_at), "source": "bff_inventory",
            "field_quality": {**{key: field_quality(value) for key, value in versions.items()}, "node_count": field_quality(node_count), "gpu_count": field_quality(gpu_count)}}


def quality(snapshot: Snapshot, rows: list[dict]) -> tuple[str, list[str]]:
    reasons = set(snapshot.reasons)
    for row in rows:
        reasons.update(row.get("reason_codes", []))
        if any(value["availability"] != "available" for value in row.get("field_quality", {}).values()):
            reasons.add("NOT_INSTRUMENTED")
    return ("stale" if snapshot.stale else "partial" if reasons else "available"), sorted(reasons)

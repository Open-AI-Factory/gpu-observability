"""Combine current inventory membership with measured GPU geometry; never infer links."""

import time

from app import settings
from app.adapters.topology import TopologySnapshot
from app.services.gpus import GPUService, Snapshot, absent, cluster_uid
from app.services.infrastructure import field_quality, node_records


def topology_graph(service: GPUService, live: Snapshot, measured: TopologySnapshot | None, digest: str | None) -> tuple[dict, str, list[str]]:
    hosts = node_records(service, live)
    inventory = service.inventory(live)
    host_names = {host["node_name"] for host in hosts}
    inventory = [gpu for gpu in inventory if gpu["node_name"] is None or gpu["node_name"] in host_names]
    geometry = {gpu.gpu_uuid: gpu for gpu in measured.gpus} if measured else {}
    current = {gpu["gpu_uuid"]: gpu for gpu in inventory if gpu["gpu_uuid"]}
    if service.tenant_scoped:
        geometry = {key: value for key, value in geometry.items() if key in current}
    matched = {key for key, gpu in geometry.items() if key in current and gpu.node_name == current[key]["node_name"]}
    reasons = set(live.reasons)
    if measured is None:
        reasons.add("TOPOLOGY_NOT_INSTRUMENTED")
    if geometry.keys() - matched:
        reasons.add("TOPOLOGY_INVENTORY_MISMATCH")
    if current.keys() - matched:
        reasons.add("TOPOLOGY_PARTIAL_COVERAGE")
    vertices = [{"id": "node:" + host["node_name"], "kind": "node", "node_name": host["node_name"], "node_uid": host["node_uid"], "capability_profile": host["capability_profile"], "parent_id": None, "field_quality": {"node_uid": host["field_quality"]["node_uid"]}} for host in hosts]
    for gpu in inventory:
        key = gpu["gpu_uuid"]
        parent = "node:" + gpu["node_name"] if gpu["node_name"] else None
        if key is None:
            vertices.append({"id": f'resource:{gpu["node_name"]}:{gpu["resource_name"]}', "kind": "extended_resource", "node_name": gpu["node_name"], "parent_id": parent, "gpu_uuid": None, "resource_name": gpu["resource_name"], "resource_count": gpu["resource_count"], "capability_profile": gpu["capability_profile"], "geometry": absent()})
            continue
        shape = geometry[key] if key in matched else None
        attributes = {"pci_bus_id": shape.pci_bus_id if shape else gpu["pci_bus_id"], "cpu_affinity": shape.cpu_affinity if shape else None, "numa_domain": shape.numa_domain if shape else None, "gpu_numa_id": shape.gpu_numa_id if shape else None}
        children = [f"{key}/gi/{child}" for child in gpu["gpu_instance_ids"]]
        vertices.append({"id": key, "kind": "gpu", "parent_id": parent, "node_name": gpu["node_name"], "gpu_uuid": key, "gpu_index": shape.gpu_index if shape else gpu["gpu_index"], "gpu_model": gpu["gpu_model"], "capability_profile": gpu["capability_profile"], "mig_children": children, **attributes, "field_quality": {key: field_quality(value, "unmeasured") for key, value in attributes.items()}})
        for child, child_id in zip(gpu["gpu_instance_ids"], children):
            vertices.append({"id": child_id, "kind": "gpu_instance", "parent_id": key, "node_name": gpu["node_name"], "gpu_uuid": key, "gpu_instance_id": child, "capability_profile": gpu["capability_profile"], "generation": None})
    edges = []
    for edge in measured.edges if measured else []:
        if edge.source in matched and edge.target in matched:
            edges.append({**edge.model_dump(), "source_type": "nvidia-smi", "availability": "available", "bandwidth_bytes_per_second": None, "field_quality": {"bandwidth_bytes_per_second": field_quality(None, "unmeasured")}})
    vertices.sort(key=lambda vertex: vertex["id"])
    edges.sort(key=lambda edge: (edge["source"], edge["target"]))
    coverage = {name: absent("unmeasured") for name in ("nic", "rack", "pci_tree", "link_bandwidth")}
    coverage["nvlink"] = field_quality(True if any(edge["link_type"] == "NVLink" for edge in edges) else None, "unmeasured")
    coverage["gpu_links"] = field_quality(True if measured else None, "not_instrumented")
    if measured and len(matched) != len(current):
        coverage["gpu_links"] = {"availability": "degraded", "missing_reason": None}
    # Missing dimensions stay explicit even when a valid empty edge set was measured on a one-GPU host.
    reasons.add("TOPOLOGY_PARTIAL_COVERAGE")
    stale = live.stale or bool(measured and time.time() - measured.captured_at.timestamp() > settings.TOPOLOGY_MAX_AGE_SECONDS)
    if stale:
        reasons.add("TOPOLOGY_STALE")
    data = {"record_type": "TopologyGraph", "schema_version": "gpuorc.topology.v1", "cluster_uid": cluster_uid(),
            "version": measured.version if measured else None, "captured_at": measured.captured_at.isoformat() if measured else None,
            "evidence_digest": digest, "nodes": vertices, "edges": edges, "coverage": coverage}
    return data, "stale" if stale else "partial", sorted(reasons)

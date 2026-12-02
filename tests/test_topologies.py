import json
from datetime import datetime, timedelta, timezone

import pytest

from app import settings
from tests.test_clusters import infrastructure_api
from tests.test_gpus import gpu_api
from tests.test_smoke import bearer, login


@pytest.fixture
def topology_api(infrastructure_api, monkeypatch, tmp_path):
    client, headers, control, service = infrastructure_api
    for sample in control["dcgm"]:
        if sample["metric"]["UUID"] == "GPU-b":
            sample["metric"]["Hostname"] = "node-a"
    data = {"schema_version": "gpuorc.topology.v1", "cluster_uid": "cluster-test", "version": "snapshot-v1", "captured_at": datetime.now(timezone.utc).isoformat(),
            "gpus": [{"gpu_uuid": "GPU-a", "node_name": "node-a", "gpu_index": 0, "pci_bus_id": "00000000:18:00.0", "cpu_affinity": "0-23,48-71", "numa_domain": 0, "gpu_numa_id": None},
                     {"gpu_uuid": "GPU-b", "node_name": "node-a", "gpu_index": 1, "pci_bus_id": "00000000:AF:00.0", "cpu_affinity": "24-47,72-95", "numa_domain": 1, "gpu_numa_id": None}],
            "edges": [{"source": "GPU-a", "target": "GPU-b", "link_type": "SYS"}]}
    path = tmp_path / "topology.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    monkeypatch.setattr(settings, "TOPOLOGY_SNAPSHOT_PATH", str(path))
    return client, headers, control, service, path, data


def test_topology_measured_edges_numa_and_parent_integrity(topology_api):
    client, headers, _, _, _, _ = topology_api
    r = client.get("/api/v1/clusters/test/topology?version=snapshot-v1", headers=headers)
    assert r.status_code == 200, r.text
    data = r.json()["data"]
    assert len(data["edges"]) == 1 and data["edges"][0]["link_type"] == "SYS"
    assert data["edges"][0]["bandwidth_bytes_per_second"] is None
    nodes = {node["id"]: node for node in data["nodes"]}
    assert nodes["GPU-a"]["numa_domain"] == 0 and nodes["GPU-b"]["numa_domain"] == 1
    assert nodes["GPU-a"]["gpu_numa_id"] is None
    assert all(node.get("parent_id") is None or node["parent_id"] in nodes for node in nodes.values())
    assert len(nodes["GPU-b"]["mig_children"]) == 2
    assert data["coverage"]["nvlink"]["missing_reason"] == "unmeasured"


def test_topology_etag_version_and_authorization(topology_api):
    client, headers, control, _, _, _ = topology_api
    assert client.get("/api/v1/clusters/wrong/topology", headers=headers).status_code == 404
    assert client.get("/api/v1/clusters/test/topology?version=../../secret", headers=headers).status_code == 404
    assert control["calls"] == []
    r = client.get("/api/v1/clusters/test/topology", headers=headers)
    etag = r.headers["ETag"]
    assert 0 <= int(r.headers["Cache-Control"].split("max-age=")[1]) <= settings.GPU_CACHE_SECONDS
    assert client.get("/api/v1/clusters/test/topology", headers={**headers, "If-None-Match": etag}).status_code == 304
    assert client.get("/api/v1/clusters/test/topology", headers={"If-None-Match": etag}).status_code == 401
    assert client.get("/api/v1/clusters/test/topology", headers={**bearer(login("viewer", "viewer")), "If-None-Match": etag}).status_code == 403


@pytest.mark.parametrize("change", ["cluster", "duplicate", "dangling", "reverse_duplicate", "future", "malformed"])
def test_invalid_snapshot_is_rejected_without_exposing_path(topology_api, change):
    client, headers, control, _, path, data = topology_api
    if change == "cluster": data["cluster_uid"] = "other"
    if change == "duplicate": data["gpus"].append(data["gpus"][0])
    if change == "dangling": data["edges"][0]["target"] = "GPU-unknown"
    if change == "reverse_duplicate": data["edges"].append({"source": "GPU-b", "target": "GPU-a", "link_type": "SYS"})
    if change == "future": data["captured_at"] = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    path.write_text("{" if change == "malformed" else json.dumps(data), encoding="utf-8")
    r = client.get("/api/v1/clusters/test/topology", headers=headers)
    assert r.status_code == 503 and str(path) not in r.text
    assert control["calls"] == []


def test_snapshot_missing_stale_and_live_mismatch(topology_api, monkeypatch):
    client, headers, control, service, path, data = topology_api
    monkeypatch.setattr(settings, "TOPOLOGY_SNAPSHOT_PATH", "")
    r = client.get("/api/v1/clusters/test/topology", headers=headers)
    assert r.status_code == 200 and r.json()["data"]["edges"] == []
    assert "TOPOLOGY_NOT_INSTRUMENTED" in r.json()["quality"]["reason_codes"]
    monkeypatch.setattr(settings, "TOPOLOGY_SNAPSHOT_PATH", str(path))
    data["captured_at"] = (datetime.now(timezone.utc) - timedelta(days=2)).isoformat()
    path.write_text(json.dumps(data), encoding="utf-8")
    r = client.get("/api/v1/clusters/test/topology", headers=headers)
    assert r.json()["quality"]["status"] == "stale"
    assert r.headers["Cache-Control"] == "private, max-age=0"
    control["dcgm"][:] = [sample for sample in control["dcgm"] if sample["metric"]["UUID"] != "GPU-b"]
    service.cached = None
    r = client.get("/api/v1/clusters/test/topology", headers=headers)
    assert r.json()["data"]["edges"] == []
    assert "TOPOLOGY_INVENTORY_MISMATCH" in r.json()["quality"]["reason_codes"]


def test_topology_cache_respects_snapshot_expiry(topology_api):
    client, headers, _, _, path, data = topology_api
    data["captured_at"] = (datetime.now(timezone.utc) - timedelta(seconds=settings.TOPOLOGY_MAX_AGE_SECONDS - 2)).isoformat()
    path.write_text(json.dumps(data), encoding="utf-8")
    response = client.get("/api/v1/clusters/test/topology", headers=headers)
    assert 0 <= int(response.headers["Cache-Control"].split("max-age=")[1]) <= 2

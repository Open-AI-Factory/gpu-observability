import pytest

from tests.test_clusters import infrastructure_api
from tests.test_gpus import gpu_api
from tests.test_smoke import bearer, login
from app.services.infrastructure import quantity


def test_nodes_filters_and_detail(infrastructure_api):
    client, headers, _, _ = infrastructure_api
    body = client.get("/api/v1/nodes", headers=headers).json()
    assert body["meta"]["total"] == 4
    assert client.get("/api/v1/nodes?gpu_vendor=nvidia", headers=headers).json()["meta"]["total"] == 3
    assert client.get("/api/v1/nodes?capability_profile=vm_passthrough", headers=headers).json()["data"][0]["node_name"] == "node-vm"
    data = client.get("/api/v1/clusters/test/nodes/node-b", headers=headers).json()["data"]
    assert data["conditions"][0]["status"] == "False" and data["unschedulable"] is True
    assert data["node_uid"] is None and data["identity_status"] == "DERIVED"
    assert data["node_uid"] != data["system_uuid"]
    assert data["os_image"] == "TestOS" and data["driver_versions"]["nvidia"] == ["test-driver"]


def test_node_errors_and_auth_precede_source_calls(infrastructure_api):
    client, headers, control, _ = infrastructure_api
    for path in ("/nodes", "/clusters/test/nodes/node-a", "/clusters/test/nodes/node-a/gpus"):
        response = client.get("/api/v1" + path, headers=bearer(login("viewer", "viewer")))
        assert response.status_code == 403
    assert client.get("/api/v1/clusters/test/nodes/BAD_NAME", headers=headers).status_code == 400
    assert client.get("/api/v1/nodes?cluster_id=wrong", headers=headers).status_code == 404
    assert control["calls"] == []
    assert client.get("/api/v1/clusters/test/nodes/unknown", headers=headers).status_code == 404
    assert client.get("/api/v1/clusters/test/nodes/node-cpu/gpus", headers=headers).json()["data"] == []


def test_kubernetes_uid_and_quantities_win_and_survive_tsdb_failure(infrastructure_api):
    client, headers, control, service = infrastructure_api
    service.nodes.nodes = {"uid-cpu": {"metadata": {"name": "node-cpu", "uid": "uid-cpu"}, "spec": {}, "status": {"nodeInfo": {"systemUUID": "hardware-cpu", "osImage": "WatchedOS"}, "allocatable": {"cpu": "1500m", "memory": "512Mi"}, "capacity": {"cpu": "2", "memory": "1Gi"}, "conditions": [{"type": "Ready", "status": "True"}]}}}
    service.nodes.available = service.nodes.synced = True
    control["fail"] = True
    response = client.get("/api/v1/clusters/test/nodes/node-cpu", headers=headers)
    assert response.status_code == 200
    data = response.json()["data"]
    assert data["node_uid"] == "uid-cpu" and data["identity_status"] == "EXACT"
    assert data["allocatable"] == {"cpu": 1.5, "memory": 536870912}
    assert data["os_image"] == "WatchedOS"


def test_replica_condition_conflict_is_explicit(infrastructure_api):
    client, headers, control, _ = infrastructure_api
    control["ksm_rows"].append({"metric": {"__name__": "kube_node_status_condition", "node": "node-a", "condition": "Ready", "status": "false"}, "value": [control["now"], "1"]})
    response = client.get("/api/v1/clusters/test/nodes/node-a", headers=headers)
    assert response.json()["data"]["conditions"][0]["status"] is None
    assert "DUPLICATE_SAMPLE_CONFLICT" in response.json()["quality"]["reason_codes"]


@pytest.mark.parametrize("raw,expected", [("0", 0), ("1500m", 1.5), ("2Gi", 2147483648), ("3e3", 3000), ("-1", None), ("invalid", None)])
def test_quantity_units(raw, expected):
    assert quantity(raw) == expected

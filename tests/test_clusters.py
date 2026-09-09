import pytest

from app import settings
from tests.test_gpus import gpu_api
from tests.test_smoke import bearer, login


@pytest.fixture
def infrastructure_api(gpu_api, monkeypatch):
    client, headers, control, service = gpu_api
    monkeypatch.setattr(settings, "CLUSTER_NAME", "Test Cluster")
    service.nodes.nodes.clear()
    rows = []
    def add(metric, node, value, **labels):
        rows.append({"metric": {"__name__": metric, "node": node, **labels}, "value": [control["now"], str(value)]})
    for node in ("node-a", "node-b", "node-vm", "node-cpu"):
        add("kube_node_info", node, 1, system_uuid="hardware-" + node, kubelet_version="v1.35.5", os_image="TestOS", kernel_version="test-kernel", container_runtime_version="containerd://test")
        add("kube_node_status_condition", node, 1, condition="Ready", status="false" if node == "node-b" else "true")
        add("kube_node_spec_unschedulable", node, int(node == "node-b"))
        add("kube_node_status_allocatable", node, 0 if node == "node-cpu" else 8, resource="cpu")
        add("kube_node_status_capacity", node, 8, resource="cpu")
        if node != "node-cpu":
            resource = "nvidia_com_gpu_pass" if node == "node-vm" else "nvidia_com_gpu"
            add("kube_node_status_allocatable", node, 2 if node == "node-vm" else 1, resource=resource)
            add("kube_node_status_capacity", node, 4, resource=resource)
    add("kubernetes_build_info", "", 1, job="apiserver", git_version="v1.35.5")
    control["ksm_rows"] = rows
    return client, headers, control, service


def test_cluster_list_detail_alias_and_shared_snapshot(infrastructure_api):
    client, headers, control, _ = infrastructure_api
    body = client.get("/api/v1/clusters", headers=headers).json()
    cluster = body["data"][0]
    assert cluster["cluster_name"] == "Test Cluster" and cluster["cluster_uid"] == "cluster-test"
    assert cluster["node_count"] == 4 and cluster["gpu_count"] == 2 and cluster["gpu_node_count"] == 3
    assert cluster["kubernetes_version"] == "v1.35.5" and cluster["gpu_operator_version"] is None
    assert cluster["passthrough_resources"][0]["count"] == 2  # capacity 4 must not contaminate allocatable
    response = client.get("/api/v1/clusters/test", headers=headers)
    assert response.status_code == 200 and response.json()["data"] == cluster
    assert len(control["calls"]) == 4
    assert client.get("/api/v1/clusters/unknown", headers=headers).status_code == 404


def test_cluster_nodes_default_gpu_filter_and_pagination(infrastructure_api):
    client, headers, _, _ = infrastructure_api
    body = client.get("/api/v1/clusters/test/nodes?limit=2", headers=headers).json()
    assert body["meta"]["total"] == 3 and len(body["data"]) == 2
    assert all(row["has_gpu"] for row in body["data"])
    body = client.get("/api/v1/clusters/test/nodes?gpu_only=false", headers=headers).json()
    assert body["meta"]["total"] == 4
    cpu = next(row for row in body["data"] if row["node_name"] == "node-cpu")
    assert cpu["allocatable"]["cpu"] == 0 and cpu["gpu_count"] == 0
    assert cpu["node_uid"] is None and cpu["system_uuid"] == "hardware-node-cpu"


def test_cluster_cpu_inventory_survives_dcgm_failure(infrastructure_api):
    client, headers, control, _ = infrastructure_api
    control["fail_dcgm"] = True
    response = client.get("/api/v1/clusters/test/nodes?gpu_only=false", headers=headers)
    assert response.status_code == 200 and response.json()["meta"]["total"] == 4
    assert "SOURCE_UNAVAILABLE" in response.json()["quality"]["reason_codes"]


def test_cluster_tenant_gate_precedes_backend(infrastructure_api):
    client, _, control, _ = infrastructure_api
    for path in ("/clusters", "/clusters/test", "/clusters/test/nodes"):
        response = client.get("/api/v1" + path, headers=bearer(login("viewer", "viewer")))
        assert response.status_code == 403 and response.json()["code"] == "TENANT_BINDING_MISSING"
    assert control["calls"] == []

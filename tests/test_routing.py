from fastapi.testclient import TestClient

from app.main import app
from tests.test_smoke import bearer, login

client = TestClient(app)

EXPECTED_API_PATHS = {
    "/api/v1/auth/token", "/api/v1/auth/me", "/api/v1/auth/scopes",
    "/api/v1/clusters", "/api/v1/clusters/{cluster_id}", "/api/v1/clusters/{cluster_id}/gpu-summary", "/api/v1/clusters/{cluster_id}/nodes",
    "/api/v1/clusters/{cluster_id}/topology",
    "/api/v1/nodes", "/api/v1/clusters/{cluster_id}/nodes/{node_name}", "/api/v1/clusters/{cluster_id}/nodes/{node_name}/gpus",
    "/api/v1/gpus", "/api/v1/gpus/anomalies", "/api/v1/gpus/{gpu_uuid}", "/api/v1/gpus/{gpu_uuid}/metrics",
    "/api/v1/gpus/{gpu_uuid}/instances", "/api/v1/gpus/{gpu_uuid}/allocations",
    "/api/v1/workloads", "/api/v1/workloads/{workload_id}", "/api/v1/workloads/{workload_id}/runs",
    "/api/v1/workloads/{workload_id}/status", "/api/v1/workloads/{workload_id}/status-history",
    "/api/v1/workloads/{workload_id}/events", "/api/v1/workloads/{workload_id}/gpu-usage",
    "/api/v1/workloads/{workload_id}/timeline", "/api/v1/workloads/{workload_id}/checkpoint-events",
    "/api/v1/workloads/{workload_id}/scheduling-decisions", "/api/v1/workloads/{workload_id}/diagnosis",
    "/api/v1/workloads/{workload_id}/correlations", "/api/v1/workloads/{workload_id}/behavior-fingerprint",
    "/api/v1/workloads/{workload_id}/network-fingerprint", "/api/v1/workloads/{workload_id}/log-fingerprints",
    "/api/v1/workloads/{workload_id}/ai-runtime",
    "/api/v1/runs/{run_id}",
    "/api/v1/profile-sessions", "/api/v1/profile-sessions/{session_id}", "/api/v1/profile-sessions/{session_id}/metrics", "/api/v1/profile-sessions/{session_id}:stop",
    "/api/v1/diagnosis/{diagnosis_id}",
    "/api/v1/correlation/resolve", "/api/v1/correlation/timeline", "/api/v1/correlation/coverage",
    "/api/v1/correlation/dependencies", "/api/v1/correlation/evidence/{evidence_id}",
    "/api/v1/ai-platforms/capabilities", "/api/v1/observations",
    "/api/v1/training/jobs/{workload_id}/progress", "/api/v1/inference/models/saturation",
    "/api/v1/multicloud/resources", "/api/v1/data-quality",
    "/api/v1/scheduler/profiles:resolve", "/api/v1/scheduler/decisions/{decision_id}",
    "/api/v1/queues/{queue_id}/ledger", "/api/v1/performance-profiles/{profile_id}",
    "/api/v1/events",
    "/api/v1/catalog/metrics", "/api/v1/catalog/capability-profiles", "/api/v1/catalog/reason-codes",
}


def test_openapi_contains_routing_tree():
    paths = set(client.get("/openapi.json").json()["paths"])
    assert EXPECTED_API_PATHS <= paths, EXPECTED_API_PATHS - paths
    assert {"/healthz", "/readyz"} <= paths


def test_literal_segment_wins_over_path_param():
    paths = list(client.get("/openapi.json").json()["paths"])
    assert paths.index("/api/v1/gpus/anomalies") < paths.index("/api/v1/gpus/{gpu_uuid}")


def test_time_range_validation():
    token = login("admin", "admin")
    with TestClient(app) as started:
        r = started.get(
            "/api/v1/gpus/GPU-abc/metrics",
            params={"start": "2026-09-09T02:00:00Z", "end": "2026-09-09T01:00:00Z"},
            headers=bearer(token),
        )
    assert r.status_code == 400
    assert r.json()["code"] == "INVALID_TIME_RANGE"


def test_query_validation_is_400_and_body_validation_is_422():
    admin = login("admin", "admin")
    with TestClient(app) as started:
        r = started.get("/api/v1/gpus", params={"limit": 9999}, headers=bearer(admin))
    assert r.status_code == 400
    assert r.json()["code"] == "INVALID_PARAMETER"
    r = client.post("/api/v1/profile-sessions", json={"mode": "detailed", "trigger_source": "x"}, headers=bearer(admin))
    assert r.status_code == 422
    assert r.json()["code"] == "VALIDATION_ERROR"


def test_scheduler_scope():
    viewer = login("viewer", "viewer")
    body = {"request_id": "r1", "workload_signature": {}, "candidates": [{"cluster_id": "test", "node_name": "node-a", "resource_name": "nvidia.com/gpu"}]}
    assert client.post("/api/v1/scheduler/profiles:resolve", json=body, headers=bearer(viewer)).status_code == 403
    sched = login("scheduler", "scheduler")
    assert client.post("/api/v1/scheduler/profiles:resolve", json=body, headers=bearer(sched)).status_code == 501

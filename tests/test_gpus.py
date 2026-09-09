import time
import asyncio
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi.testclient import TestClient

from app import settings
from app.adapters.catalog import load_catalog
from app.adapters.kube import NodeCache
from app.adapters.tsdb import TSDB
from app.main import app
from app.services.gpus import GPUService
from app.services.metrics import normalize
from tests.test_smoke import bearer, login


@pytest.fixture
def gpu_api(monkeypatch):
    monkeypatch.setattr(settings, "CLUSTER_UID", "cluster-test")
    monkeypatch.setattr(settings, "CLUSTER_ALIASES", ("test",))
    monkeypatch.setattr(settings, "PASSTHROUGH_RESOURCES", ("nvidia.com/gpu-pass",))
    monkeypatch.setattr(settings, "KUBE_API_URL", "")
    monkeypatch.setattr(settings, "PROMETHEUS_CLUSTER_ID", "")
    now = time.time()
    control = {"fail": False, "calls": [], "now": now}
    records = [
        ("DCGM_FI_DEV_GPU_UTIL", "GPU-a", "node-a", "0", {}),
        ("DCGM_FI_DEV_POWER_USAGE", "GPU-a", "node-a", "60", {}),
        ("DCGM_FI_DEV_FB_FREE", "GPU-a", "node-a", "100", {}),
        ("DCGM_FI_DEV_FB_USED", "GPU-a", "node-a", "20", {}),
        ("DCGM_FI_DEV_FB_RESERVED", "GPU-a", "node-a", "4", {}),
        ("DCGM_FI_DEV_POWER_USAGE", "GPU-b", "node-b", "80", {"GPU_I_ID": "1", "GPU_I_UUID": "MIG-one"}),
        ("DCGM_FI_DEV_POWER_USAGE", "GPU-b", "node-b", "80", {"GPU_I_ID": "2", "GPU_I_UUID": "MIG-two"}),
        ("DCGM_FI_DEV_FB_USED", "GPU-b", "node-b", "10", {"GPU_I_ID": "1", "GPU_I_UUID": "MIG-one"}),
        ("DCGM_FI_DEV_FB_USED", "GPU-b", "node-b", "20", {"GPU_I_ID": "2", "GPU_I_UUID": "MIG-two"}),
    ]
    dcgm = [{"metric": {"__name__": name, "metric_name": name, "UUID": gpu, "Hostname": node, "modelName": "TestGPU", "DCGM_FI_DRIVER_VERSION": "test-driver", "pci_bus_id": "test-bus", "exported_pod": "do-not-expose", **labels}, "value": [now, value]} for name, gpu, node, value, labels in records]
    control["dcgm"] = dcgm

    def respond(request):
        control["calls"].append(request)
        if control["fail"]:
            return httpx.Response(503, json={"error": "private"})
        if request.url.path.endswith("/alerts"):
            return httpx.Response(200, json={"status": "success", "data": {"alerts": control.get("alerts", [
                {"labels": {"alertname": "GPUHot", "UUID": "GPU-a", "Hostname": "node-a", "severity": "critical"}, "activeAt": "2026-09-09T00:30:00Z", "state": "firing"},
                {"labels": {"alertname": "HardwareJournalCollectorUnavailable", "severity": "warning"}, "activeAt": "2026-09-09T00:40:00Z", "state": "firing"},
                {"labels": {"alertname": "UnrelatedAppFailure"}, "activeAt": "2026-09-09T00:40:00Z", "state": "firing"},
            ])}})
        expression = request.url.params.get("query", "")
        if control.get("fail_dcgm") and "DCGM_FI_" in expression:
            return httpx.Response(503, json={"error": "unavailable"})
        if "kube_node_status_allocatable" in expression:
            result = control.get("ksm_rows", [{"metric": {"__name__": "kube_node_status_allocatable", "node": "node-vm", "resource": "nvidia_com_gpu_pass", "replica": r}, "value": [now, "2"]} for r in ("1", "2")])
        elif expression.startswith("label_replace(timestamp({"):
            result = [{"metric": {k: v for k, v in row["metric"].items() if k != "__name__"}, "value": [now, str(now - control.get("sample_age", 0))]} for row in dcgm]
        else:
            result = dcgm
        if request.url.path.endswith("/query_range"):
            start = float(request.url.params["start"])
            result = [{"metric": row["metric"], "values": [[start, str(start - control.get("sample_age", 0)) if expression.startswith("label_replace(timestamp({") else row["value"][1]]]} for row in result]
        kind = "matrix" if request.url.path.endswith("/query_range") else "vector"
        return httpx.Response(200, json={"status": "success", "data": {"resultType": kind, "result": result}})

    with TestClient(app) as client:
        transport = httpx.AsyncClient(base_url="https://tsdb.example/", transport=httpx.MockTransport(respond))
        nodes = NodeCache(None)
        nodes.nodes = {"uid-b": {"metadata": {"uid": "uid-b", "name": "node-b", "labels": {settings.KUBE_CAPABILITY_LABEL: "mig_dcp_off"}}}}
        service = GPUService(TSDB(transport), nodes)
        app.state.gpus = service
        yield client, bearer(login("admin", "admin")), control, service
        client.portal.call(transport.aclose)


def test_inventory_deduplicates_resources_and_paginates(gpu_api):
    client, auth, control, _ = gpu_api
    r = client.get("/api/v1/gpus?limit=2&page=1", headers=auth)
    assert r.status_code == 200
    body = r.json()
    assert body["meta"]["total"] == 3 and len(body["data"]) == 2
    assert body["data"][0]["memory_total_bytes"] == 124 * 1048576
    assert body["data"][1]["capability_profile"] == "mig_dcp_off"
    assert body["data"][1]["memory_total_bytes"] is None
    vm = client.get("/api/v1/gpus?allocation_mode=passthrough", headers=auth).json()["data"][0]
    assert vm["gpu_uuid"] is None and vm["resource_count"] == 2
    assert vm["allocation"]["missing_reason"] == "not_instrumented"
    assert "do-not-expose" not in r.text
    assert len(control["calls"]) == 4  # repeated reads share one source snapshot


def test_node_filter_unknown_allocation_and_missing_gpu(gpu_api):
    client, auth, _, _ = gpu_api
    rows = client.get("/api/v1/clusters/test/nodes/node-a/gpus", headers=auth).json()["data"]
    assert [row["gpu_uuid"] for row in rows] == ["GPU-a"]
    assert client.get("/api/v1/clusters/test/nodes/unknown/gpus", headers=auth).status_code == 404
    assert client.get("/api/v1/gpus/GPU-unknown", headers=auth).status_code == 404
    assert client.get("/api/v1/gpus?allocated=false", headers=auth).json()["data"] == []


def test_detail_zero_missing_mig_scope_and_dedup(gpu_api):
    client, auth, _, _ = gpu_api
    data = client.get("/api/v1/gpus/GPU-a", headers=auth).json()["data"]
    metrics = {row["standard_name"]: row for row in data["metrics"]}
    assert metrics["gpu_utilization_ratio"]["value"] == 0
    assert metrics["gpu_utilization_ratio"]["availability"] == "available"
    mig = client.get("/api/v1/gpus/GPU-b", headers=auth).json()["data"]
    power = [r for r in mig["metrics"] if r["standard_name"] == "gpu_power_watts"]
    assert len(power) == 1 and power[0]["value"] == 80 and power[0]["entity_scope"] == "physical_gpu"
    missing = next(r for r in mig["metrics"] if r["standard_name"] == "gpu_tensor_pipe_active_ratio")
    assert missing["value"] is None and missing["missing_reason"] == "disabled_by_policy"
    child = client.get("/api/v1/gpus/MIG-one", headers=auth).json()["data"]
    assert child["gpu_uuid"] == "GPU-b" and child["entity_scope"] == "gpu_instance"
    assert all(r["labels"]["gpu_instance_id"] == "1" for r in child["metrics"])


def test_tenant_gate_precedes_sources(gpu_api):
    client, _, control, _ = gpu_api
    r = client.get("/api/v1/gpus", headers=bearer(login("viewer", "viewer")))
    assert r.status_code == 403 and r.json()["code"] == "TENANT_BINDING_MISSING"
    assert control["calls"] == []


def test_stale_cache_and_complete_failure(gpu_api):
    client, auth, control, service = gpu_api
    assert client.get("/api/v1/gpus", headers=auth).status_code == 200
    service.cached.observed_at -= settings.GPU_CACHE_SECONDS + 1
    control["fail"] = True
    r = client.get("/api/v1/gpus", headers=auth)
    assert r.status_code == 200 and r.json()["quality"]["status"] == "stale"
    service.cached = None
    service.saved.clear()
    assert client.get("/api/v1/gpus", headers=auth).status_code == 503


def test_duplicate_physical_conflict_and_blank_are_not_values():
    metric = next(m for m in load_catalog() if m.standard_name == "gpu_power_watts")
    def row(value, child):
        return {"metric": {"metric_name": "DCGM_FI_DEV_POWER_USAGE", "UUID": "GPU-a", "GPU_I_ID": child}, "value": [100, value]}
    output = normalize([row("70", "1"), row("80", "2")], [], [metric], "GPU-a", "mig_dcp_off")
    assert output[0]["value"] is None and "DUPLICATE_SAMPLE_CONFLICT" in output[0]["reason_codes"]
    assert normalize([row("140737488355328", "1")], [], [metric], "GPU-a", "full_gpu")[0]["value"] is None


def test_summary_keeps_physical_mig_and_resources_separate(gpu_api):
    client, auth, control, _ = gpu_api
    assert client.get("/api/v1/clusters/wrong/gpu-summary", headers=auth).status_code == 404
    assert control["calls"] == []
    r = client.get("/api/v1/clusters/test/gpu-summary", headers=auth)
    assert r.status_code == 200
    data = r.json()["data"]
    assert data["cluster_uid"] == "cluster-test"
    assert data["inventory_counts"] == {"physical_gpu": 2, "gpu_instance": 2, "passthrough_resource": 2}
    assert data["total_gpus"] == 2 and data["faulted_gpus"] == 1
    assert data["avg_utilization_ratio"] == 0 and data["utilization_sampled_gpus"] == 1
    assert data["allocated_gpus"] is None and data["available_gpus"] is None


def test_metrics_range_clamp_mapping_and_raw_label_privacy(gpu_api):
    client, auth, control, _ = gpu_api
    params = {"start": datetime.fromtimestamp(control["now"] - 120, timezone.utc).isoformat(), "end": datetime.fromtimestamp(control["now"], timezone.utc).isoformat(), "step": 5, "standard_name": "gpu_utilization_ratio", "include_native": "false"}
    r = client.get("/api/v1/gpus/GPU-a/metrics", params=params, headers=auth)
    assert r.status_code == 200, r.text
    body = r.json()
    row = body["data"][0]
    assert row["points"][0][1] == 0 and row["step"] == 30
    assert row["availability"] == "available"
    assert row["source_timestamps"][0][1] == row["points"][0][0]
    assert row["timestamp_semantics"] == "evaluation_time"
    assert "metric_name" not in row and "do-not-expose" not in r.text
    assert "STEP_CLAMPED" in body["quality"]["reason_codes"]
    queries = [req for req in control["calls"] if req.url.path.endswith("query_range")]
    assert len(queries) == 2 and all(req.url.params["step"] == "30" for req in queries)


@pytest.mark.parametrize("params,code", [
    ({"standard_name": "unknown"}, "UNKNOWN_STANDARD_NAME"),
    ({"standard_name": "gpu_power_watts", "aggregation": "rate"}, "INVALID_PARAMETER"),
    ({"standard_name": "gpu_energy_joules_total", "aggregation": "mean"}, "INVALID_PARAMETER"),
    ({"start": "2026-01-01T00:00:00Z", "end": "2026-01-09T00:00:00Z"}, "INVALID_TIME_RANGE"),
    ({"start": "2026-01-01T00:00:00", "end": "2026-01-01T01:00:00Z"}, "INVALID_TIME_RANGE"),
])
def test_metrics_invalid_inputs_do_not_query_sources(gpu_api, params, code):
    client, auth, control, _ = gpu_api
    r = client.get("/api/v1/gpus/GPU-a/metrics", params=params, headers=auth)
    assert r.status_code == 400 and r.json()["code"] == code
    assert control["calls"] == []


def test_rate_uses_prometheus_reset_aware_rate(gpu_api):
    client, auth, control, _ = gpu_api
    r = client.get("/api/v1/gpus/GPU-a/metrics?standard_name=gpu_energy_joules_total&aggregation=rate", headers=auth)
    assert r.status_code == 200
    queries = [req.url.params["query"] for req in control["calls"] if req.url.path.endswith("query_range")]
    assert "rate(" in queries[0] and "[120s]" in queries[0]
    assert r.json()["data"][0]["unit"] == "J/s"


def test_gauge_aggregate_does_not_double_count_repeated_source_samples():
    from app.services.metrics import aggregate
    row = {"metric_type": "gauge", "points": [[100, 2], [115, 2], [130, 4]], "source_timestamps": [[100, 100], [115, 100], [130, 130]]}
    aggregate([row], "mean")
    assert row["value"] == 3


def test_anomalies_literal_route_filters_time_and_keeps_unattributed_alert(gpu_api):
    client, auth, _, _ = gpu_api
    params = {"start": "2026-09-09T00:00:00Z", "end": "2026-09-09T01:00:00Z"}
    r = client.get("/api/v1/gpus/anomalies", params=params, headers=auth)
    assert r.status_code == 200
    body = r.json()
    assert body["meta"]["total"] == 2
    assert body["data"][0]["gpu_uuid"] is None
    assert "HISTORY_NOT_AVAILABLE" in body["quality"]["reason_codes"]
    r = client.get("/api/v1/gpus/anomalies", params={**params, "node_name": "node-a", "severity": "critical"}, headers=auth)
    assert [row["gpu_uuid"] for row in r.json()["data"]] == ["GPU-a"]
    assert len(client.get("/api/v1/gpus/anomalies", params={**params, "start": "2026-09-09T00:50:00Z"}, headers=auth).json()["data"]) == 2
    assert client.get("/api/v1/gpus/anomalies", params={**params, "end": "2026-09-09T00:20:00Z"}, headers=auth).json()["data"] == []


@pytest.mark.parametrize("state", ["firing", "pending"])
def test_long_running_alert_overlaps_default_window_without_extending_stale_source(gpu_api, state):
    client, auth, control, service = gpu_api
    now = datetime.now(timezone.utc)
    control["alerts"] = [{"labels": {"alertname": "GPUHot", "UUID": "GPU-a", "severity": "critical"},
                          "activeAt": (now - timedelta(hours=2)).isoformat(), "state": state}]
    data = client.get("/api/v1/gpus/anomalies", headers=auth).json()["data"]
    assert len(data) == 1 and data[0]["gpu_uuid"] == "GPU-a"
    summary = client.get("/api/v1/clusters/test/gpu-summary", headers=auth).json()["data"]
    assert summary["faulted_gpus"] == (1 if state == "firing" else 0)
    future = {"start": (now + timedelta(seconds=60)).isoformat(), "end": (now + timedelta(seconds=120)).isoformat()}
    assert client.get("/api/v1/gpus/anomalies", params=future, headers=auth).json()["data"] == []
    service.saved["alerts"] = (now.timestamp() - 90, service.saved["alerts"][1])
    service.cached = None
    control["fail"] = True
    params = {"start": (now - timedelta(seconds=60)).isoformat(), "end": now.isoformat()}
    response = client.get("/api/v1/gpus/anomalies", params=params, headers=auth)
    assert response.json()["data"] == [] and response.json()["quality"]["status"] == "stale"


def test_inventory_computed_once_and_detail_does_not_mutate_cache(gpu_api, monkeypatch):
    client, auth, control, service = gpu_api
    calls = []
    original = normalize
    def counted(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr("app.services.gpus.normalize", counted)
    control["ksm_rows"] = [{"metric": {"__name__": "kube_node_status_allocatable", "node": "node-vm",
                                      "resource": "nvidia_com_gpu_pass", "replica": str(count)},
                            "value": [control["now"], str(count)]} for count in (1, 2)]
    snapshot = client.portal.call(service.snapshot)
    before = set(snapshot.reasons)
    assert "DUPLICATE_SAMPLE_CONFLICT" in before
    child = client.get("/api/v1/gpus/MIG-one", headers=auth).json()["data"]
    assert child["entity_scope"] == "gpu_instance"
    parent = client.get("/api/v1/gpus/GPU-b", headers=auth).json()["data"]
    assert parent["entity_scope"] == "physical_gpu" and "gpu_instance_id" not in parent
    client.get("/api/v1/clusters/test", headers=auth)
    assert len(calls) == 2 and snapshot.reasons == before
    assert all("events" not in gpu and "anomalies" not in gpu for gpu in service.inventory(snapshot))


@pytest.mark.parametrize("gpu,params", [
    ("GPU-a", {"start": "2026-09-01T00:00:00Z", "end": "2026-09-08T00:00:00Z"}),
    ("MIG-one", {"standard_name": "gpu_framebuffer_used_bytes", "start": "2026-09-01T00:00:00Z", "end": "2026-09-01T01:00:00Z"}),
])
def test_metrics_known_series_limit_precedes_range_download(gpu_api, monkeypatch, gpu, params):
    client, auth, control, _ = gpu_api
    if gpu == "MIG-one":
        monkeypatch.setattr(settings, "TSDB_MAX_POINTS", 200)  # 121 points × 2 MIG series, before child filtering.
    response = client.get(f"/api/v1/gpus/{gpu}/metrics", params=params, headers=auth)
    assert response.status_code == 429
    assert response.json()["code"] == "SERIES_LIMIT_EXCEEDED"
    assert not any(req.url.path.endswith("query_range") for req in control["calls"])


def test_summary_does_not_turn_empty_dcgm_into_zero_devices(gpu_api):
    client, auth, control, _ = gpu_api
    control["dcgm"].clear()
    data = client.get("/api/v1/clusters/test/gpu-summary", headers=auth).json()["data"]
    assert data["total_gpus"] is None and data["faulted_gpus"] is None
    assert data["field_quality"]["total_gpus"]["availability"] == "absent"
    assert data["inventory_counts"]["passthrough_resource"] == 2


def test_stable_cluster_matcher_is_injected(monkeypatch, gpu_api):
    client, auth, control, _ = gpu_api
    monkeypatch.setattr(settings, "PROMETHEUS_CLUSTER_ID", 'cluster-"alias')
    assert client.get("/api/v1/gpus", headers=auth).status_code == 200
    queries = [req.url.params["query"] for req in control["calls"] if req.url.path.endswith("query")]
    assert all('cluster_id="cluster-\\\"alias"' in query for query in queries)


def test_configured_capability_does_not_require_cluster_mutation(monkeypatch, gpu_api):
    client, auth, _, service = gpu_api
    service.nodes.nodes.clear()
    monkeypatch.setattr(settings, "NODE_CAPABILITY_PROFILES", {"node-b": "mig_dcp_off"})
    data = client.get("/api/v1/gpus/GPU-b", headers=auth).json()["data"]
    assert data["capability_profile"] == "mig_dcp_off"
    missing = next(row for row in data["metrics"] if row["standard_name"] == "gpu_tensor_pipe_active_ratio")
    assert missing["missing_reason"] == "disabled_by_policy"


def test_concurrent_inventory_requests_share_one_refresh(gpu_api):
    client, _, control, service = gpu_api
    async def read():
        return await asyncio.gather(*(service.snapshot() for _ in range(10)))
    results = client.portal.call(read)
    assert all(result is results[0] for result in results)
    assert len(control["calls"]) == 4


def test_prometheus_source_sample_age_is_not_replaced_with_evaluation_time(gpu_api):
    client, auth, control, _ = gpu_api
    control["sample_age"] = 90
    r = client.get("/api/v1/gpus/GPU-a/metrics?standard_name=gpu_utilization_ratio", headers=auth)
    assert r.status_code == 200
    row = r.json()["data"][0]
    assert row["freshness_seconds"] == 90 and row["availability"] == "degraded"
    assert "STALE_SAMPLE" in r.json()["quality"]["reason_codes"]
    assert all("timestamp(label_replace" not in req.url.params.get("query", "") for req in control["calls"])


@pytest.mark.parametrize("bad", [False, True])
def test_review_integer_metadata_validates_source_without_truncation(gpu_api, bad):
    client, auth, control, _ = gpu_api
    for row in control["dcgm"]:
        row["metric"]["gpu"] = "3.5" if bad else "0"
        if bad and row["metric"]["__name__"] == "DCGM_FI_DEV_FB_FREE":
            row["value"][1] = "0.000001"  # 1.048576 bytes must not be truncated to 1.
    body = client.get("/api/v1/gpus/GPU-a", headers=auth).json()
    if bad:
        assert body["data"]["gpu_index"] is None and body["data"]["memory_total_bytes"] is None
        assert "INVALID_SAMPLE" in body["quality"]["reason_codes"]
        assert body["data"]["field_quality"]["memory_total_bytes"]["availability"] == "absent"
    else:
        assert type(body["data"]["gpu_index"]) is int and body["data"]["gpu_index"] == 0
        assert type(body["data"]["memory_total_bytes"]) is int and body["data"]["memory_total_bytes"] == 124 * 1048576


def test_review_mig_echo_requires_unambiguous_parent_and_instance(gpu_api):
    client, auth, control, service = gpu_api
    body = client.get("/api/v1/gpus/MIG-one", headers=auth).json()["data"]
    assert body["gpu_uuid"] == "GPU-b" and body["mig_uuid"] == "MIG-one" and body["gpu_instance_id"] == "1"
    for row in control["dcgm"]:
        if row["metric"].get("GPU_I_UUID") == "MIG-one":
            row["metric"].pop("UUID")
    service.cached = None
    assert client.get("/api/v1/gpus/MIG-one", headers=auth).status_code == 503


@pytest.mark.parametrize("case", ["missing_instance", "ambiguous_parent", "unknown"])
def test_review_mig_incomplete_identity_never_falls_back_to_parent(gpu_api, case):
    client, auth, control, _ = gpu_api
    matches = [row for row in control["dcgm"] if row["metric"].get("GPU_I_UUID") == "MIG-one"]
    if case == "missing_instance":
        for row in matches:
            row["metric"].pop("GPU_I_ID")
    elif case == "ambiguous_parent":
        matches[0]["metric"]["UUID"] = "GPU-a"
    response = client.get("/api/v1/gpus/" + ("MIG-unknown" if case == "unknown" else "MIG-one"), headers=auth)
    assert response.status_code == (404 if case == "unknown" else 503)


@pytest.mark.parametrize("raw", ["-1", "NaN", "Infinity", str(2**63), "0.5"])
def test_review_invalid_index_and_memory_are_null_with_quality(gpu_api, raw):
    client, auth, control, _ = gpu_api
    for row in control["dcgm"]:
        row["metric"]["gpu"] = raw
        if row["metric"]["__name__"] == "DCGM_FI_DEV_FB_FREE":
            row["value"][1] = "0.000001" if raw == "0.5" else raw
    body = client.get("/api/v1/gpus/GPU-a", headers=auth).json()
    assert body["data"]["gpu_index"] is None and body["data"]["memory_total_bytes"] is None
    assert "INVALID_SAMPLE" in body["quality"]["reason_codes"]
    assert body["data"]["field_quality"]["gpu_index"]["missing_reason"] == "unmeasured"

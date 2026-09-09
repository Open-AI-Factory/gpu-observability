import json
import os
import subprocess
import sys

import pytest
from fastapi.testclient import TestClient

from app.main import app
from tests.test_clusters import infrastructure_api
from tests.test_gpus import gpu_api
from tests.test_smoke import bearer, login


def test_scoped_node_paths_and_consistent_collection_defaults(infrastructure_api):
    client, headers, _, _ = infrastructure_api
    assert client.get("/api/v1/clusters/test/nodes/node-a", headers=headers).status_code == 200
    assert client.get("/api/v1/clusters/other/nodes/node-a", headers=headers).status_code == 404
    nodes = client.get("/api/v1/clusters/test/nodes", headers=headers).json()
    assert nodes["meta"]["total"] == 4
    assert nodes["meta"]["page"] == 1 and nodes["meta"]["limit"] == 50
    assert client.get("/api/v1/nodes/node-a", headers=headers).status_code == 404
    resources = client.get("/api/v1/clusters/test/nodes/node-a/gpus?limit=1", headers=headers).json()
    assert resources["meta"]["total"] == 1 and len(resources["data"]) == 1


def test_gpu_list_can_include_metrics_without_detail_requests(gpu_api):
    client, headers, control, _ = gpu_api
    control["sample_age"] = 90
    plain = client.get("/api/v1/gpus", headers=headers).json()["data"]
    assert all("metrics" not in row for row in plain)
    body = client.get("/api/v1/gpus?include=metrics", headers=headers).json()
    rows = body["data"]
    assert rows[0]["metrics"] and rows[-1]["metrics"] == []
    assert len(control["calls"]) == 4
    assert "STALE_SAMPLE" in body["quality"]["reason_codes"]


@pytest.mark.parametrize("path", [
    "/gpus?capability_profile=typo",
    "/gpus/GPU-a/metrics?metric=gpu_power_watts",
    "/gpus/anomalies?step=30",
    "/gpus?cluster_id=test&cluster_id=other",
])
def test_invalid_or_unused_query_is_rejected_before_sources(gpu_api, path):
    client, headers, control, _ = gpu_api
    response = client.get("/api/v1" + path, headers=headers)
    assert response.status_code == 400
    assert response.json()["code"] == "INVALID_PARAMETER"
    assert control["calls"] == []


def test_standard_name_arrays_and_offset_times(gpu_api):
    client, headers, control, _ = gpu_api
    params = [("standard_name", "gpu_power_watts"), ("standard_name", "gpu_utilization_ratio"),
              ("start", "2026-09-09T09:00:00+09:00"), ("end", "2026-09-09T09:01:00+09:00")]
    response = client.get("/api/v1/gpus/GPU-a/metrics", params=params, headers=headers)
    assert response.status_code == 200
    assert {row["standard_name"] for row in response.json()["data"]} == {"gpu_power_watts", "gpu_utilization_ratio"}
    queries = [r for r in control["calls"] if r.url.path.endswith("query_range")]
    assert float(queries[0].url.params["end"]) - float(queries[0].url.params["start"]) == 60


@pytest.mark.parametrize("body", [
    {"workload_id": "w", "run_id": "r", "mode": "detailed", "trigger_source": "user_api"},
    {"workload_id": "w", "mode": "detailed", "trigger_source": "user_api", "expire_seconds": 10},
    {"workload_id": "w", "mode": "detailed", "trigger_source": "user_api", "budget": {"cpu_core": -1}},
])
def test_session_body_rejects_ambiguous_target_and_mistyped_fields(body):
    with TestClient(app) as client:
        response = client.post("/api/v1/profile-sessions", json=body, headers=bearer(login("admin", "admin")))
    assert response.status_code == 422


def test_planned_operations_keep_explicit_http_semantics():
    with TestClient(app) as client:
        headers = bearer(login("admin", "admin"))
        response = client.get("/api/v1/inference/models/saturation", params={"model_name": "org/model:revision"}, headers=headers)
        assert response.status_code == 501
        assert client.post("/api/v1/profile-sessions/ps-test:stop", headers=headers).status_code == 501
        assert client.delete("/api/v1/profile-sessions/ps-test", headers=headers).status_code == 405
        schema = client.get("/openapi.json").json()
    anomaly = schema["paths"]["/api/v1/gpus/anomalies"]["get"]
    assert not {"step", "aggregation"} & {p["name"] for p in anomaly["parameters"]}
    event = schema["paths"]["/api/v1/events"]["get"]
    assert "cursor" in {p["name"] for p in event["parameters"]} and "since" not in {p["name"] for p in event["parameters"]}


def test_openapi_has_typed_live_responses_and_real_error_body():
    with TestClient(app) as client:
        schema = client.get("/openapi.json").json()
    operation = schema["paths"]["/api/v1/gpus"]["get"]
    ref = operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
    data = schema["components"]["schemas"][ref.rsplit("/", 1)[1]]["properties"]["data"]
    assert data["type"] == "array" and "$ref" in data["items"]
    assert operation["x-implementation-status"] == "implemented"
    assert schema["paths"]["/api/v1/events"]["get"]["x-implementation-status"] == "planned"
    assert operation["responses"]["400"]["content"]["application/json"]["schema"]["$ref"].endswith("/ErrorBody")
    ids = [op["operationId"] for path, entry in schema["paths"].items() if path.startswith("/api/v1") for op in entry.values()]
    assert len(ids) == len(set(ids))
    for path in ("/api/v1/catalog/metrics", "/api/v1/catalog/capability-profiles", "/api/v1/catalog/reason-codes", "/api/v1/clusters/{cluster_id}/topology"):
        assert "content" not in schema["paths"][path]["get"]["responses"]["304"]


def test_oidc_startup_exposes_external_flows_and_no_local_login():
    code = """
import json
from fastapi.testclient import TestClient
from app.main import app
with TestClient(app) as client:
    schema = client.get('/openapi.json').json()
    response = client.post('/api/v1/auth/token', data={'username': 'unused', 'password': 'unused'})
    print(json.dumps({'paths': list(schema['paths']), 'schemes': schema['components']['securitySchemes'],
                      'init': app.swagger_ui_init_oauth, 'status': response.status_code, 'error': response.json()['code']}))
"""
    env = {**os.environ, "OBS_AUTH_MODE": "oidc", "OBS_OIDC_ISSUER": "https://issuer.example/realm",
           "OBS_OIDC_TOKEN_URL": "https://issuer.example/token", "OBS_OIDC_AUTHORIZATION_URL": "https://issuer.example/auth",
           "OBS_KUBE_API_URL": ""}
    data = json.loads(subprocess.check_output([sys.executable, "-c", code], env=env, text=True))
    assert "/api/v1/auth/token" not in data["paths"] and data["status"] == 404 and data["error"] == "NOT_FOUND"
    flows = data["schemes"]["OAuth2AuthorizationCodeBearer"]["flows"]
    assert set(flows) == {"authorizationCode", "clientCredentials"}
    assert flows["clientCredentials"]["tokenUrl"] == "https://issuer.example/token"
    assert data["init"]["usePkceWithAuthorizationCodeGrant"] is True and "clientSecret" not in data["init"]


def test_proxy_root_path_keeps_swagger_and_dev_token_urls_consistent(monkeypatch):
    monkeypatch.setattr(app, "openapi_schema", None)
    monkeypatch.setattr(app, "servers", [])
    with TestClient(app, root_path="/obs") as client:
        assert "/obs/openapi.json" in client.get("/docs").text
        schema = client.get("/openapi.json").json()
        response = client.post("/api/v1/auth/token", data={"username": "admin", "password": "admin"})
    assert response.status_code == 200
    assert {"url": "/obs"} in schema["servers"]
    assert schema["components"]["securitySchemes"]["OAuth2PasswordBearer"]["flows"]["password"]["tokenUrl"] == "api/v1/auth/token"


def test_typed_gpu_response_preserves_fields_and_explicit_nulls(gpu_api):
    client, headers, _, service = gpu_api
    response = client.get("/api/v1/gpus?include=metrics", headers=headers).json()["data"]
    original = service.inventory(service.cached)
    def fields(value):
        if isinstance(value, dict):
            return {key: fields(item) for key, item in value.items()}
        if isinstance(value, list):
            return [fields(item) for item in value]
        return None
    assert fields(response) == fields(original)
    assert response[-1]["gpu_uuid"] is None
    assert response[-1]["allocation"]["value"] is None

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
        assert response.status_code == 503  # implemented; cluster identity is not configured in this test
        assert client.post("/api/v1/profile-sessions/ps-test:stop", headers=headers).status_code == 503
        assert client.post("/api/v1/scheduler/profiles:resolve", json={}, headers=headers).status_code in {422, 501}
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
    assert operation["responses"]["400"]["content"]["application/problem+json"]["schema"]["$ref"].endswith("/ErrorBody")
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
    env = {**os.environ, "OBS_AUTH_MODE": "oidc", "OBS_OIDC_ISSUER": "https://issuer.example/realm", "OBS_API_DOCS": "true",
           "OBS_OIDC_TOKEN_URL": "https://issuer.example/token", "OBS_OIDC_AUTHORIZATION_URL": "https://issuer.example/auth",
           "OBS_KUBE_API_URL": ""}
    # The last line is the probe result; audit lines on stdout come first.
    data = json.loads(subprocess.check_output([sys.executable, "-c", code], env=env, text=True).strip().splitlines()[-1])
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


@pytest.mark.parametrize("path,params", [
    ("/workloads/w/timeline", [("signals", "status"), ("signals", "event")]),
    ("/correlation/timeline", [("signals", "metric"), ("signals", "log")]),
    ("/observations", [("dimensions", "gpu_uuid"), ("dimensions", "node_name"), ("group_by", "node_name"), ("group_by", "gpu_uuid")]),
    ("/multicloud/resources", [("include", "allocations"), ("include", "allocations")]),
])
def test_review_repeated_array_queries(path, params):
    with TestClient(app) as client:
        headers = bearer(login("admin", "admin"))
        assert client.get("/api/v1" + path, params=params, headers=headers).status_code == (503 if path.startswith('/workloads/') or path=='/observations' else 501)


@pytest.mark.parametrize("path", [
    "/gpus/GPU-a/instances", "/workloads/w", "/workloads/w/scheduling-decisions",
    "/workloads/w/ai-runtime", "/correlation/resolve", "/multicloud/resources",
])
def test_review_as_of_query_rejects_invalid_or_naive_time(path):
    with TestClient(app) as client:
        headers = bearer(login("admin", "admin"))
        for value in ("not-a-time", "2026-09-09T00:00:00", "1788912000"):
            assert client.get("/api/v1" + path, params={"as_of": value}, headers=headers).status_code == 400
        # Implemented routes reach their missing metadata/telemetry backend; planned skeletons stay 501.
        expected = 503 if path in {'/workloads/w', '/workloads/w/ai-runtime', '/gpus/GPU-a/instances'} else 501
        assert client.get("/api/v1" + path, params={"as_of": "2026-09-09T09:00:00+09:00"}, headers=headers).status_code == expected


def test_review_gpu_id_filter_is_bounded_and_combines_with_existing_filters(gpu_api):
    client, headers, control, _ = gpu_api
    assert client.get("/api/v1/gpus", params=[("gpu_uuid", "GPU-a")] * 65, headers=headers).status_code == 400
    assert client.get("/api/v1/gpus?gpu_uuid=MIG-one", headers=headers).status_code == 400
    assert control["calls"] == []
    params = [("gpu_uuid", "GPU-a"), ("gpu_uuid", "GPU-b"), ("gpu_uuid", "GPU-a"), ("gpu_uuid", "unknown"),
              ("include", "metrics"), ("include", "metrics"), ("node_name", "node-b"), ("limit", "1")]
    body = client.get("/api/v1/gpus", params=params, headers=headers).json()
    assert body["meta"]["total"] == 1 and [row["gpu_uuid"] for row in body["data"]] == ["GPU-b"]
    assert body["data"][0]["metrics"]
    assert len(control["calls"]) == 4
    assert client.get("/api/v1/gpus?gpu_uuid=unknown", headers=headers).json()["data"] == []


def test_review_query_arrays_reject_csv_and_publish_serialization():
    with TestClient(app) as client:
        headers = bearer(login("admin", "admin"))
        for path in ("/observations?dimensions=node_name,gpu_uuid", "/workloads?workload_id=w1,w2", "/gpus?include=metrics,metrics"):
            assert client.get("/api/v1" + path, headers=headers).status_code == 400
        response = client.get("/api/v1/workloads", params=[("workload_id", "w1"), ("workload_id", "w2")], headers=headers)
        assert response.status_code == 503 and response.json()['code'] == 'BACKEND_UNAVAILABLE'
        schema = client.get("/openapi.json").json()
    for path, name in (("/gpus", "include"), ("/gpus", "gpu_uuid"), ("/workloads", "workload_id"), ("/observations", "dimensions")):
        parameter = next(p for p in schema["paths"]["/api/v1" + path]["get"]["parameters"] if p["name"] == name)
        assert parameter["style"] == "form" and parameter["explode"] is True


@pytest.mark.parametrize("status", [400, 401, 403, 404, 405, 422, 429, 501, 503])
def test_review_problem_details_preserve_codes_headers_and_private_instance(gpu_api, status):
    from http import HTTPStatus
    from uuid import UUID
    client, headers, control, _ = gpu_api
    headers = {**headers, "X-GPUORC-Correlation-Id": "caller-id"}
    if status == 400:
        response = client.get("/api/v1/gpus?typo=private-value", headers=headers)
    elif status == 401:
        response = client.get("/api/v1/gpus")
    elif status == 403:
        response = client.get("/api/v1/gpus", headers=bearer(login("viewer", "viewer")))
    elif status == 404:
        response = client.get("/api/v1/not-present?value=private-value", headers=headers)
    elif status == 405:
        response = client.post("/api/v1/catalog/metrics", headers=headers)
    elif status == 422:
        response = client.post("/api/v1/profile-sessions", json={}, headers=headers)
    elif status == 429:
        response = client.get("/api/v1/gpus/GPU-a/metrics?start=2026-09-01T00:00:00Z&end=2026-09-08T00:00:00Z", headers=headers)
    elif status == 501:
        response = client.get("/api/v1/events", headers=headers)
    else:
        control["fail"] = True
        response = client.get("/api/v1/gpus", headers=headers)
    assert response.status_code == status
    assert response.headers["Content-Type"] == "application/problem+json"
    body = response.json()
    assert body["status"] == status and body["title"] == HTTPStatus(status).phrase
    assert body["type"] == "about:blank" and body["detail"] == body["message"]
    assert body["code"] and isinstance(body["details"], dict)
    assert body["correlation_id"] == response.headers["X-GPUORC-Correlation-Id"]
    assert UUID(body["instance"].removeprefix("urn:uuid:")).version == 4
    assert "private-value" not in response.text and "caller-id" not in body["instance"]
    if status in (429, 503):
        assert int(response.headers["Retry-After"]) > 0
    if status == 401:
        assert response.headers["WWW-Authenticate"] == "Bearer"
    if status == 405:
        assert "GET" in response.headers["Allow"]


def test_review_as_of_body_validation_and_utc_normalization():
    from datetime import datetime, timezone
    from pydantic import TypeAdapter
    from app.deps.params import at_time
    from app.schemas.envelope import UTCDateTime
    from app.schemas.scheduler import ProfilesResolveRequest
    body = {"request_id": "req", "workload_signature": {},
            "candidates": [{"cluster_id": "c", "node_name": "n", "resource_name": "gpu"}]}
    with TestClient(app) as client:
        headers = bearer(login("admin", "admin"))
        for value in ("2026-09-09T00:00:00", 1788912000):
            assert client.post("/api/v1/scheduler/profiles:resolve", json={**body, "as_of": value}, headers=headers).status_code == 422
        body["as_of"] = "2026-09-09T09:00:00+09:00"
        assert client.post("/api/v1/scheduler/profiles:resolve", json=body, headers=headers).status_code == 501
    expected = datetime(2026, 9, 9, tzinfo=timezone.utc)
    assert ProfilesResolveRequest.model_validate(body).as_of == expected
    assert at_time(TypeAdapter(UTCDateTime).validate_python(body["as_of"])).utcoffset() == expected.utcoffset()
    assert at_time(None) is None


def test_review_openapi_matches_problem_media_and_integer_metadata():
    schema = app.openapi()
    for path in schema["paths"].values():
        for operation in path.values():
            for status, response in operation["responses"].items():
                if int(status) >= 400:
                    assert set(response["content"]) == {"application/problem+json"}
    for model, field in (("GPURecord", "gpu_index"), ("GPURecord", "memory_total_bytes"), ("TopologyVertex", "gpu_index")):
        variants = schema["components"]["schemas"][model]["properties"][field]["anyOf"]
        assert {part["type"] for part in variants} == {"integer", "null"}
        assert next(part for part in variants if part["type"] == "integer")["format"] == "int64"

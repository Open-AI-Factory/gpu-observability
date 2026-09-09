from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_healthz():
    assert client.get("/healthz").json() == {"status": "ok"}


def test_reason_codes_envelope():
    body = client.get("/api/v1/catalog/reason-codes", headers={"X-GPUORC-Correlation-Id": "t-1"}).json()
    assert body["schema_version"] == "gpuorc.api.v1"
    assert body["meta"]["correlation_id"] == "t-1"
    assert "absent" in body["data"]["availability"]
    assert len(body["data"]["missing_reason"]) == 10

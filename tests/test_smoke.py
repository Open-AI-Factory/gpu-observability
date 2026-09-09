from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def login(username: str, password: str, scopes: str = "") -> str:
    r = client.post("/api/v1/auth/token", data={"username": username, "password": password, "scope": scopes})
    assert r.status_code == 200, r.text
    return r.json()["access_token"]


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_healthz():
    assert client.get("/healthz").json() == {"status": "ok"}


def test_reason_codes_envelope():
    token = login("viewer", "viewer")
    r = client.get("/api/v1/catalog/reason-codes", headers={**bearer(token), "X-GPUORC-Correlation-Id": "t-1"})
    body = r.json()
    assert r.status_code == 200
    assert body["schema_version"] == "gpuorc.api.v1"
    assert body["meta"]["correlation_id"] == "t-1"
    assert r.headers["X-GPUORC-Correlation-Id"] == "t-1"
    assert "absent" in body["data"]["availability"]
    assert len(body["data"]["missing_reason"]) == 10

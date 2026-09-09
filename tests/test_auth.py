from fastapi.testclient import TestClient

from app.main import app
from tests.test_smoke import bearer, login

client = TestClient(app)


def test_no_token_is_401_with_error_body():
    r = client.get("/api/v1/clusters")
    assert r.status_code == 401
    body = r.json()
    assert body["code"] == "UNAUTHENTICATED"
    assert body["correlation_id"] == r.headers["X-GPUORC-Correlation-Id"]


def test_bad_password_is_401():
    r = client.post("/api/v1/auth/token", data={"username": "admin", "password": "wrong"})
    assert r.status_code == 401
    assert r.json()["code"] == "INVALID_CREDENTIALS"


def test_swagger_style_token_request():
    # Swagger UI posts grant_type/client_id along with the credentials
    r = client.post(
        "/api/v1/auth/token",
        data={"grant_type": "password", "username": "viewer", "password": "viewer", "scope": "obs.read", "client_id": ""},
    )
    assert r.status_code == 200
    assert r.json()["token_type"] == "bearer"
    assert client.get("/docs").status_code == 200
    flows = client.get("/openapi.json").json()["components"]["securitySchemes"]["OAuth2PasswordBearer"]["flows"]
    assert flows["password"]["tokenUrl"] == "/api/v1/auth/token"


def test_me_reports_scopes():
    token = login("admin", "admin")
    me = client.get("/api/v1/auth/me", headers=bearer(token)).json()
    assert me["username"] == "admin"
    assert "obs.admin" in me["scopes"]


def test_scope_enforced_on_write_route():
    viewer = login("viewer", "viewer")
    body = {"workload_id": "w1", "mode": "detailed", "trigger_source": "user_api"}
    r = client.post("/api/v1/profile-sessions", json=body, headers=bearer(viewer))
    assert r.status_code == 403
    assert r.json()["code"] == "INSUFFICIENT_SCOPE"

    admin = login("admin", "admin")
    r = client.post("/api/v1/profile-sessions", json=body, headers=bearer(admin))
    assert r.status_code == 501  # authorized, not implemented yet


def test_requested_scope_is_narrowed():
    token = login("admin", "admin", scopes="obs.read")
    me = client.get("/api/v1/auth/me", headers=bearer(token)).json()
    assert me["scopes"] == ["obs.read"]
    # narrowed admin token can no longer write
    r = client.post("/api/v1/profile-sessions", json={"workload_id": "w1", "mode": "detailed", "trigger_source": "x"}, headers=bearer(token))
    assert r.status_code == 403


def test_unknown_scope_is_400_and_ungranted_is_403():
    r = client.post("/api/v1/auth/token", data={"username": "viewer", "password": "viewer", "scope": "obs.nope"})
    assert r.status_code == 400 and r.json()["code"] == "INVALID_SCOPE"
    r = client.post("/api/v1/auth/token", data={"username": "viewer", "password": "viewer", "scope": "obs.admin"})
    assert r.status_code == 403 and r.json()["code"] == "INSUFFICIENT_SCOPE"


def test_tampered_token_is_rejected():
    token = login("viewer", "viewer")
    r = client.get("/api/v1/clusters", headers=bearer(token[:-2] + "xx"))
    assert r.status_code == 401
    assert r.json()["code"] == "INVALID_TOKEN"

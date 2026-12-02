from fastapi.testclient import TestClient
import time

import httpx
import pytest
from joserfc import jwt
from joserfc.jwk import RSAKey

from app import settings
from app.deps import auth

from app.main import app
from tests.test_smoke import bearer, login

client = TestClient(app)


@pytest.mark.parametrize("mode,secret,starts", [
    ("dev", "", False),
    ("dev", "short-dev-secret", False),
    ("dev", "test-only-signing-key-0123456789abcdef", True),
    ("oidc", "", True),
])
def test_dev_mode_refuses_missing_or_short_secret(monkeypatch, mode, secret, starts):
    monkeypatch.setattr(settings, "AUTH_MODE", mode)
    monkeypatch.setattr(settings, "DEV_JWT_SECRET", secret)
    monkeypatch.setattr(settings, "KUBE_API_URL", "")
    if starts:
        with TestClient(app):
            pass
        return
    with pytest.raises(RuntimeError, match="OBS_JWT_SECRET") as error, TestClient(app):
        pass
    assert not secret or secret not in str(error.value)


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
    assert flows["password"]["tokenUrl"] == "api/v1/auth/token"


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
    assert r.status_code == 503 and r.json()["code"] == "BACKEND_UNAVAILABLE"  # authorized; metadata DB not configured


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


def signed_claims(**changes):
    claims = {"iss": settings.DEV_ISSUER, "aud": settings.DEV_AUDIENCE, "sub": "test", "exp": int(time.time()) + 600, "scope": "obs.read"}
    claims.update(changes)
    return {k: v for k, v in claims.items() if v is not None}


@pytest.mark.parametrize("changes", [{"exp": None}, {"sub": None}, {"sub": ""}, {"exp": 1}, {"exp": float("nan")}, {"aud": "wrong"}, {"iss": "wrong"}, {"scope": []}, {"groups": "namespace"}, {"realm_access": {"roles": "obs.admin"}}])
def test_required_claims_and_types(changes):
    token = jwt.encode({"alg": "HS256"}, signed_claims(**changes), auth.dev_key())
    r = client.get("/api/v1/auth/me", headers=bearer(token))
    assert r.status_code == 401, r.text


def test_client_roles_do_not_cross_audiences():
    principal = auth.principal_from_claims(signed_claims(resource_access={"another-api": {"roles": ["obs.admin"]}, settings.OIDC_CLIENT_ID: {"roles": ["obs.profile.upload"]}}))
    assert principal.scopes == {"obs.read", "obs.profile.upload"}


def test_oidc_admin_comes_only_from_roles(monkeypatch):
    monkeypatch.setattr(settings, "AUTH_MODE", "oidc")
    requested = auth.principal_from_claims(signed_claims(scope="openid obs.read obs.admin"))
    assert requested.scopes == {"obs.read"}
    granted = auth.principal_from_claims(signed_claims(realm_access={"roles": ["obs.admin"]}))
    assert "obs.admin" in granted.scopes


@pytest.mark.parametrize("scope,path,body", [
    ("obs.scheduler.resolve", "/scheduler/profiles:resolve", {"request_id": "r", "workload_signature": {}, "candidates": [{"cluster_id": "test", "node_name": "node-a", "resource_name": "nvidia.com/gpu"}]}),
    ("obs.profile.upload", "/profile-sessions/ps-1/metrics", []),
    ("obs.profile.write", "/profile-sessions", {"workload_id": "w", "mode": "detailed", "trigger_source": "user_api"}),
])
def test_dedicated_scope_does_not_require_read(scope, path, body):
    token = login("admin", "admin", scopes=scope)
    # Past authorization: planned skeletons answer 501, implemented session admission needs the metadata DB (503 here).
    assert client.post("/api/v1" + path, headers=bearer(token), json=body).status_code == (503 if path == "/profile-sessions" else 501)
    assert client.get("/api/v1/clusters", headers=bearer(token)).status_code == 403


def test_event_scope_does_not_require_read():
    assert client.get("/api/v1/events", headers=bearer(login("admin", "admin", scopes="obs.events.pull"))).status_code == 501


def test_token_is_not_cacheable():
    r = client.post("/api/v1/auth/token", data={"username": "viewer", "password": "viewer"})
    assert r.headers["Cache-Control"] == "no-store"
    assert r.headers["Pragma"] == "no-cache"


def configure_oidc(monkeypatch):
    monkeypatch.setattr(settings, "AUTH_MODE", "oidc")
    monkeypatch.setattr(settings, "OIDC_ISSUER", "https://issuer.example")
    monkeypatch.setattr(settings, "OIDC_JWKS_URL", "https://issuer.example/keys")
    monkeypatch.setattr(settings, "OIDC_TOKEN_URL", "https://issuer.example/token")
    monkeypatch.setattr(auth, "_jwks_cache", {"keys": None, "url": None, "fetched_at": 0.0, "attempted_at": 0.0})


def test_oidc_rotation_and_no_refresh_for_expiry(monkeypatch):
    configure_oidc(monkeypatch)
    first = RSAKey.generate_key(2048, parameters={"kid": "first"})
    second = RSAKey.generate_key(2048, parameters={"kid": "second"})
    calls = []

    def fetch(url, **kwargs):
        calls.append(url)
        key = first if len(calls) == 1 else second
        return httpx.Response(200, json={"keys": [key.as_dict(private=False)]}, request=httpx.Request("GET", url))

    monkeypatch.setattr(auth.httpx, "get", fetch)
    claims = signed_claims(iss=settings.OIDC_ISSUER, aud=settings.OIDC_AUDIENCE)
    encoded = lambda key, c: jwt.encode({"alg": "RS256", "kid": key.kid}, c, key)
    assert client.get("/api/v1/auth/me", headers=bearer(encoded(first, claims))).status_code == 200
    auth._jwks_cache["attempted_at"] -= 31
    assert client.get("/api/v1/auth/me", headers=bearer(encoded(second, claims))).status_code == 200
    assert len(calls) == 2
    assert client.get("/api/v1/auth/me", headers=bearer(encoded(second, {**claims, "exp": 1}))).status_code == 401
    assert len(calls) == 2


def test_oidc_never_proxies_user_passwords(monkeypatch):
    configure_oidc(monkeypatch)
    def unexpected(*args, **kwargs):
        pytest.fail("OIDC resource server must not request a password grant")
    monkeypatch.setattr(httpx, "post", unexpected)
    r = client.post("/api/v1/auth/token", data={"username": "u", "password": "p"})
    assert r.status_code == 404


def test_invalid_mode_fails_closed(monkeypatch):
    monkeypatch.setattr(settings, "AUTH_MODE", "typo")
    assert client.post("/api/v1/auth/token", data={"username": "u", "password": "p"}).status_code == 503

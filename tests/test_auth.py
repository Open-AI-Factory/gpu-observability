from fastapi.testclient import TestClient
import json
import os
import re
import secrets
import subprocess
import sys
import time

import fastapi.routing
import httpx
import pytest
from joserfc import jwt
from joserfc.jwk import RSAKey

from app import settings
from app.deps import auth

from app.main import app
from tests.test_smoke import bearer, login

client = TestClient(app)


RANDOM_KEY = secrets.token_urlsafe(32)


@pytest.mark.parametrize("mode,secret,issuer,error", [
    ("dev", "", "", "OBS_JWT_SECRET"),
    ("dev", "short-dev-secret", "", "OBS_JWT_SECRET"),
    ("dev", "please-change-me-before-sharing-this-key", "", "OBS_JWT_SECRET"),  # long enough, still example text
    ("dev", "<jwt-secret-generated-with-secrets-module>", "", "OBS_JWT_SECRET"),
    ("dev", "ab" * 24, "", "OBS_JWT_SECRET"),  # repeated characters
    ("dev", RANDOM_KEY, "", None),
    ("oidc", "", "", "OBS_OIDC_ISSUER"),
    ("oidc", "", "https://issuer.example/realm", None),
    ("oidc", "", "http://issuer.example/realm", "must use https"),  # JWKS over plain HTTP could be swapped in transit
    ("oidc", "", "http://127.0.0.1:8080/realms/local", None),  # loopback stays on the host
    ("typo", RANDOM_KEY, "https://issuer.example/realm", "OBS_AUTH_MODE"),
])
def test_startup_fails_closed_on_unsafe_auth_settings(monkeypatch, mode, secret, issuer, error):
    monkeypatch.setattr(settings, "AUTH_MODE", mode)
    monkeypatch.setattr(settings, "DEV_JWT_SECRET", secret)
    monkeypatch.setattr(settings, "OIDC_ISSUER", issuer)
    monkeypatch.setattr(settings, "OIDC_JWKS_URL", issuer and issuer + "/protocol/openid-connect/certs")
    monkeypatch.setattr(settings, "KUBE_API_URL", "")
    if error is None:
        with TestClient(app):
            pass
        return
    with pytest.raises(RuntimeError, match=error) as raised, TestClient(app):
        pass
    assert not secret or secret not in str(raised.value)


def run_app(env: dict, code: str) -> dict:
    """Import the app in a fresh process: AUTH_MODE and API_DOCS are read once at import time."""
    base = {k: v for k, v in os.environ.items() if not k.startswith("OBS_")}
    out = subprocess.check_output([sys.executable, "-c", code], env={**base, "OBS_KUBE_API_URL": "", **env}, text=True)
    return json.loads(out.strip().splitlines()[-1])


def test_unset_auth_mode_means_oidc_and_refuses_to_start_without_issuer():
    code = """
import json
from fastapi.testclient import TestClient
from app import settings
from app.main import app
try:
    with TestClient(app):
        error = None
except RuntimeError as exc:
    error = str(exc)
print(json.dumps({'mode': settings.AUTH_MODE, 'error': error}))
"""
    data = run_app({"OBS_JWT_SECRET": RANDOM_KEY, "OBS_DEV_USERS": "u:p:obs.admin"}, code)
    assert data["mode"] == "oidc" and "OBS_OIDC_ISSUER" in data["error"]
    assert RANDOM_KEY not in data["error"]


DOCS_PROBE = """
import json
from fastapi.testclient import TestClient
from app.main import app
client = TestClient(app)
print(json.dumps({p: client.get(p).status_code for p in ('/docs', '/redoc', '/openapi.json', '/docs/oauth2-redirect', '/healthz')}))
"""
OIDC_ENV = {"OBS_AUTH_MODE": "oidc", "OBS_OIDC_ISSUER": "https://issuer.example/realm"}


def test_api_docs_are_off_by_default_outside_dev():
    assert run_app(OIDC_ENV, DOCS_PROBE) == {"/docs": 404, "/redoc": 404, "/openapi.json": 404, "/docs/oauth2-redirect": 404, "/healthz": 200}
    assert run_app({**OIDC_ENV, "OBS_API_DOCS": "yes"}, DOCS_PROBE)["/openapi.json"] == 404  # only "true" opts in


def test_api_docs_can_be_opted_in_explicitly():
    assert set(run_app({**OIDC_ENV, "OBS_API_DOCS": "true"}, DOCS_PROBE).values()) == {200}
    assert set(run_app({"OBS_AUTH_MODE": "dev", "OBS_JWT_SECRET": RANDOM_KEY}, DOCS_PROBE).values()) == {200}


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


def test_repeated_login_failures_are_throttled_per_username(monkeypatch):
    from app.routers import auth as auth_router
    monkeypatch.setattr(auth_router, "_failures", {})
    attempt = lambda user, password: client.post("/api/v1/auth/token", data={"username": user, "password": password})
    assert [attempt("viewer", "wrong").status_code for _ in range(5)] == [401] * 5
    locked = attempt("viewer", "viewer")  # even the right password waits
    assert locked.status_code == 429 and locked.json()["code"] == "RATE_LIMITED" and 1 <= int(locked.headers["Retry-After"]) <= 300
    assert attempt("admin", "admin").status_code == 200  # other accounts are not affected
    auth_router._failures["viewer"] = [t - 301 for t in auth_router._failures["viewer"]]
    assert attempt("viewer", "viewer").status_code == 200 and "viewer" not in auth_router._failures
    # Random names cannot grow the table: once full, new names wait.
    monkeypatch.setattr(auth_router, "LOGIN_TRACKED_NAMES", 2)
    assert [attempt(name, "x").status_code for name in ("n1", "n2", "n3")] == [401, 401, 429]


def test_audit_log_records_logins_access_and_denials(audit_log, monkeypatch):
    from app.routers import auth as auth_router
    monkeypatch.setattr(auth_router, "_failures", {})
    client.post("/api/v1/auth/token", data={"username": "viewer", "password": "not-the-password"},
                headers={"X-GPUORC-Correlation-Id": "audit-1"})
    viewer = login("viewer", "viewer")
    client.get("/api/v1/auth/me", headers=bearer(viewer))
    client.get("/api/v1/auth/me", headers=bearer(viewer[:-2] + "xx"))
    client.post("/api/v1/profile-sessions", json={"workload_id": "w", "mode": "detailed", "trigger_source": "user_api"}, headers=bearer(viewer))
    client.get("/healthz")  # operational routes stay out of the access trail
    logins = [e for e in audit_log if e["event"] == "auth.login"]
    assert [(e["outcome"], e["username"]) for e in logins] == [("failure", "viewer"), ("success", "viewer")]
    assert logins[0]["correlation_id"] == "audit-1" and logins[0]["client_ip"] and logins[1]["sub"] == "viewer"
    access = [(e["method"], e["path"], e["status"], e["outcome"], e.get("sub"), e.get("code"), e.get("reason"))
              for e in audit_log if e["event"] == "api.access"]
    assert access == [
        ("POST", "/api/v1/auth/token", 401, "denied", None, "INVALID_CREDENTIALS", None),
        ("POST", "/api/v1/auth/token", 200, "success", None, None, None),
        ("GET", "/api/v1/auth/me", 200, "success", "viewer", None, None),
        ("GET", "/api/v1/auth/me", 401, "denied", None, "INVALID_TOKEN", "BadSignatureError"),
        ("POST", "/api/v1/profile-sessions", 403, "denied", "viewer", "INSUFFICIENT_SCOPE", None),
    ]
    # Credentials and tokens never reach the audit trail.
    assert not any(secret in json.dumps(audit_log) for secret in ("not-the-password", viewer, viewer[:-2]))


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


def test_oidc_admin_comes_only_from_this_client_role(monkeypatch):
    monkeypatch.setattr(settings, "AUTH_MODE", "oidc")
    requested = auth.principal_from_claims(signed_claims(scope="openid obs.read obs.admin"))
    assert requested.scopes == {"obs.read"}
    # Realm roles are shared by every client of the realm; another application's role name must not grant admin.
    realm = auth.principal_from_claims(signed_claims(realm_access={"roles": ["obs.admin", "obs.profile.write"]}))
    assert realm.scopes == {"obs.read", "obs.profile.write"}
    granted = auth.principal_from_claims(signed_claims(resource_access={settings.OIDC_CLIENT_ID: {"roles": ["obs.admin"]}}))
    assert "obs.admin" in granted.scopes


def test_dev_token_lifetime_is_capped():
    code = "import json\ntry:\n    import app.settings\n    print(json.dumps({'error': None}))\nexcept ValueError as exc:\n    print(json.dumps({'error': str(exc)}))"
    assert "OBS_TOKEN_TTL_SECONDS" in run_app({"OBS_TOKEN_TTL_SECONDS": "86400"}, code)["error"]
    assert run_app({"OBS_TOKEN_TTL_SECONDS": "3600"}, code)["error"] is None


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


# Reachable without a token. Every other route must answer 401 or 403 before touching a source.
PUBLIC_ROUTES = {"/healthz", "/readyz", "/api/v1/auth/scopes", "/api/v1/auth/token",
                 "/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc"}


def app_routes() -> list[tuple[str, set[str]]]:
    # Newer FastAPI nests included routers; iter_route_contexts flattens them with their prefixes.
    flatten = getattr(fastapi.routing, "iter_route_contexts", None)
    routes = flatten(app.routes) if flatten else app.routes
    return [(r.path, set(r.methods)) for r in routes if getattr(r, "methods", None)]


def test_every_route_requires_a_token_except_the_public_list():
    routes = app_routes()
    checked = 0
    for path, methods in routes:
        if path in PUBLIC_ROUTES:
            continue
        url = re.sub(r"\{[^}]+\}", "x", path)
        for method in methods - {"HEAD", "OPTIONS"}:
            assert client.request(method, url).status_code in (401, 403), f"{method} {path} answers without a token"
            checked += 1
    # Guard against a flattening change that would silently check nothing.
    assert checked >= 50 and {"/api/v1/profile-sessions", "/api/v1/events", "/api/v1/auth/me"} <= {p for p, _ in routes}


def test_oversized_body_is_rejected_before_authentication():
    json_type = {"Content-Type": "application/json"}
    big = b'{"x":"' + b"a" * settings.MAX_BODY_BYTES + b'"}'
    r = client.post("/api/v1/profile-sessions", content=big, headers=json_type)
    assert r.status_code == 413 and r.json()["code"] == "PAYLOAD_TOO_LARGE"
    assert r.json()["correlation_id"] == r.headers["X-GPUORC-Correlation-Id"]
    # Without Content-Length (chunked) the body is counted as it streams.
    chunks = (b"a" * 8192 for _ in range(settings.MAX_BODY_BYTES // 8192 + 2))
    r = client.post("/api/v1/profile-sessions", content=chunks, headers=json_type)
    assert r.status_code == 413 and r.json()["code"] == "PAYLOAD_TOO_LARGE"
    # Within the cap, authentication still answers first.
    assert client.post("/api/v1/profile-sessions", json={"workload_id": "w"}).status_code == 401


def test_invalid_mode_fails_closed(monkeypatch):
    monkeypatch.setattr(settings, "AUTH_MODE", "typo")
    assert client.post("/api/v1/auth/token", data={"username": "u", "password": "p"}).status_code == 503

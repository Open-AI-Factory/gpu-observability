"""JWT verification and scope checks as FastAPI dependencies.

Authentication lives in the dependency layer (not middleware) so OpenAPI carries the
security scheme. Local dev login and OIDC Authorization Code + PKCE are separate.
JWT library: joserfc (successor of the deprecated authlib.jose).
"""

import re
import time
import math
from threading import Lock
from typing import Any
from urllib.parse import urlsplit

import httpx
from fastapi import Depends, Request
from fastapi.openapi.models import OAuthFlowClientCredentials
from fastapi.security import OAuth2AuthorizationCodeBearer, OAuth2PasswordBearer
from joserfc import jwt
from joserfc.errors import JoseError, InvalidKeyIdError
from joserfc.jwk import KeySet, OctKey

from app import settings
from app.schemas.auth import Principal
from app.schemas.errors import ApiError

SCOPES = {
    "obs.read": "일반 GET 조회 (tenant filter 적용)",
    "obs.profile.write": "profile-sessions 등록·:stop 조기 종료",
    "obs.profile.upload": "profile-sessions/{id}/metrics 업로드",
    "obs.scheduler.resolve": "scheduler/profiles:resolve (FGS)",
    "obs.events.pull": "events cursor pull",
    "obs.admin": "전체 (다른 scope를 모두 포함)",
}

oauth2_scheme = (
    OAuth2AuthorizationCodeBearer(authorizationUrl=settings.OIDC_AUTHORIZATION_URL, tokenUrl=settings.OIDC_TOKEN_URL, scopes=SCOPES)
    if settings.AUTH_MODE == "oidc"
    else OAuth2PasswordBearer(tokenUrl=f"{settings.API_PREFIX.lstrip('/')}/auth/token", scopes=SCOPES)
)
if settings.AUTH_MODE == "oidc":
    oauth2_scheme.model.flows.clientCredentials = OAuthFlowClientCredentials(tokenUrl=settings.OIDC_TOKEN_URL, scopes=SCOPES)

_jwks_cache: dict[str, Any] = {"keys": None, "url": None, "fetched_at": 0.0, "attempted_at": 0.0}
_jwks_lock = Lock()


# Example text that ends up in copied configs; a random key never matches this.
PLACEHOLDER_SECRET = re.compile(r"change.?me|example|placeholder|^<.*>$|^\$\{.*\}$|^(secret|password|admin|test|dev)$", re.I)


def dev_key() -> OctKey:
    secret = settings.DEV_JWT_SECRET
    if len(secret.encode()) < settings.DEV_JWT_SECRET_MIN_BYTES or PLACEHOLDER_SECRET.search(secret) or len(set(secret)) < 8:
        # The message names the variable and the fix only; never the value.
        raise RuntimeError(
            f"OBS_JWT_SECRET must be a random value of at least {settings.DEV_JWT_SECRET_MIN_BYTES} bytes "
            "without example text or repeated characters in dev mode; "
            'generate one with: python -c "import secrets; print(secrets.token_urlsafe(32))"'
        )
    return OctKey.import_key(secret)


def check_startup() -> None:
    """Fail closed before serving: unknown mode, dev without a strong key, or oidc without issuer/audience/JWKS."""
    if settings.AUTH_MODE == "dev":
        dev_key()
    elif settings.AUTH_MODE == "oidc":
        if not all((settings.OIDC_ISSUER, settings.OIDC_AUDIENCE, settings.OIDC_JWKS_URL)):
            raise RuntimeError("OBS_AUTH_MODE=oidc (the default) needs OBS_OIDC_ISSUER and OBS_OIDC_AUDIENCE; "
                               "use OBS_AUTH_MODE=dev only for local development")
        jwks = urlsplit(settings.OIDC_JWKS_URL)
        # Signing keys fetched over plain HTTP could be swapped in transit; loopback never leaves the host.
        if jwks.scheme != "https" and not (jwks.scheme == "http" and jwks.hostname in {"localhost", "127.0.0.1", "::1"}):
            raise RuntimeError("OBS_OIDC_JWKS_URL (or OBS_OIDC_ISSUER) must use https")
    else:
        raise RuntimeError("OBS_AUTH_MODE must be oidc or dev")


def _jwks(force: bool = False) -> KeySet:
    with _jwks_lock:
        now = time.monotonic()
        url = settings.OIDC_JWKS_URL
        cached = _jwks_cache["keys"] if _jwks_cache["url"] == url else None
        age = now - _jwks_cache["fetched_at"]
        if cached is not None and age < settings.OIDC_JWKS_CACHE_SECONDS and not force:
            return cached
        if _jwks_cache["url"] == url and now - _jwks_cache["attempted_at"] < 30:
            if cached is not None and age < settings.OIDC_JWKS_CACHE_SECONDS:
                return cached
            raise ApiError(503, "BACKEND_UNAVAILABLE", "OIDC JWKS temporarily unavailable", {"backend": "oidc"})
        _jwks_cache.update(url=url, attempted_at=now, keys=cached)
        try:
            resp = httpx.get(url, timeout=5.0)
            resp.raise_for_status()
            body = resp.json()
            if not isinstance(body, dict) or not isinstance(body.get("keys"), list) or not body["keys"]:
                raise ValueError("invalid JWKS")
            keys = KeySet.import_key_set(body)
        except (httpx.HTTPError, JoseError, ValueError, TypeError, KeyError, AttributeError) as exc:
            raise ApiError(503, "BACKEND_UNAVAILABLE", "cannot load OIDC JWKS", {"backend": "oidc"}) from exc
        _jwks_cache.update(keys=keys, fetched_at=now)
        return keys


def validate_auth_mode() -> None:
    if settings.AUTH_MODE not in {"dev", "oidc"}:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "invalid authentication mode")
    if settings.AUTH_MODE == "oidc" and not all((settings.OIDC_ISSUER, settings.OIDC_AUDIENCE, settings.OIDC_JWKS_URL)):
        raise ApiError(503, "BACKEND_UNAVAILABLE", "OIDC is not configured", {"backend": "oidc"})


def _decode(token: str) -> dict[str, Any]:
    validate_auth_mode()
    if settings.AUTH_MODE == "dev":
        keys: list[Any] = [dev_key()]
        algorithms = ["HS256"]
        registry = jwt.JWTClaimsRegistry(
            iss={"essential": True, "value": settings.DEV_ISSUER},
            aud={"essential": True, "value": settings.DEV_AUDIENCE},
            sub={"essential": True}, exp={"essential": True},
        )
    else:
        keys = [_jwks(), None]  # None = refresh JWKS once (key rotation)
        algorithms = ["RS256"]
        registry = jwt.JWTClaimsRegistry(
            iss={"essential": True, "value": settings.OIDC_ISSUER},
            aud={"essential": True, "value": settings.OIDC_AUDIENCE},
            sub={"essential": True}, exp={"essential": True},
        )
    last: Exception | None = None
    for i, key in enumerate(keys):
        if key is None:
            key = _jwks(force=True)
        try:
            decoded = jwt.decode(token, key, algorithms=algorithms)
            registry.validate(decoded.claims)
            exp = decoded.claims["exp"]
            if not decoded.claims["sub"] or isinstance(exp, bool) or not math.isfinite(exp) or exp <= time.time():
                raise ValueError("invalid subject or expiry")
            return dict(decoded.claims)
        except InvalidKeyIdError as exc:
            last = exc
        except (JoseError, ValueError, TypeError) as exc:
            last = exc
            break
    raise ApiError(401, "INVALID_TOKEN", "token verification failed", {"error": type(last).__name__}, {"WWW-Authenticate": "Bearer"})


def _scopes_from(claims: dict[str, Any]) -> set[str]:
    scopes = set((claims.get("scope") or "").split())
    realm_roles = set((claims.get("realm_access") or {}).get("roles") or [])
    client = (claims.get("resource_access") or {}).get(settings.OIDC_CLIENT_ID) or {}
    if settings.AUTH_MODE == "oidc":
        # Optional client scopes can be requested by any user, and realm roles are shared by every client of the realm:
        # obs.admin is granted only through this API's own client role.
        scopes.discard("obs.admin")
        realm_roles.discard("obs.admin")
    return (scopes | realm_roles | set(client.get("roles") or [])) & SCOPES.keys()


def principal_from_claims(claims: dict[str, Any]) -> Principal:
    for field in ("scope", "preferred_username", "username", "client_id"):
        if field in claims and not isinstance(claims[field], str):
            raise ValueError("invalid claim type")
    for field in ("namespaces", "groups"):
        if field in claims and (not isinstance(claims[field], list) or not all(isinstance(n, str) for n in claims[field])):
            raise ValueError("invalid namespace claim")
    realm = claims.get("realm_access", {})
    clients = claims.get("resource_access", {})
    if not isinstance(realm, dict) or not isinstance(clients, dict):
        raise ValueError("invalid role claims")
    for access in (realm, clients.get(settings.OIDC_CLIENT_ID, {})):
        if not isinstance(access, dict) or not isinstance(access.get("roles", []), list) or not all(isinstance(r, str) for r in access.get("roles", [])):
            raise ValueError("invalid roles")
    username = claims.get("preferred_username") or claims.get("username") or str(claims.get("sub", ""))
    namespaces = claims.get("namespaces") or claims.get("groups") or []
    return Principal(
        sub=str(claims.get("sub", "")),
        username=username,
        scopes=_scopes_from(claims),
        namespaces=[str(n) for n in namespaces],
        is_service_account=username.startswith("service-account-") or bool(claims.get("client_id")),
        issuer=str(claims.get("iss", "")),
        claims=claims,
    )


def get_principal(request: Request, token: str = Depends(oauth2_scheme)) -> Principal:
    try:
        principal = principal_from_claims(_decode(token))
    except (ValueError, TypeError) as exc:
        raise ApiError(401, "INVALID_TOKEN", "invalid token claims", headers={"WWW-Authenticate": "Bearer"}) from exc
    request.state.principal = principal  # read by the access audit line
    return principal


def require(*scopes: str):
    """Dependency factory: the caller must hold every listed scope (or obs.admin)."""

    def dep(principal: Principal = Depends(get_principal)) -> Principal:
        if not principal.has(*scopes):
            raise ApiError(403, "INSUFFICIENT_SCOPE", "missing required scope", {"required": list(scopes)})
        return principal

    return dep

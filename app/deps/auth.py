"""JWT verification and scope checks as FastAPI dependencies.

Authentication lives in the dependency layer (not middleware) so OpenAPI carries the
security scheme and Swagger UI can log in through the OAuth2 password flow.
JWT library: joserfc (successor of the deprecated authlib.jose).
"""

import time
from typing import Any

import httpx
from fastapi import Depends
from fastapi.security import OAuth2PasswordBearer
from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import KeySet, OctKey

from app import settings
from app.schemas.auth import Principal
from app.schemas.errors import ApiError

SCOPES = {
    "obs.read": "모든 GET 조회 (tenant filter 적용)",
    "obs.profile.write": "profile-sessions 등록·종료",
    "obs.profile.upload": "profile-sessions/{id}/metrics 업로드 (1세부)",
    "obs.scheduler.resolve": "scheduler/profiles:resolve (FGS)",
    "obs.events.pull": "events cursor pull (AAE)",
    "obs.admin": "전체 (다른 scope를 모두 포함)",
}

oauth2_scheme = OAuth2PasswordBearer(tokenUrl=f"{settings.API_PREFIX}/auth/token", scopes=SCOPES)

_jwks_cache: dict[str, Any] = {"keys": None, "fetched_at": 0.0}


def dev_key() -> OctKey:
    return OctKey.import_key(settings.DEV_JWT_SECRET)


def _jwks(force: bool = False) -> KeySet:
    now = time.time()
    if force or _jwks_cache["keys"] is None or now - _jwks_cache["fetched_at"] > settings.OIDC_JWKS_CACHE_SECONDS:
        if not settings.OIDC_JWKS_URL:
            raise ApiError(503, "BACKEND_UNAVAILABLE", "OIDC issuer is not configured", {"backend": "oidc"})
        try:
            resp = httpx.get(settings.OIDC_JWKS_URL, timeout=5.0)
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise ApiError(503, "BACKEND_UNAVAILABLE", "cannot fetch OIDC JWKS", {"backend": "oidc", "error": str(exc)}) from exc
        _jwks_cache["keys"] = KeySet.import_key_set(resp.json())
        _jwks_cache["fetched_at"] = now
    return _jwks_cache["keys"]


def _decode(token: str) -> dict[str, Any]:
    if settings.AUTH_MODE == "dev":
        keys: list[Any] = [dev_key()]
        algorithms = ["HS256"]
        registry = jwt.JWTClaimsRegistry(
            iss={"essential": True, "value": settings.DEV_ISSUER},
            aud={"essential": True, "value": settings.DEV_AUDIENCE},
        )
    else:
        keys = [_jwks(), None]  # None = refresh JWKS once (key rotation)
        algorithms = ["RS256", "ES256"]
        registry = jwt.JWTClaimsRegistry(
            iss={"essential": True, "value": settings.OIDC_ISSUER},
            aud={"essential": True, "value": settings.OIDC_AUDIENCE},
        )
    last: Exception | None = None
    for i, key in enumerate(keys):
        if key is None:
            key = _jwks(force=True)
        try:
            decoded = jwt.decode(token, key, algorithms=algorithms)
            registry.validate(decoded.claims)
            return dict(decoded.claims)
        except (JoseError, ValueError) as exc:
            last = exc
            if i == len(keys) - 1:
                break
    raise ApiError(401, "INVALID_TOKEN", "token verification failed", {"error": type(last).__name__}, {"WWW-Authenticate": "Bearer"})


def _scopes_from(claims: dict[str, Any]) -> set[str]:
    scopes = set((claims.get("scope") or "").split())
    roles = list((claims.get("realm_access") or {}).get("roles") or [])
    for client in (claims.get("resource_access") or {}).values():
        roles += list((client or {}).get("roles") or [])
    scopes |= {r for r in roles if r.startswith("obs.")}
    return scopes


def principal_from_claims(claims: dict[str, Any]) -> Principal:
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


def get_principal(token: str = Depends(oauth2_scheme)) -> Principal:
    return principal_from_claims(_decode(token))


def require(*scopes: str):
    """Dependency factory: the caller must hold every listed scope (or obs.admin)."""

    def dep(principal: Principal = Depends(get_principal)) -> Principal:
        if not principal.has(*scopes):
            raise ApiError(403, "INSUFFICIENT_SCOPE", "missing required scope", {"required": list(scopes)})
        return principal

    return dep

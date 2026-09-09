"""Token endpoint for Swagger/CLI login and a claims echo.

dev  mode: issues HS256 tokens for OBS_DEV_USERS (prototype only).
oidc mode: proxies the OAuth2 password grant to Keycloak so the Swagger Authorize dialog works
           without exposing Keycloak directly; verification uses Keycloak's JWKS.
"""

import time
from uuid import uuid4

import httpx
from fastapi import APIRouter, Depends
from fastapi.security import OAuth2PasswordRequestForm
from joserfc import jwt

from app import settings
from app.deps.auth import SCOPES, dev_key, get_principal
from app.schemas.auth import Principal, Token
from app.schemas.errors import ApiError

router = APIRouter(prefix="/auth", tags=["auth"])


def _dev_users() -> dict[str, tuple[str, set[str]]]:
    users: dict[str, tuple[str, set[str]]] = {}
    for entry in filter(None, settings.DEV_USERS.split(";")):
        name, password, scopes = (entry.split(":", 2) + ["", ""])[:3]
        users[name.strip()] = (password, set(scopes.split()))
    return users


def _issue_dev_token(username: str, scopes: set[str]) -> Token:
    now = int(time.time())
    claims = {
        "iss": settings.DEV_ISSUER,
        "aud": settings.DEV_AUDIENCE,
        "sub": username,
        "preferred_username": username,
        "scope": " ".join(sorted(scopes)),
        "iat": now,
        "exp": now + settings.TOKEN_TTL_SECONDS,
        "jti": str(uuid4()),
    }
    token = jwt.encode({"alg": "HS256", "typ": "JWT"}, claims, dev_key())
    return Token(access_token=token, expires_in=settings.TOKEN_TTL_SECONDS, scope=claims["scope"])


def _grant_scopes(user_scopes: set[str], requested: list[str]) -> set[str]:
    wanted = set(requested)
    unknown = wanted - SCOPES.keys()
    if unknown:
        raise ApiError(400, "INVALID_SCOPE", "unknown scope requested", {"unknown": sorted(unknown), "known": sorted(SCOPES)})
    if not wanted:
        return user_scopes
    granted = wanted if "obs.admin" in user_scopes else user_scopes & wanted
    if not granted:
        raise ApiError(403, "INSUFFICIENT_SCOPE", "none of the requested scopes are granted to this user", {"requested": sorted(wanted)})
    return granted


def _proxy_oidc_password_grant(form: OAuth2PasswordRequestForm) -> Token:
    if not settings.OIDC_TOKEN_URL:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "OIDC token endpoint is not configured", {"backend": "oidc"})
    data = {
        "grant_type": "password",
        "client_id": settings.OIDC_CLIENT_ID,
        "username": form.username,
        "password": form.password,
    }
    if settings.OIDC_CLIENT_SECRET:
        data["client_secret"] = settings.OIDC_CLIENT_SECRET
    if form.scopes:
        data["scope"] = " ".join(form.scopes)
    try:
        resp = httpx.post(settings.OIDC_TOKEN_URL, data=data, timeout=10.0)
    except httpx.HTTPError as exc:
        raise ApiError(503, "BACKEND_UNAVAILABLE", "cannot reach OIDC token endpoint", {"backend": "oidc", "error": str(exc)}) from exc
    body = resp.json() if resp.content else {}
    if resp.status_code != 200:
        raise ApiError(401, "INVALID_CREDENTIALS", body.get("error_description") or "login failed", {"error": body.get("error")}, {"WWW-Authenticate": "Bearer"})
    return Token(
        access_token=body["access_token"],
        token_type=body.get("token_type", "bearer"),
        expires_in=int(body.get("expires_in", settings.TOKEN_TTL_SECONDS)),
        scope=body.get("scope", ""),
        refresh_token=body.get("refresh_token"),
    )


@router.post("/token", response_model=Token, summary="OAuth2 password grant (Swagger 로그인)")
def token(form: OAuth2PasswordRequestForm = Depends()) -> Token:
    if settings.AUTH_MODE != "dev":
        return _proxy_oidc_password_grant(form)
    # ponytail: plaintext dev accounts from env. Upgrade path: OBS_AUTH_MODE=oidc (Keycloak) — no local accounts.
    user = _dev_users().get(form.username)
    if not user or user[0] != form.password:
        raise ApiError(401, "INVALID_CREDENTIALS", "invalid username or password", headers={"WWW-Authenticate": "Bearer"})
    return _issue_dev_token(form.username, _grant_scopes(user[1], form.scopes))


@router.get("/me", response_model=Principal, summary="현재 토큰의 subject·scope")
def me(principal: Principal = Depends(get_principal)) -> Principal:
    return principal


@router.get("/scopes", summary="scope 목록과 의미")
def scopes() -> dict[str, str]:
    return SCOPES

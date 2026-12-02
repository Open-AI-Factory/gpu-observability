"""Token endpoint for Swagger/CLI login and a claims echo.

dev  mode: issues HS256 tokens for OBS_DEV_USERS (prototype only).
oidc mode: tokens come directly from Keycloak; this API never receives user passwords.
"""

import time
import secrets
from uuid import uuid4

from fastapi import APIRouter, Depends, Response
from fastapi.security import OAuth2PasswordRequestForm
from joserfc import jwt

from app import settings
from app.deps.auth import SCOPES, dev_key, get_principal, validate_auth_mode
from app.schemas.auth import Principal, Token
from app.schemas.errors import ApiError

router = APIRouter(prefix="/auth", tags=["auth"])
dev_router = APIRouter(prefix="/auth", tags=["auth"])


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


@dev_router.post("/token", response_model=Token, summary="로컬 개발 전용 로그인")
def token(response: Response, form: OAuth2PasswordRequestForm = Depends()) -> Token:
    response.headers["Cache-Control"] = "no-store"
    response.headers["Pragma"] = "no-cache"
    validate_auth_mode()
    if settings.AUTH_MODE != "dev":
        raise ApiError(404, "NOT_FOUND", "local token issuance is disabled")
    # ponytail: plaintext dev accounts from env. Upgrade path: OBS_AUTH_MODE=oidc (Keycloak) — no local accounts.
    user = _dev_users().get(form.username)
    if not user or not secrets.compare_digest(user[0].encode(), form.password.encode()):
        raise ApiError(401, "INVALID_CREDENTIALS", "invalid username or password", headers={"WWW-Authenticate": "Bearer"})
    return _issue_dev_token(form.username, _grant_scopes(user[1], form.scopes))


@router.get("/me", response_model=Principal, summary="현재 토큰의 subject·scope")
def me(principal: Principal = Depends(get_principal)) -> Principal:
    return principal


@router.get("/scopes", summary="scope 목록과 의미")
def scopes() -> dict[str, str]:
    return SCOPES

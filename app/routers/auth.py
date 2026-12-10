"""Token endpoint for Swagger/CLI login and a claims echo.

dev  mode: issues HS256 tokens for OBS_DEV_USERS (prototype only).
oidc mode: tokens come directly from Keycloak; this API never receives user passwords.
"""

import math
import time
import secrets
from threading import Lock
from uuid import uuid4

from fastapi import APIRouter, Depends, Request, Response
from fastapi.security import OAuth2PasswordRequestForm
from joserfc import jwt

from app import settings
from app.audit import audit
from app.deps.auth import SCOPES, dev_key, get_principal, validate_auth_mode
from app.schemas.auth import Principal, Token
from app.schemas.errors import ApiError

router = APIRouter(prefix="/auth", tags=["auth"])
dev_router = APIRouter(prefix="/auth", tags=["auth"])

# Failed dev logins per username. Any name is tracked (no hint which accounts exist); the table is bounded.
LOGIN_WINDOW_SECONDS = 300
LOGIN_MAX_FAILURES = 5
LOGIN_TRACKED_NAMES = 1024
_failures: dict[str, list[float]] = {}
_failures_lock = Lock()


def _login_retry_after(username: str, now: float) -> int | None:
    """Seconds until this username may try again, or None when it is not throttled."""
    cutoff = now - LOGIN_WINDOW_SECONDS
    with _failures_lock:
        for name in [n for n, times in _failures.items() if times[-1] <= cutoff]:
            del _failures[name]
        times = [t for t in _failures.get(username, []) if t > cutoff]
        if len(times) >= LOGIN_MAX_FAILURES:
            return max(1, math.ceil(times[-LOGIN_MAX_FAILURES] - cutoff))
        if username not in _failures and len(_failures) >= LOGIN_TRACKED_NAMES:
            return LOGIN_WINDOW_SECONDS  # full of recent failures: new names wait instead of evicting tracked ones
        return None


def _record_login(username: str, now: float, ok: bool) -> None:
    with _failures_lock:
        if ok:
            _failures.pop(username, None)
        else:
            recent = [t for t in _failures.get(username, []) if t > now - LOGIN_WINDOW_SECONDS]
            _failures[username] = (recent + [now])[-LOGIN_MAX_FAILURES:]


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
def token(request: Request, response: Response, form: OAuth2PasswordRequestForm = Depends()) -> Token:
    response.headers["Cache-Control"] = "no-store"
    response.headers["Pragma"] = "no-cache"
    validate_auth_mode()
    if settings.AUTH_MODE != "dev":
        raise ApiError(404, "NOT_FOUND", "local token issuance is disabled")
    # TODO: plaintext dev accounts from env. Upgrade path: OBS_AUTH_MODE=oidc (Keycloak) — no local accounts.
    now, name = time.time(), form.username[:128]
    wait = _login_retry_after(name, now)
    if wait is not None:
        audit("auth.login", "throttled", request, username=name)
        raise ApiError(429, "RATE_LIMITED", "too many failed login attempts", headers={"Retry-After": str(wait)})
    user = _dev_users().get(form.username)
    ok = bool(user) and secrets.compare_digest(user[0].encode(), form.password.encode())
    _record_login(name, now, ok)
    if not ok:
        audit("auth.login", "failure", request, username=name)
        raise ApiError(401, "INVALID_CREDENTIALS", "invalid username or password", headers={"WWW-Authenticate": "Bearer"})
    issued = _issue_dev_token(form.username, _grant_scopes(user[1], form.scopes))
    audit("auth.login", "success", request, username=name, issuer=settings.DEV_ISSUER, sub=form.username, scope=issued.scope)
    return issued


@router.get("/me", response_model=Principal, summary="현재 토큰의 subject·scope")
def me(principal: Principal = Depends(get_principal)) -> Principal:
    return principal


@router.get("/scopes", summary="scope 목록과 의미")
def scopes() -> dict[str, str]:
    return SCOPES

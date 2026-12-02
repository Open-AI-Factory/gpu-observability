"""Signed, scope-bound seven-day snapshot pagination."""

import base64
import hashlib
import hmac
import json
import time

from app import settings
from app.deps.params import TimeWindow
from app.schemas.errors import ApiError
from app.services.lifecycle import stamp


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), default=str).encode()).hexdigest()


def encode(payload):
    if len(settings.CURSOR_SECRET) < 32:
        raise ApiError(503, 'CURSOR_NOT_CONFIGURED', 'a persistent cursor signing key is required')
    raw = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
    signed = raw + hmac.digest(settings.CURSOR_SECRET.encode(), raw, 'sha256')
    return base64.urlsafe_b64encode(signed).decode().rstrip('=')


def snapshot(request, access, window, cursor, target):
    scope = digest({'scope': access.describe(), 'grants': access.grants, 'principal': request.state.cursor_principal})
    if not cursor:
        return {'v': 1, 'scope': scope, 'target': digest(target), 'start': window.start.isoformat(),
                'end': window.end.isoformat(), 'issued': int(time.time()), 'after': None}
    try:
        if len(cursor) > 8192 or len(settings.CURSOR_SECRET) < 32:
            raise ValueError()
        signed = base64.b64decode(cursor + '=' * (-len(cursor) % 4), altchars=b'-_', validate=True)
        raw, signature = signed[:-32], signed[-32:]
        if not hmac.compare_digest(signature, hmac.digest(settings.CURSOR_SECRET.encode(), raw, 'sha256')):
            raise ValueError()
        data = json.loads(raw)
        if data['v'] != 1 or data['scope'] != scope or data['target'] != digest(target):
            raise ValueError()
        start, end = stamp(data['start']), stamp(data['end'])
        if not start or not end or start >= end or data['issued'] > time.time() + 30:
            raise ValueError()
        if any(name in request.query_params and getattr(window, name) != value for name, value in [('start', start), ('end', end)]):
            raise ValueError()
    except (ValueError, KeyError, TypeError, OverflowError):
        raise ApiError(400, 'INVALID_CURSOR', 'cursor does not match this request') from None
    if time.time() - data['issued'] > 7 * 86400:
        raise ApiError(410, 'CURSOR_EXPIRED', 'start a new query to obtain a current snapshot', {'latest_cursor': None})
    return data


def cursor_window(data):
    window = TimeWindow(stamp(data['start']), stamp(data['end']))
    if (window.end-window.start).total_seconds() > 30 * 86400:
        raise ApiError(400, 'INVALID_TIME_RANGE', 'event/timeline queries support at most 30 days')
    return window

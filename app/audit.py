"""Security audit events: one JSON line each on the obs.audit logger, written to stdout for central collection.

Never pass tokens, passwords or headers here. Client IPs are the direct peer unless Uvicorn trusts the proxy
(--forwarded-allow-ips).
"""

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger("obs.audit")
if not log.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("%(message)s"))
    log.addHandler(_handler)
    log.setLevel(logging.INFO)
    log.propagate = False  # exactly one line per event, whatever the root logger does


def audit(event: str, outcome: str, request: Any = None, principal: Any = None, **fields: Any) -> None:
    record: dict[str, Any] = {"ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "type": "audit",
                              "event": event, "outcome": outcome}
    if request is not None:
        record.update(correlation_id=getattr(request.state, "correlation_id", None),
                      client_ip=request.client.host if request.client else None,
                      method=request.method, path=request.url.path, query=request.url.query[:512] or None)
    principal = principal or (getattr(request.state, "principal", None) if request is not None else None)
    if principal is not None:
        record.update(issuer=principal.issuer, sub=principal.sub)
    record.update(fields)
    log.info(json.dumps(record, default=str, separators=(",", ":"), ensure_ascii=False))

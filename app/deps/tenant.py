"""Explicit issuer/subject grants; names and token namespace claims never grant access."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from fastapi import Depends, Request
from sqlalchemy import text

from app import settings
from app.deps.auth import require
from app.schemas.auth import Principal
from app.schemas.errors import ApiError


@dataclass
class Access:
    admin: bool
    grants: list[dict] = field(default_factory=list)

    @property
    def namespaces(self) -> list[str]:
        return sorted({row['namespace_uid'] for row in self.grants})

    def permits(self, namespace_uid: str, start: datetime, end: datetime) -> bool:
        return self.admin or any(row['namespace_uid'] == namespace_uid and row['valid_from'] <= start
                                 and (row['valid_to'] is None or end < row['valid_to']) for row in self.grants)

    def describe(self) -> dict:
        return {'kind': 'cluster' if self.admin else 'tenant', 'cluster_uid': settings.CLUSTER_UID,
                'tenant_ids': sorted({row['tenant_id'] for row in self.grants}), 'namespace_uids': self.namespaces}


def get_access(request: Request, principal: Principal = Depends(require('obs.read'))) -> Access:
    access = Access(principal.has('obs.admin'))
    if not access.admin:
        database = request.app.state.database
        if database.engine is None:
            raise ApiError(403, 'TENANT_BINDING_MISSING', 'no active tenant binding')
        with database.transaction() as connection:
            access.grants = [dict(row) for row in connection.execute(text('''
                SELECT namespace_uid, tenant_id, lower(valid_time) AS valid_from, upper(valid_time) AS valid_to
                FROM tenant_bindings WHERE cluster_uid=:cluster AND issuer=:issuer AND principal_sub=:subject
                  AND valid_time @> now() AND 'obs.read'=ANY(access_scopes)
                ORDER BY namespace_uid LIMIT 1001
            '''), {'cluster': settings.CLUSTER_UID, 'issuer': principal.issuer, 'subject': principal.sub}).mappings()]
        if not access.grants:
            raise ApiError(403, 'TENANT_BINDING_MISSING', 'no active tenant binding')
        if len(access.grants) > 1000:
            raise ApiError(403, 'TENANT_SCOPE_LIMIT', 'tenant scope exceeds the supported bound')
    request.state.access = access
    request.state.cursor_principal = (principal.issuer, principal.sub)
    request.state.data_scope = access.describe()
    return access


def gpu_grants(request: Request, access: Access) -> dict[str, dict]:
    now = datetime.now(timezone.utc)
    with request.app.state.database.transaction() as connection:
        # Current ownership needs live UID evidence, including namespace recreation/deletion.
        rows = connection.execute(text('''
            SELECT a.gpu_uuid,a.namespace_uid,lower(a.valid_time) AS valid_from,upper(a.valid_time) AS valid_to
            FROM gpu_allocations a
            JOIN resource_objects p ON p.cluster_uid=a.cluster_uid AND p.resource='pods'
                AND p.uid=a.pod_uid AND p.namespace_uid=a.namespace_uid AND p.deleted_at IS NULL
            JOIN resource_objects n ON n.cluster_uid=a.cluster_uid AND n.resource='namespaces'
                AND n.uid=a.namespace_uid AND n.deleted_at IS NULL
            WHERE a.cluster_uid=:cluster AND a.namespace_uid=ANY(:namespaces)
                AND a.partition_id='' AND a.mig_uuid IS NULL AND a.valid_time @> :now
                AND a.evidence_ref<>'' AND a.observed_at>=:fresh
                AND a.source IN ('podresources','operator_verified')
                AND NOT EXISTS (SELECT 1 FROM gpu_allocations other WHERE other.cluster_uid=a.cluster_uid
                    AND other.gpu_uuid=a.gpu_uuid AND other.allocation_id<>a.allocation_id
                    AND other.valid_time && a.valid_time)
                AND (SELECT count(*) FROM source_checkpoints c WHERE c.cluster_uid=a.cluster_uid
                    AND c.source IN ('pods','namespaces') AND c.available AND c.synced
                    AND c.observed_at>=:fresh)=2
            LIMIT 1001
        '''), {'cluster': settings.CLUSTER_UID, 'namespaces': access.namespaces, 'now': now,
               'fresh': now - timedelta(seconds=120)}).mappings().all()
    if len(rows) > 1000:
        raise ApiError(403, 'TENANT_SCOPE_LIMIT', 'GPU scope exceeds the supported bound')
    result = {}
    for row in rows:
        grant = next(g for g in access.grants if g['namespace_uid'] == row['namespace_uid'])
        result[row['gpu_uuid']] = {**row, 'valid_from': max(row['valid_from'], grant['valid_from']),
                                  'valid_to': min(t for t in (row['valid_to'], grant['valid_to']) if t is not None)
                                  if row['valid_to'] or grant['valid_to'] else None}
    return result

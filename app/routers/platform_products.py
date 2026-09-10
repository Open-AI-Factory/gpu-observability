"""Integrated data products: multicloud resources and data quality (fast path, cache only)."""

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, Query, Request

from app.deps.params import at_time
from app.schemas.envelope import Envelope, envelope
from app.schemas.errors import ApiError, PLANNED, not_implemented
from app.deps.tenant import Access, get_access, gpu_grants
from app.repositories.workloads import WorkloadStore
from app.schemas.observations import DataQuality
from app.services.gpus import cluster_uid
from app.services.quality import PRODUCTS, quality_row
from app.services.metrics import instance_id

router = APIRouter(tags=["products"])


@router.get("/multicloud/resources", response_model=Envelope, openapi_extra=PLANNED)
def multicloud_resources(cluster_id: str | None = None, provider: str | None = None, as_of: datetime | None = Depends(at_time), include: list[Literal["allocations"]] | None = Query(None, max_length=64)) -> Envelope:
    not_implemented("multicloud.resources (CapabilitySnapshot·ResourceSnapshot)")


@router.get("/data-quality", response_model=Envelope[list[DataQuality]])
def data_quality(
    request: Request,
    product: str | None = None,
    source: str | None = None,
    scope: str | None = None,
    cluster_id: str | None = None,
    node_name: str | None = None,
    gpu_uuid: str | None = None,
    workload_id: str | None = None,
    access: Access = Depends(get_access),
) -> Envelope:
    cluster_uid(cluster_id)
    scope = scope or 'source'
    if scope not in {'source','cluster','node','gpu','workload'} or product is not None and product not in PRODUCTS:
        raise ApiError(400,'INVALID_PARAMETER','unknown quality scope or product')
    selectors = {'node':node_name,'gpu':gpu_uuid,'workload':workload_id}
    if any(value is not None and key!=scope for key,value in selectors.items()) or scope in selectors and not selectors[scope]:
        raise ApiError(400,'INVALID_PARAMETER','scope requires exactly its resource selector')
    if not access.admin and scope in {'source','cluster','node'}:
        raise ApiError(403,'TENANT_ACCESS_DENIED','quality scope requires administrator access')
    resource = {'cluster_uid':cluster_uid()}
    workload = None
    if scope == 'workload':
        workload = WorkloadStore(request.app.state.database,access).one('workloads','workload_id',workload_id)
        resource.update(workload_id=workload_id,namespace_uid=workload['namespace_uid'])
    if scope == 'gpu' and not access.admin and gpu_uuid not in gpu_grants(request,access):
        raise ApiError(403,'TENANT_ACCESS_DENIED','GPU is outside the verified tenant scope')
    cache = request.app.state.quality.read()
    rows = cache['rows']
    if source is not None and source not in {r['source'] for r in rows}:
        raise ApiError(400,'INVALID_PARAMETER','unknown quality source')
    if scope == 'node':
        node = next((r for r in cache['objects'] if r['resource']=='nodes' and r['data']['metadata']['name']==node_name),None)
        if not node:
            raise ApiError(404,'NODE_NOT_FOUND','node not found in the cached metadata')
        resource.update(node_name=node_name,node_uid=node['data']['metadata']['uid'])
        rows = [r for r in rows if r['source']=='kubernetes/nodes']
    elif scope == 'gpu':
        matching = [r for r in cache['metrics'] if r['metric'].get('UUID')==gpu_uuid]
        if not matching:
            raise ApiError(404 if access.admin else 403,'GPU_NOT_FOUND' if access.admin else 'TENANT_ACCESS_DENIED','GPU not available in cached telemetry')
        if not access.admin and any(instance_id(r['metric']) for r in matching):
            raise ApiError(403,'TENANT_ACCESS_DENIED','MIG quality requires verified partition ownership')
        resource['gpu_uuid'] = gpu_uuid
        observed = min((r['source_timestamp'] for r in matching if r['source_timestamp'] is not None),default=None)
        rows = [quality_row('dcgm',datetime.now().timestamp(),observed is not None,observed=observed)]
    elif scope == 'workload':
        rows = [r for r in rows if r['source'] in {'kubernetes/pods','kubernetes/namespaces'}]
        codes = {r['code'] for r in cache['findings'] if r['namespace_uid']==workload['namespace_uid']}
        for row in rows:
            row.update(identity_status='EXACT' if workload['identity_source']=='issued' else 'DERIVED', identity_confidence=None,
                reason_codes=sorted(set(row['reason_codes']) | codes | {'ALLOCATION_COVERAGE_UNVERIFIED'}))
            if row['availability']=='available':
                row['availability']='degraded'
    if source is not None:
        rows = [r for r in rows if r['source']==source]
    for row in rows:
        row.update(resource=resource,product=product)
        if product is not None and product!='DataQuality':
            row.update(availability='absent',missing_reason='not_instrumented',
                reason_codes=sorted(set(row['reason_codes']) | {'PRODUCT_NOT_MATERIALIZED'}))
    reasons = sorted({reason for row in rows for reason in row['reason_codes']} | (set() if rows else {'NO_SAMPLES'}))
    return envelope(rows,request=request,status='stale' if any(r['missing_reason']=='stale' for r in rows) else 'partial' if reasons else 'available',
                    reason_codes=reasons,sources=sorted({r['source'] for r in rows}))

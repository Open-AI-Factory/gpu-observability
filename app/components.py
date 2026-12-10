"""Component units of the service: monitoring, profiling, analysis and common.

Every route and source file belongs to exactly one unit. Common files are listed with every unit.

    python -m app.components files monitoring     # source files of one unit (+ common)
    python -m app.components openapi profiling    # OpenAPI document of one unit (+ common routes)
"""

import json
import re
import sys

COMPONENTS = {
    'monitoring': 'GPU 클러스터 모니터링 정보 제공',
    'profiling': 'GPU 워크로드 프로파일링 정보 제공',
    'analysis': 'GPU 워크로드 판독 정보 제공 (계약 골격)',
    'common': '공통 기반 (인증·설정·메타데이터 원장·원천 어댑터)',
}

# First match wins.
ROUTES = (
    (r'^/api/v1/profile-sessions(/|$)', 'profiling'),
    (r'^/api/v1/workloads/[^/]+/ai-runtime$', 'profiling'),
    (r'^/api/v1/(training|inference|scheduler|performance-profiles)/', 'profiling'),
    (r'^/api/v1/workloads/[^/]+/(diagnosis|correlations|behavior-fingerprint|network-fingerprint|log-fingerprints)$', 'analysis'),
    (r'^/api/v1/(diagnosis|correlation)/', 'analysis'),
    (r'^/api/v1/auth/', 'common'),
    (r'^/(healthz|readyz)$', 'common'),
    (r'^/api/v1/', 'monitoring'),
)

FILES = {
    'common': [
        'app/__init__.py', 'app/__main__.py', 'app/main.py', 'app/settings.py', 'app/components.py',
        'app/deps/__init__.py', 'app/deps/auth.py', 'app/deps/cursor.py', 'app/deps/params.py', 'app/deps/tenant.py',
        'app/middleware/__init__.py', 'app/middleware/body_limit.py', 'app/middleware/correlation.py', 'app/audit.py',
        'app/schemas/__init__.py', 'app/schemas/auth.py', 'app/schemas/envelope.py', 'app/schemas/errors.py', 'app/schemas/catalog.py',
        'app/adapters/__init__.py', 'app/adapters/http.py', 'app/adapters/tsdb.py', 'app/adapters/catalog.py', 'app/adapters/kube.py',
        'app/adapters/loki.py', 'app/data/nvidia-dcgm.v1.json',
        'app/repositories/__init__.py', 'app/repositories/database.py', 'app/repositories/resources.py',
        'app/repositories/workloads.py', 'app/repositories/lifecycle.py',
        'app/services/__init__.py', 'app/services/lifecycle.py', 'app/services/metrics.py',
        'app/routers/__init__.py', 'app/routers/auth.py', 'app/routers/ops.py', 'app/routers/catalog.py',
        'alembic/env.py', 'alembic/versions/0001_metadata.py', 'alembic/versions/0002_event_snapshot.py',
        'alembic/versions/0003_query_snapshots.py',
    ],
    'monitoring': [
        'app/services/gpus.py', 'app/services/infrastructure.py', 'app/services/topologies.py', 'app/services/quality.py',
        'app/services/observations.py', 'app/services/allocations.py', 'app/adapters/topology.py',
        'app/schemas/resources.py', 'app/schemas/observations.py', 'app/schemas/workloads.py',
        'app/routers/clusters.py', 'app/routers/topologies.py', 'app/routers/nodes.py', 'app/routers/gpus.py',
        'app/routers/workloads.py', 'app/routers/runs.py', 'app/routers/ai_platforms.py', 'app/routers/platform_products.py',
        'app/routers/events.py', 'alembic/versions/0004_gpu_allocation_source.py',
    ],
    'profiling': [
        'app/services/profiling.py', 'app/services/runtime.py', 'app/repositories/profile_sessions.py',
        'app/schemas/profile_sessions.py', 'app/schemas/runtime.py', 'app/schemas/scheduler.py',
        'app/routers/profile_sessions.py', 'app/routers/runtime.py', 'app/routers/scheduler.py',
        'alembic/versions/0005_profile_sessions.py',
    ],
    'analysis': ['app/routers/diagnosis.py', 'app/routers/correlation.py'],
}


def route_component(path: str) -> str:
    return next((component for pattern, component in ROUTES if re.search(pattern, path)), 'common')


def openapi(schema: dict, component: str) -> dict:
    paths = {path: operations for path, operations in schema['paths'].items() if route_component(path) in {component, 'common'}}
    info = {**schema['info'], 'title': f"{schema['info']['title']} ({COMPONENTS[component]})", 'x-sw-component': component}
    return {**schema, 'info': info, 'paths': paths}


def main(argv: list[str]) -> int:
    if len(argv) != 2 or argv[0] not in {'files', 'openapi'} or argv[1] not in COMPONENTS:
        print(__doc__, file=sys.stderr)
        return 2
    command, component = argv
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8')  # Korean unit names on a cp949 console or redirect
    if command == 'files':
        print('\n'.join(FILES[component] + ([] if component == 'common' else FILES['common'])))
        return 0
    from app.main import app
    json.dump(openapi(app.openapi(), component), sys.stdout, ensure_ascii=False, indent=2)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))

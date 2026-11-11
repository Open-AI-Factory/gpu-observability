import io
import json
from contextlib import redirect_stdout
from pathlib import Path

from app import components
from app.main import app

ROOT = Path(__file__).parents[1]


def test_every_source_file_belongs_to_exactly_one_sw_unit():
    sources = {p.relative_to(ROOT).as_posix() for p in (ROOT / 'app').rglob('*') if p.suffix in {'.py', '.json'} and '__pycache__' not in p.parts}
    sources |= {p.relative_to(ROOT).as_posix() for p in (ROOT / 'alembic').rglob('*.py') if '__pycache__' not in p.parts}
    listed = [path for files in components.FILES.values() for path in files]
    assert len(listed) == len(set(listed)) and set(listed) == sources


def test_every_operation_is_tagged_and_split_by_contract():
    schema = app.openapi()
    units = {(method.upper(), path): op['x-sw-component'] for path, entry in schema['paths'].items() for method, op in entry.items()}
    assert set(units.values()) <= components.COMPONENTS.keys()
    assert units[('POST', '/api/v1/profile-sessions')] == units[('GET', '/api/v1/workloads/{workload_id}/ai-runtime')] == 'profiling'
    assert units[('GET', '/api/v1/inference/models/saturation')] == 'profiling'
    assert units[('GET', '/api/v1/gpus/{gpu_uuid}/allocations')] == units[('GET', '/api/v1/workloads/{workload_id}/timeline')] == 'monitoring'
    assert units[('GET', '/api/v1/workloads/{workload_id}/diagnosis')] == units[('GET', '/api/v1/correlation/resolve')] == 'analysis'
    assert units[('GET', '/healthz')] == units[('GET', '/api/v1/auth/me')] == 'common'
    # Analysis stays contract skeletons: no implemented operation.
    assert not any(unit == 'analysis' and schema['paths'][path][method.lower()]['x-implementation-status'] == 'implemented'
                   for (method, path), unit in units.items())


def test_component_cli_exports_one_unit():
    out = io.StringIO()
    with redirect_stdout(out):
        assert components.main(['openapi', 'profiling']) == 0
    document = json.loads(out.getvalue())
    assert document['info']['x-sw-component'] == 'profiling' and '/api/v1/profile-sessions' in document['paths']
    assert '/api/v1/gpus' not in document['paths'] and '/api/v1/auth/me' in document['paths']
    out = io.StringIO()
    with redirect_stdout(out):
        assert components.main(['files', 'monitoring']) == 0
    files = out.getvalue().split()
    assert 'app/services/allocations.py' in files and 'app/main.py' in files and 'app/routers/profile_sessions.py' not in files
    assert components.main(['files', 'unknown']) == 2

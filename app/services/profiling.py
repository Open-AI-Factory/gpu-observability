"""obs-profile-controller module: Pod label actuation for detailed/diagnostic sessions, TTL reconciliation and Pyroscope summary.

Collection mode changes only through an explicit session (no automatic promotion to diagnostic). With
OBS_PROFILE_ACTUATION=none the session is recorded but collection is not changed.
"""

import asyncio
import json
import logging
import time
from collections import Counter
from datetime import datetime, timezone

import httpx
from kubernetes_asyncio.client.exceptions import ApiException

from app import settings
from app.audit import audit
from app.adapters.http import get_json
from app.adapters.kube import db_call
from app.repositories import profile_sessions as ledger
from app.schemas.errors import ApiError

SESSION_LABEL = 'gpuorc.io/profile-session'
log = logging.getLogger(__name__)


def pointer(label: str) -> str:
    return '/metadata/labels/' + label.replace('~', '~0').replace('/', '~1')  # RFC 6901


class ProfileController:
    def __init__(self, database, kube):
        self.database, self.kube = database, kube
        self.task = None

    @property
    def enabled(self) -> bool:
        return settings.PROFILE_ACTUATION == 'pod_label' and self.kube is not None

    async def apply(self, session_id: str, namespace: str, targets: list[dict]) -> tuple[str, dict, list[str]]:
        """Label every target Pod. Returns (state, actuation, reason_codes); partial labels roll back."""
        if not self.enabled:
            return 'requested', {'mode': settings.PROFILE_ACTUATION, 'state': 'disabled'}, ['PROFILE_ACTUATION_DISABLED']
        labels = {**settings.PROFILE_POD_LABELS, SESSION_LABEL: session_id}
        applied = []
        try:
            for target in targets:
                meta = (await self.kube.pod(namespace, target['name'])).get('metadata') or {}
                if meta.get('uid') != target['pod_uid']:
                    raise ValueError('Pod identity changed')
                current = meta.get('labels') or {}
                # TODO: values left by another unreleased session are treated as absent; upgrade by reading that session's priors.
                prior = {key: None if current.get(SESSION_LABEL) else current.get(key) for key in labels}
                operations = [{'op': 'test', 'path': '/metadata/uid', 'value': target['pod_uid']}]
                if meta.get('labels') is None:
                    operations.append({'op': 'add', 'path': '/metadata/labels', 'value': {}})
                operations += [{'op': 'add', 'path': pointer(key), 'value': value} for key, value in labels.items()]
                await self.kube.pod(namespace, target['name'], operations)
                applied.append({**target, 'prior_labels': prior})
        except (ApiException, ValueError, httpx.HTTPError, asyncio.TimeoutError, OSError) as exc:
            log.warning('profile session %s actuation failed (%s)', session_id, type(exc).__name__)
            remaining = await self.remove(session_id, namespace, applied)
            audit('profile_session.labels', 'failure', action='apply', session_id=session_id, namespace=namespace,
                  pods=[t['name'] for t in targets], left_labeled=[t['name'] for t in remaining], error=type(exc).__name__)
            return 'failed', {'mode': 'pod_label', 'state': 'removal_failed' if remaining else 'failed', 'namespace': namespace,
                              'pods': remaining, 'error': type(exc).__name__}, []
        audit('profile_session.labels', 'success', action='apply', session_id=session_id, namespace=namespace,
              pods=[t['name'] for t in applied], labels=sorted(labels))
        return 'active', {'mode': 'pod_label', 'state': 'applied', 'namespace': namespace, 'pods': applied,
                          'labels': sorted(labels), 'applied_at': datetime.now(timezone.utc).isoformat()}, []

    async def remove(self, session_id: str, namespace: str, pods: list[dict]) -> list[dict]:
        """Restore the labels this session set. Returns Pods that must be retried."""
        remaining = []
        for target in pods:
            operations = [{'op': 'test', 'path': '/metadata/uid', 'value': target['pod_uid']},
                          {'op': 'test', 'path': pointer(SESSION_LABEL), 'value': session_id}]
            for key, value in target['prior_labels'].items():
                operations.append({'op': 'remove', 'path': pointer(key)} if value is None else {'op': 'replace', 'path': pointer(key), 'value': value})
            try:
                await self.kube.pod(namespace, target['name'], operations)
            except ApiException as exc:
                # Gone Pods and labels that no longer belong to this session need no restore.
                if exc.status not in {404, 409, 422}:
                    remaining.append(target)
            except (ValueError, httpx.HTTPError, asyncio.TimeoutError, OSError):
                remaining.append(target)
        return remaining

    async def release(self, row: dict) -> None:
        actuation = row['actuation']
        if not self.enabled or actuation.get('state') not in {'applied', 'removal_failed'}:
            return
        remaining = await self.remove(row['session_id'], actuation['namespace'], actuation.get('pods', []))
        audit('profile_session.labels', 'failure' if remaining else 'success', action='remove', session_id=row['session_id'],
              namespace=actuation['namespace'], pods=[t['name'] for t in actuation.get('pods', [])],
              left_labeled=[t['name'] for t in remaining])
        update = {'state': 'removal_failed', 'pods': remaining} if remaining else \
            {'state': 'removed', 'removed_at': datetime.now(timezone.utc).isoformat()}
        await db_call(self._update, row['session_id'], update)

    def _update(self, session_id: str, actuation: dict) -> None:
        with self.database.transaction() as connection:
            ledger.update_actuation(connection, session_id, actuation, datetime.now(timezone.utc))

    def _reconcile(self) -> list[dict]:
        with self.database.transaction() as connection:
            return ledger.reconcile(connection, datetime.now(timezone.utc))

    async def reconcile(self) -> None:
        for row in await db_call(self._reconcile):
            await self.release(row)

    async def loop(self) -> None:
        while True:
            try:
                await self.reconcile()
            except asyncio.CancelledError:
                raise
            except (ApiError, ApiException, httpx.HTTPError, OSError) as exc:
                log.warning('profile session reconcile failed (%s)', type(exc).__name__)
            await asyncio.sleep(settings.PROFILE_RECONCILE_SECONDS)

    def start(self) -> None:
        if self.database.engine is not None and self.task is None:
            self.task = asyncio.create_task(self.loop())

    async def stop(self) -> None:
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None


def hot_path(flamebearer: dict, limit: int = 10) -> list[dict]:
    """Top functions by self samples from a single-format flamebearer ([offset, total, self, name] per node)."""
    names, levels, total = flamebearer.get('names'), flamebearer.get('levels'), flamebearer.get('numTicks')
    if not isinstance(names, list) or not isinstance(levels, list) or not isinstance(total, int) or total <= 0:
        raise ValueError('invalid flamebearer')
    own = Counter()
    for level in levels:
        if not isinstance(level, list) or len(level) % 4:
            raise ValueError('invalid flamebearer level')
        for index in range(0, len(level), 4):
            self_ticks, name = level[index + 2], level[index + 3]
            if not isinstance(self_ticks, int) or not isinstance(name, int) or not 0 <= name < len(names) or self_ticks < 0:
                raise ValueError('invalid flamebearer node')
            own[str(names[name])] += self_ticks
    return [{'function': name, 'self_samples': ticks, 'self_ratio': ticks / total} for name, ticks in own.most_common(limit) if ticks > 0]


async def profile_summary(client: httpx.AsyncClient | None, row: dict) -> dict:
    """Merged profile of the session's Pods. pod_uid is an eBPF-path label; SDK/pprof pushes without it stay absent."""
    if row['started_at'] is None:
        return {'availability': 'absent', 'missing_reason': 'not_instrumented', 'profile_type': settings.PYROSCOPE_PROFILE_TYPE}
    start = row['started_at'].timestamp()
    end = min(time.time(), (row['ended_at'] or row['expires_at']).timestamp())
    window = {'start': datetime.fromtimestamp(start, timezone.utc).isoformat(), 'end': datetime.fromtimestamp(end, timezone.utc).isoformat()}
    if client is None or end <= start:
        return {'availability': 'absent', 'missing_reason': 'collector_unavailable', 'profile_type': settings.PYROSCOPE_PROFILE_TYPE, 'capture_window': window}
    query = settings.PYROSCOPE_PROFILE_TYPE + '{pod_uid=~' + json.dumps('|'.join(row['pod_uids'])) + '}'
    try:
        body = await get_json(client, 'pyroscope/render', {'query': query, 'from': int(start), 'until': max(int(start) + 1, int(end)), 'format': 'json'}, 'pyroscope')
        flame = body.get('flamebearer') or {}
        samples = flame.get('numTicks', 0)
        path = hot_path(flame) if samples else []
    except (ApiError, ValueError, TypeError, AttributeError):
        return {'availability': 'absent', 'missing_reason': 'collector_unavailable', 'profile_type': settings.PYROSCOPE_PROFILE_TYPE, 'capture_window': window}
    if not samples:
        return {'availability': 'absent', 'missing_reason': 'insufficient_samples', 'profile_type': settings.PYROSCOPE_PROFILE_TYPE,
                'sample_count': 0, 'capture_window': window}
    return {'availability': 'available', 'missing_reason': None, 'profile_type': settings.PYROSCOPE_PROFILE_TYPE,
            'sample_count': samples, 'capture_window': window, 'hot_path': path}

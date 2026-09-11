"""Evidence-based lifecycle reduction. Missing timestamps remain unknown."""

from datetime import datetime, timezone
from app.schemas.catalog import WORKLOAD_REASON

TERMINAL = {'Completed', 'Failed', 'Stopped', 'Evicted'}
REASONS = frozenset(WORKLOAD_REASON)


def stamp(value):
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else None
    except (ValueError, TypeError, AttributeError):
        return None


def earliest(values):
    return min((v for v in values if v is not None), default=None)


def infer(owner, pods, events, observed):
    status = owner['data'].get('status', {})
    conditions = [c for c in status.get('conditions', []) if c.get('status') == 'True']
    active = [p for p in pods if not p['deleted_at'] and p['data'].get('status', {}).get('phase') not in {'Succeeded', 'Failed'}]
    conditions_by_pod = [(p, c) for p in pods for c in p['data'].get('status', {}).get('conditions', []) if c.get('status') == 'True']
    containers = [(p, c) for p in pods for c in p['data'].get('status', {}).get('containerStatuses', [])]
    reason = next((state.get('reason') for _, c in containers for state in c.get('state', {}).values() if state.get('reason') in REASONS), None)
    scheduled = earliest(stamp(c.get('lastTransitionTime')) for _, c in conditions_by_pod if c.get('type') == 'PodScheduled')
    # A surviving lastState is only one prior attempt, not proof of the first start.
    running = earliest(stamp(c.get('state', {}).get('running', {}).get('startedAt') or c.get('state', {}).get('terminated', {}).get('startedAt'))
                       for _, c in containers if not c.get('restartCount', 0))
    retries = sum(c.get('restartCount', 0) for _, c in containers)
    flags = set()
    if any(len(p['data'].get('spec', {}).get('containers', [])) > 1 for p in pods):
        running = None
        flags.add('MAIN_CONTAINER_UNVERIFIED')
    if retries:
        running = None
        flags.add('FIRST_RUNNING_UNVERIFIED')
    retry_source = 'container_restart_count'
    if owner['kind'] == 'Job' and owner['data'].get('spec', {}).get('completions', 1) == 1 and owner['data'].get('spec', {}).get('parallelism', 1) == 1:
        retries += max(0, len(pods)-1)
        retry_source = 'container_restarts_and_sequential_job_pod_replacements'
    elif len(pods) > 1:
        flags.add('POD_RETRY_COUNT_UNVERIFIED')
    state, evidence, source_time, completed = None, owner, None, None
    terminal = next((c for c in conditions if c.get('type') in {'Complete', 'Succeeded', 'Failed'}), None)
    phases = {p['data'].get('status', {}).get('phase') for p in active}
    if terminal:
        state = 'Failed' if terminal['type'] == 'Failed' else 'Completed'
        source_time = stamp(terminal.get('lastTransitionTime')) or stamp(status.get('completionTime'))
        reason = terminal.get('reason') if terminal.get('reason') in REASONS else reason
    elif owner['kind'] == 'Pod' and status.get('phase') in {'Succeeded', 'Failed'}:
        state = 'Completed' if status['phase'] == 'Succeeded' else 'Failed'
    if state == 'Failed' and owner['kind'] == 'Pod' and status.get('reason') in {'Evicted', 'Preempted', 'NodeNotReady'}:
        state = 'Evicted'
        reason = status['reason'] if status['reason'] in REASONS else None
    if state in {'Completed', 'Failed'}:
        if state == 'Completed':
            reason = None
        finished = [stamp(c.get('state', {}).get('terminated', {}).get('finishedAt')) for _, c in containers]
        if source_time is None and finished and all(finished):
            source_time = max(finished)
        completed = source_time
    if state is None and (owner['data'].get('_watch_deleted_at') or owner['data']['metadata'].get('deletionTimestamp')):
        state = 'Stopped'
        source_time = stamp(owner['data']['metadata'].get('deletionTimestamp') or owner['data'].get('_watch_deleted_at'))
        flags.add('DELETION_ACTOR_UNKNOWN')
    if state is None:
        current = {p['uid'] for p in active}
        reason = next((s.get('reason') for p, c in containers if p['uid'] in current
                       for s in c.get('state', {}).values() if s.get('reason') in REASONS), None)
        mains = [(p, c) for p, c in containers if p['uid'] in current and c.get('state', {}).get('running')]
        ready = [(p, c) for p, c in conditions_by_pod if p['uid'] in current and c.get('type') == 'Ready']
        waiting_now = any(c.get('state', {}).get('waiting') for p, c in containers if p['uid'] in current)
        scheduled_now = earliest(stamp(c.get('lastTransitionTime')) for p, c in conditions_by_pod
                                 if p['uid'] in current and c.get('type') == 'PodScheduled')
        if mains or ready or 'Running' in phases and not waiting_now:
            state = 'Running'
            if mains:
                evidence, container = max(mains, key=lambda pc: stamp(pc[1]['state']['running'].get('startedAt')) or pc[0]['observed_at'])
                source_time = stamp(container['state']['running'].get('startedAt'))
            elif ready:
                evidence, condition = ready[0]
                source_time = stamp(condition.get('lastTransitionTime'))
            else:
                evidence = next(p for p in active if p['data'].get('status', {}).get('phase') == 'Running')
                flags.add('STATUS_PHASE_FALLBACK')
        elif active and all(p['data'].get('status', {}).get('phase') == 'Succeeded' for p in active) and owner['kind'] == 'Pod':
            state = 'Completed'
        elif any(p['data'].get('spec', {}).get('nodeName') for p in active) or scheduled_now:
            waiting = [(p, c) for p in active for c in p['data'].get('status', {}).get('initContainerStatuses', [])
                       + p['data'].get('status', {}).get('containerStatuses', []) if c.get('state', {}).get('waiting')]
            state = 'Initializing' if waiting or any(c.get('type') == 'Initialized' and c.get('status') == 'False'
                for p in active for c in p['data'].get('status', {}).get('conditions', [])) else 'Scheduled'
            evidence = active[0] if active else owner
            source_time = scheduled_now if state == 'Scheduled' else None
        else:
            state = 'Pending'
            evidence = max(active, key=lambda p: p['observed_at']) if active else owner
            failed = [p for p in pods if p['data'].get('status', {}).get('phase') == 'Failed']
            if not active and failed:
                evidence = max(failed, key=lambda p: p['observed_at'])
                failure = evidence['data']['status']
                reason = failure.get('reason') if failure.get('reason') in REASONS else next((s.get('reason')
                    for c in failure.get('containerStatuses', []) for s in c.get('state', {}).values() if s.get('reason') in REASONS), None)
                source_time = max((t for c in failure.get('containerStatuses', [])
                    if (t:=stamp(c.get('state', {}).get('terminated', {}).get('finishedAt')))), default=None)
                flags.add('RETRY_PENDING')
            fresh_events = sorted([e for e in events if e['involved_uid'] in {p['uid'] for p in active} | {owner['uid']}
                            and 0 <= (observed-e['source_timestamp']).total_seconds() <= 120], key=lambda e: e['source_timestamp'])
            wait = next((e for e in reversed(fresh_events) if e['reason'] == 'FailedScheduling'
                and any('Insufficient ' + resource in e['message'] for resource in ('nvidia.com/gpu', 'amd.com/gpu'))
                or e['reason'] == 'Unschedulable' and owner['kind'] == 'PodGroup'), None)
            if wait:
                state, reason, source_time = 'ResourceWait', 'InsufficientGPU' if wait['reason'] == 'FailedScheduling' else None, wait['source_timestamp']
                evidence = {'uid': wait['source_uid'], 'resource_version': wait['resource_version'], 'observed_at': wait['observed_at']}
    if state not in TERMINAL and owner['deleted_at']:
        flags.add('DELETION_UNCONFIRMED')
    if state == 'Pending' and not pods:
        source_time = owner['source_timestamp']
        if owner['kind'] not in {'Pod','Job','PyTorchJob','TFJob','TrainJob','RayJob','PodGroup','Trial'}:
            state = None
            flags.add('STATUS_UNAVAILABLE')
    if source_time is None:
        source_time = evidence['observed_at']
        flags.add('TIMESTAMP_ESTIMATED')
    if source_time > observed or source_time < owner['source_timestamp']:
        source_time, completed = observed, None
        flags.add('TIMESTAMP_INVALID')
    return {'status': state, 'reason': reason, 'source_timestamp': source_time, 'source_uid': evidence['uid'],
            'resource_version': evidence['resource_version'], 'first_scheduled_at': scheduled, 'first_running_at': running,
            'completed_at': completed, 'retry_count': retries, 'retry_count_source': retry_source, 'reason_codes': sorted(flags)}


def jct(row):
    result = {key: row[key] for key in ('submitted_at', 'first_scheduled_at', 'first_running_at', 'completed_at', 'retry_count')}
    result.update(formula_version='jct.v1', reason_codes=[])
    result['retry_count_source'] = row['data'].get('retry_count_source','unavailable')
    if row['data']['owner']['kind'] not in {'Pod','Job','CronJob','PyTorchJob','TFJob','TrainJob','RayJob','PodGroup','Trial'}:
        result['completed_at'] = None
        result['reason_codes'].append('JCT_NOT_APPLICABLE')
    pairs = {'jct_seconds': ('submitted_at', 'completed_at'), 'wait_seconds': ('submitted_at', 'first_scheduled_at'),
             'init_seconds': ('first_scheduled_at', 'first_running_at'), 'run_seconds': ('first_running_at', 'completed_at')}
    for key, (start, end) in pairs.items():
        a, b = result[start], result[end]
        valid = a is not None and b is not None and row['submitted_at'] <= a <= b
        result[key] = (b-a).total_seconds() if valid else None
        if a is not None and b is not None and not valid:
            result['reason_codes'].append('TIMESTAMP_ORDER_INVALID')
    if row['status'] not in {'Completed', 'Failed'}:
        result['jct_seconds'] = result['run_seconds'] = None
    if any(result[key] is None for key in pairs):
        result['reason_codes'].append('JCT_INCOMPLETE')
    result['reason_codes'] = sorted(set(result['reason_codes']))
    return result

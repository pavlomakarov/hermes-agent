"""Gateway-owned lifecycle for an explicitly enrolled WSL native attempt."""
from hashlib import sha256
import json
import os
from pathlib import PurePosixPath
import re
import shlex
import signal
import threading
import subprocess
from time import monotonic, sleep, time

from hermes_cli import kanban_db as kb
from hermes_cli.kanban_native import RouteRejected
from hermes_cli.kanban_native_worker import start_receipt

WRAPPER = '/opt/data/shared-skills/wsl-ssh-access/scripts/wsl-ssh.sh'
TERMINAL = {'completed', 'failed', 'timed_out', 'rate_limited', 'result_unverified',
            'launch_failed', 'auth_unavailable', 'workspace_busy', 'placement_rejected'}


def resolve_remote(task, enrollment):
    spec = enrollment.get('remote_wsl')
    if isinstance(spec, dict) and 'projects' in spec:
        if (task.assignee != 'coding' or not enrollment.get('policy_id') or not task.current_run_id
                or not task.claim_lock or enrollment['adapter'] not in {'codex','claude','agy'}
                or set(spec) != {'checkout','state','projects','max_runtime_seconds'}
                or not isinstance(spec['projects'], dict)
                or not all(_canonical_path(spec[k]) for k in ('checkout','state'))):
            raise RouteRejected('ordinary WSL route requires trusted project placement')
        entry = spec['projects'].get(task.project_id)
        if not isinstance(entry, dict) or set(entry) != {'creator','tenant','repo_key','expected_base'}:
            raise RouteRejected('ordinary WSL project is not enrolled')
        return {'remote_wsl': {k: v for k,v in spec.items() if k != 'projects'} | {'project_entry':entry}}
    if (task.assignee != 'coding' or enrollment.get('scope') != 'listed_tasks'
            or (not task.provider_override and not enrollment.get('policy_id'))
            or (bool(task.provider_override) != bool(task.model_override)) or enrollment['adapter'] == 'opencode'
            or not isinstance(spec, dict) or set(spec) - {'checkout', 'state', 'worktree', 'head', 'max_runtime_seconds'}
            or not {'checkout', 'state', 'worktree', 'head'} <= set(spec)):
        raise RouteRejected('WSL route requires exact coding selection and trusted placement')
    if enrollment.get('policy_id') and (not isinstance(enrollment.get('policy_id'), str)
            or not enrollment['policy_id'].strip() or not task.current_run_id or not task.claim_lock):
        raise RouteRejected('trusted WSL policy requires an active run and claim')
    for name in ('checkout', 'state', 'worktree'):
        value = spec[name]
        if (not isinstance(value, str) or not re.fullmatch(r'/[A-Za-z0-9_./-]+', value)
                or value.startswith('//') or str(PurePosixPath(value)) != value
                or '..' in PurePosixPath(value).parts):
            raise RouteRejected('WSL placement needs canonical absolute paths')
    if not isinstance(spec['head'], str) or not re.fullmatch(r'[a-f0-9]{40}|[a-f0-9]{64}', spec['head']):
        raise RouteRejected('WSL placement needs a full Git base')
    return {'remote_wsl': spec}


def _canonical_path(value):
    return (isinstance(value, str) and bool(re.fullmatch(r'/[A-Za-z0-9_./-]+', value))
            and not value.startswith('//') and str(PurePosixPath(value)) == value
            and '..' not in PurePosixPath(value).parts)


def _placement_request(conn, task, run_id, entry):
    row = conn.execute('''SELECT t.project_id,t.created_by,t.tenant,t.claim_expires AS task_expiry,
       r.claim_expires AS run_expiry FROM tasks t JOIN task_runs r ON r.id=t.current_run_id AND r.task_id=t.id
       WHERE t.id=? AND r.id=? AND t.claim_lock=? AND r.claim_lock=t.claim_lock
       AND t.assignee='coding' AND r.profile=t.assignee AND t.status='running'
       AND r.status='running' AND r.ended_at IS NULL''',(task.id,run_id,task.claim_lock)).fetchone()
    now = int(time())
    if (not row or row['project_id'] != task.project_id or not row['project_id']
            or not entry['creator'] or not entry['tenant'] or row['created_by'] != entry['creator']
            or row['tenant'] != entry['tenant'] or any(type(row[k]) is not int or row[k] <= now
                for k in ('task_expiry','run_expiry'))):
        raise RouteRejected('project identity or current claim is not valid')
    repo,base=entry['repo_key'],entry['expected_base']
    if (not isinstance(repo,str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,99}',repo)
            or not isinstance(base,str) or not re.fullmatch(r'[a-f0-9]{40}|[a-f0-9]{64}',base)):
        raise RouteRejected('invalid trusted project placement')
    return dict(task_id=task.id,run_id=str(run_id),repo_key=repo,base_head=base)


def _read_placement(response, request, key):
    if (not isinstance(response,dict) or response.get('attempt') != key
            or response.get('binding') != request or not isinstance(response.get('receipt'),dict)):
        raise RouteRejected('WSL placement receipt did not match attempt')
    receipt=response['receipt']; tree=receipt.get('worktree')
    if (not _canonical_path(tree) or PurePosixPath(tree).parts[-3:] != (request['task_id'],request['run_id'],'tree')
            or receipt.get('task_id') != request['task_id'] or receipt.get('run_id') != request['run_id']
            or receipt.get('repo_key') != request['repo_key'] or receipt.get('base_head') != request['base_head']):
        raise RouteRejected('WSL placement receipt did not match workspace')
    return tree


def _exchange(spec, action, key, payload, timeout):
    command = ('cd ' + shlex.quote(spec['checkout']) +
               ' && exec /usr/bin/env -i HOME="$HOME" PATH=/usr/local/bin:/usr/bin:/bin '
               '/usr/bin/python3 -m hermes_cli.kanban_native_remote ' +
               shlex.join([action, spec['state'], key]))
    with subprocess.Popen([WRAPPER, 'coding', '--', command], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True) as proc:
        output = bytearray()
        complete = threading.Event()

        def read():
            try:
                output.extend(proc.stdout.read(8193))
                if len(output) <= 8192:
                    complete.set()
                else:
                    os.killpg(proc.pid, signal.SIGKILL)
            except OSError:
                pass

        def write():
            try:
                with proc.stdin:
                    if payload:
                        proc.stdin.write(payload)
            except OSError:
                pass

        reader = threading.Thread(target=read, daemon=True)
        writer = threading.Thread(target=write, daemon=True)
        reader.start()
        writer.start()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            return None
        finally:
            reader.join(1)
            writer.join(1)
        if proc.returncode != 0 or not complete.is_set():
            return None
    from hermes_cli.kanban_native_worker import _unique_json_fields
    try:
        return json.loads(output, object_pairs_hook=_unique_json_fields)
    except (ValueError, RecursionError):
        return None


def execute_remote(conn, task, route, workspace, run_id, *, exchange=_exchange):
    budget = start_receipt(conn, task, run_id, route, workspace=workspace)
    if not 20 <= budget <= 90:
        kb.block_task(conn, task.id, expected_run_id=run_id, kind='transient',
                      reason='WSL pilot budget must be 20 to 90 seconds')
        return 1
    spec = route['remote_wsl']
    database = conn.execute('PRAGMA database_list').fetchone()[2]
    key = sha256(json.dumps([database, task.id, run_id, task.claim_lock]).encode()).hexdigest()
    placement = None
    action = 'execute'
    deadline = monotonic() + budget
    if 'project_entry' in spec:
        try:
            placement = _placement_request(conn,task,run_id,spec['project_entry'])
            response = exchange(spec,'place',key,json.dumps(placement).encode(),min(10,max(1,deadline-monotonic())))
            tree = _read_placement(response,placement,key)
            if _placement_request(conn,task,run_id,spec['project_entry']) != placement or deadline-monotonic() < 13:
                raise RouteRejected('WSL placement changed or exhausted budget')
            spec = dict(spec,worktree=tree,head=placement['base_head'])
            action = 'execute_placed'
        except (RouteRejected,OSError):
            kb.block_task(conn,task.id,expected_run_id=run_id,kind='transient',reason='WSL task placement could not be verified')
            return 1
    identity = dict(attempt=key, adapter=route['adapter'], requested_model=route['model'],
                    worktree=spec['worktree'], base_head=spec['head'])
    fields = ('adapter', 'provider', 'model', 'executable')
    request = {field: route[field] for field in fields}
    prompt = (f'Kanban task {task.id}: {task.title}\n\n{task.body or ""}\n\n'
              'Work only in the assigned workspace. Do not change provider, model or credentials.')
    request.update(timeout=int(deadline-monotonic())-12 if placement else budget-12,prompt=prompt)
    if placement:
        request = {'placement':placement,'execution':request}
    else:
        request.update(worktree=spec['worktree'],head=spec['head'])
    payload = json.dumps(request).encode()

    def record(kind, data):
        with kb.write_txn(conn):
            current = kb.get_task(conn, task.id)
            if (not current or current.current_run_id != run_id or current.status != 'running'
                    or current.claim_lock != task.claim_lock):
                return False
            kb._append_event(conn, task.id, kind, kb.redact_review_value(data), run_id=run_id)
            return True

    if not record('native_wsl_intent', identity):
        return 1
    # Only one submit. After a lost response, query the persisted key; never send the prompt again.
    try:
        result = exchange(spec, action, key, payload, max(1, deadline-monotonic()))
    except OSError:
        result = None
    reconcile_until = monotonic() + 15
    while True:
        if (isinstance(result, dict) and isinstance(result.get('status'), str) and result['status'] in TERMINAL
                and all(result.get(k) == v for k, v in identity.items())):
            status = result['status']
            code = result.get('exit_code')
            model = result.get('effective_model')
            changed = result.get('worktree_changed')
            if ((code is None or type(code) is int) and (model is None or model == route['model'])
                    and (changed is None or type(changed) is bool) and (status != 'completed' or code == 0)):
                break
        if monotonic() >= reconcile_until or not kb.heartbeat_claim(conn, task.id, claimer=task.claim_lock):
            kb.schedule_task(conn, task.id, expected_run_id=run_id,
                             reason='WSL result uncertain; reconcile native_wsl_intent before retry')
            return 1
        sleep(0.5)
        try:
            result = exchange(spec, 'lookup', key, None, max(1, min(5, reconcile_until-monotonic())))
        except OSError:
            result = None
    evidence = {}
    observed = result.get('pav128_check_py_pass')
    if route['adapter'] == 'codex' and status == 'completed' and type(observed) is bool:
        evidence['pav128_check_py_pass'] = observed
    if not record('native_finished', dict(identity, configured_adapter=route['adapter'], status=status,
                                         exit_code=code, effective_model=model, worktree_changed=changed,
                                         max_runtime_seconds=budget, **evidence)):
        return 1
    if status == 'completed':
        return 0 if kb.request_review(conn, task.id, expected_run_id=run_id,
                                      summary='WSL native worker finished; review the worktree changes') else 1
    kb.block_task(conn, task.id, expected_run_id=run_id, kind='transient',
                  reason='WSL native worker did not complete; inspect its recorded result')
    return 1

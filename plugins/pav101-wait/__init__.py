"""Opt-in PAV-101 wait wiring: native worker submit, Discord return, successor pickup.

No profile is armed by this module. Each mount requires a private, exact route policy.
The bundled durable_wait module must use the durable_wait=True native park seam.
"""
from contextlib import closing
import hmac
import json
import os
from pathlib import Path
import re
import sqlite3
import stat

from agent.delegation_context import owned_kanban_task
from hermes_constants import get_hermes_home
from .durable_wait import deliver_result, park

PREFIX = 'pav101-wait-return:'
KEY = re.compile(r'[a-zA-Z0-9_-]{1,80}\Z')
STORE = Path('/opt/data/profiles/operator-epics-staging/kanban-home')
FIELDS = {'task', 'tenant', 'worker', 'origin', 'actor', 'thread', 'guild', 'session'}


def _private(path, mode, check):
    s = path.lstat()
    if not check(s.st_mode) or stat.S_IMODE(s.st_mode) != mode or s.st_uid != os.geteuid():
        raise ValueError('non-private wait routing input')
    return s


def _open(path, pin, mode='rw'):
    def same():
        s = _private(path, 0o600, stat.S_ISREG)
        if s.st_nlink != 1 or (s.st_dev, s.st_ino) != pin:
            raise ValueError('wait board identity changed')
    same()
    conn = sqlite3.connect(path.as_uri() + '?mode=' + mode, uri=True, isolation_level=None, timeout=3)
    try:
        same()
        conn.execute('PRAGMA foreign_keys=ON')
        conn.row_factory = sqlite3.Row
        return conn
    except BaseException:
        conn.close()
        raise


def _live(conn, policy, env):
    run = env.get('HERMES_KANBAN_RUN_ID', '')
    lock = env.get('HERMES_KANBAN_CLAIM_LOCK', '')
    if not re.fullmatch(r'[1-9][0-9]{0,18}', run) or int(run) >= 2**63 or not lock:
        return None
    row = conn.execute('''SELECT t.claim_lock,r.claim_lock,COALESCE(g.generation,0)
        FROM tasks t JOIN task_runs r ON r.id=t.current_run_id AND r.task_id=t.id
        LEFT JOIN task_owner_generations g ON g.task_id=t.id
        WHERE t.id=? AND t.status='running' AND t.tenant=? AND t.assignee=?
          AND r.id=? AND r.profile=? AND r.status='running' AND r.ended_at IS NULL''',
        (policy['task'], policy['tenant'], policy['worker'], int(run), policy['worker'])).fetchone()
    if not row or any(not isinstance(x, str) or not hmac.compare_digest(x, lock) for x in row[:2]):
        return None
    return int(run), row[2], lock


def _payload(value):
    return isinstance(value, str) and 1 <= len(value.encode('utf-8')) <= 2048


def _bind(policy, run, generation):
    return dict(task=policy['task'], run=run, tenant=policy['tenant'], owner=policy['worker'],
                generation=generation, origin=policy['origin'])


def submit(conn, policy, env, args):
    if type(args) is not dict or set(args) != {'request', 'payload'}:
        return 'refused'
    request, payload = args['request'], args['payload']
    if not isinstance(request, str) or not KEY.fullmatch(request) or not _payload(payload):
        return 'refused'
    live = _live(conn, policy, env)
    if live is None:
        run, lock = env.get('HERMES_KANBAN_RUN_ID', ''), env.get('HERMES_KANBAN_CLAIM_LOCK', '')
        if not re.fullmatch(r'[1-9][0-9]{0,18}', run) or int(run) >= 2**63 or not lock:
            return 'refused'
        # A racing retry may see the first transaction's closed claim. It can
        # only read the same receipt while that exact wait remains pending.
        row = conn.execute('''SELECT r.claim_lock,w.payload FROM orchestration_waits w
            JOIN tasks t ON t.id=w.task JOIN task_runs r ON r.id=w.run AND r.task_id=t.id
            LEFT JOIN task_owner_generations g ON g.task_id=t.id
            WHERE w.request=? AND w.task=? AND w.run=? AND w.tenant=? AND w.owner=? AND w.origin=?
              AND w.state='pending' AND t.status='blocked' AND t.current_run_id IS NULL
              AND t.assignee=w.owner AND t.tenant=w.tenant AND COALESCE(g.generation,0)=w.generation
              AND r.status='blocked' AND r.profile=w.owner''',
            (request, policy['task'], int(run), policy['tenant'], policy['worker'], policy['origin'])).fetchone()
        return 'duplicate' if row and isinstance(row[0], str) and hmac.compare_digest(row[0], lock) and row[1] == payload else 'refused'
    run, generation, lock = live
    return park(conn, **_bind(policy, run, generation), request=request, payload=payload, claim_lock=lock)


def receive(conn, policy, request, payload):
    row = conn.execute('''SELECT run,generation FROM orchestration_waits
        WHERE task=? AND tenant=? AND owner=? AND origin=? AND request=?''',
        (policy['task'], policy['tenant'], policy['worker'], policy['origin'], request)).fetchone()
    if row is None:
        return 'refused'
    return deliver_result(conn, **_bind(policy, *row), request=request, payload=payload)


def successor(conn, policy, env):
    live = _live(conn, policy, env)
    if live is None:
        return None
    run, generation, _ = live
    row = conn.execute('''SELECT o.payload FROM orchestration_waits w
        JOIN orchestration_outbox o ON o.request=w.receipt AND o.origin=w.origin
        WHERE w.task=? AND w.tenant=? AND w.owner=? AND w.generation=? AND w.origin=?
          AND w.state='returned' AND o.landing='ready'
          AND w.run=(SELECT max(id) FROM task_runs WHERE task_id=w.task AND id<?)''',
        (policy['task'], policy['tenant'], policy['worker'], generation, policy['origin'], run)).fetchone()
    return row[0] if row else None


def _unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate wait policy field')
        result[key] = value
    return result


def register(ctx):
    home = Path(get_hermes_home())
    policyfile = home/'pav101-wait-policy.json'
    if not policyfile.exists():
        return
    try:
        fd = os.open(policyfile, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as f:
            st = os.fstat(f.fileno())
            if not stat.S_ISREG(st.st_mode) or stat.S_IMODE(st.st_mode) != 0o600 or st.st_uid != os.geteuid():
                return
            raw = f.read(4097)
        if len(raw) > 4096:
            return
        policy = json.loads(raw, object_pairs_hook=_unique_fields)
        if type(policy) is not dict or set(policy) != FIELDS or not all(isinstance(v, str) and 0 < len(v) <= 256 for v in policy.values()):
            return
        if not re.fullmatch(r't_[0-9a-f]+', policy['task']) or not policy['tenant'].startswith('pav101-'):
            return
        if policy['worker'] not in {'operator', 'coding'} or policy['origin'] != 'pav101-staging-discord':
            return
        if not all(re.fullmatch(r'[0-9]{16,22}', policy[k]) for k in ('actor', 'guild', 'thread')):
            return
        board = STORE/'kanban'/'boards'/'pav101-wait'/'kanban.db'
        if board.resolve() != board:
            return
        _private(board.parent, 0o700, stat.S_ISDIR)
        st = _private(board, 0o600, stat.S_ISREG)
        pin = st.st_dev, st.st_ino
        with closing(_open(board, pin, 'ro')) as c:
            if not c.execute("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name='orchestration_pending_guard'").fetchone():
                return
    except (OSError, ValueError, sqlite3.Error):
        return

    def worker():
        from hermes_cli.kanban_db import kanban_db_path
        return (owned_kanban_task() == policy['task'] and get_hermes_home() == home
                and kanban_db_path().resolve() == board)

    def handle(args, **_):
        result = 'refused'
        try:
            if worker():
                with closing(_open(board, pin)) as c:
                    result = submit(c, policy, os.environ, args)
        except (OSError, ValueError, sqlite3.Error):
            pass
        return json.dumps({'status': result})

    def pickup(*, user_message, is_first_turn, platform, parent_session_id, **_):
        if is_first_turn is not True or platform != 'cli' or parent_session_id or user_message != f"work kanban task {policy['task']}":
            return
        try:
            if worker():
                with closing(_open(board, pin, 'ro')) as c:
                    value = successor(c, policy, os.environ)
                if value is not None:
                    return {'context': json.dumps({'orchestration_result': value}, ensure_ascii=False)}
        except (OSError, ValueError, sqlite3.Error):
            return

    async def return_hook(**event):
        import asyncio
        source, text = event.get('source'), event.get('text')
        if (event.get('platform') != 'discord' or type(source) is not dict or source.get('thread_id') != policy['thread']
                or not isinstance(text, str) or not text.startswith(PREFIX)):
            return
        refused = {'action': 'handled', 'reply': 'Return refused.'}
        if (get_hermes_home() != home or event.get('session_key') != policy['session']
                or source.get('chat_id') != policy['thread'] or source.get('scope_id') != policy['guild']
                or source.get('user_id') != policy['actor'] or source.get('is_bot') is not False
                or source.get('via_relay') is not False or not event.get('message_id')):
            return refused
        try:
            request, payload = text[len(PREFIX):].split(':', 1)
            if not KEY.fullmatch(request) or not _payload(payload):
                return refused
            def commit():
                with closing(_open(board, pin)) as c:
                    return receive(c, policy, request, payload)
            result = await asyncio.to_thread(commit)
            if result in {'committed', 'duplicate'}:
                return {'action': 'handled', 'reply': 'Return confirmed.'}
        except (OSError, ValueError, sqlite3.Error):
            pass
        return refused

    if home == STORE.parent:
        ctx.register_hook('post_gateway_admission', return_hook)
    if home == STORE.parent.parent / policy['worker']:
        ctx.register_tool(name='pav101_wait_submit', toolset='pav101_wait', handler=handle,
            schema={'description': 'Submit an exact request from the assigned staging worker and park its current run.',
                    'parameters': {'type': 'object', 'properties': {'request': {'type': 'string'}, 'payload': {'type': 'string'}},
                                   'required': ['request', 'payload'], 'additionalProperties': False}})
        ctx.register_hook('pre_llm_call', pickup)

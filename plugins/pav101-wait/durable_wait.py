"""Staged board-local wait protocol. Bindings must be authenticated upstream.

Install only on an isolated compatibility board. No transport or public
cancellation endpoint is provided by this candidate.
"""
from hermes_cli import kanban_db as board


_WAIT_DDL = '''CREATE TABLE {table} (
            request TEXT PRIMARY KEY NOT NULL,
            task TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
            run INTEGER NOT NULL UNIQUE REFERENCES task_runs(id) ON DELETE RESTRICT,
            tenant TEXT NOT NULL, owner TEXT NOT NULL,
            generation INTEGER NOT NULL CHECK(generation >= 0),
            origin TEXT NOT NULL, payload TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('pending','returned','cancelled')),
            receipt TEXT REFERENCES orchestration_outbox(request) DEFERRABLE INITIALLY DEFERRED,
            CHECK((state IN ('pending','cancelled') AND receipt IS NULL) OR
                  (state='returned' AND receipt IS NOT NULL AND receipt=request))
        )'''
_INDEX_DDL = '''CREATE UNIQUE INDEX IF NOT EXISTS orchestration_pending_task
            ON orchestration_waits(task) WHERE state='pending' '''
_GUARD_DDL = '''CREATE TRIGGER IF NOT EXISTS orchestration_pending_guard
            BEFORE UPDATE OF status, assignee, tenant, current_run_id ON tasks
            WHEN (NEW.status IS NOT 'blocked' OR NEW.assignee IS NOT OLD.assignee
                  OR NEW.tenant IS NOT OLD.tenant OR NEW.current_run_id IS NOT NULL)
             AND EXISTS (SELECT 1 FROM orchestration_waits WHERE task=OLD.id AND state='pending')
            BEGIN SELECT RAISE(ABORT,'orchestration wait pending'); END'''


def install(conn):
    _require_fk(conn)
    with board.write_txn(conn):
        conn.execute(_WAIT_DDL.format(table='IF NOT EXISTS orchestration_waits'))
        conn.execute(_INDEX_DDL)
        conn.execute('''CREATE TABLE IF NOT EXISTS orchestration_outbox (
            request TEXT PRIMARY KEY NOT NULL REFERENCES orchestration_waits(request) ON DELETE RESTRICT,
            origin TEXT NOT NULL, payload TEXT NOT NULL, landing TEXT NOT NULL
        )''')
        conn.execute(_GUARD_DDL)


def _verify_migration(conn):
    if conn.execute('PRAGMA foreign_key_check').fetchone() is not None:
        raise RuntimeError('orchestration migration failed foreign-key validation')
    if [r[0] for r in conn.execute('PRAGMA integrity_check')] != ['ok']:
        raise RuntimeError('orchestration migration failed integrity validation')


def migrate_v1(conn):
    """Explicit fixture-only upgrade; use a dedicated idle connection with a backup."""
    _require_fk(conn)
    if conn.in_transaction:
        raise RuntimeError('orchestration migration requires an idle connection')
    current = _WAIT_DDL.format(table='orchestration_waits')
    old = current.replace("'pending','returned','cancelled'", "'pending','returned'").replace(
        "state IN ('pending','cancelled') AND", "state='pending' AND")
    conn.execute('PRAGMA foreign_keys=OFF')
    try:
        with board.write_txn(conn):
            row = conn.execute("SELECT sql FROM sqlite_schema WHERE type='table' AND name='orchestration_waits'").fetchone()
            sql = row[0] if row is not None else None
            if sql in (current, _WAIT_DDL.format(table='"orchestration_waits"')):
                return False
            if sql != old:
                raise RuntimeError('unrecognized orchestration wait schema')
            # Never discard a custom trigger or index attached to the old table.
            objects = dict(conn.execute("SELECT name,sql FROM sqlite_schema WHERE tbl_name='orchestration_waits' AND sql IS NOT NULL"))
            guard = conn.execute("SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='orchestration_pending_guard'").fetchone()
            if (set(objects) != {'orchestration_waits', 'orchestration_pending_task'}
                    or objects['orchestration_pending_task'].strip() != _INDEX_DDL.replace('IF NOT EXISTS ', '').strip()
                    or guard is None
                    or guard[0] != _GUARD_DDL.replace('IF NOT EXISTS ', '')):
                raise RuntimeError('unrecognized orchestration wait schema objects')
            conn.execute(_WAIT_DDL.format(table='orchestration_waits_v2'))
            conn.execute('INSERT INTO orchestration_waits_v2 SELECT * FROM orchestration_waits ORDER BY rowid')
            conn.execute('DROP TRIGGER orchestration_pending_guard')
            conn.execute('DROP TABLE orchestration_waits')
            conn.execute('ALTER TABLE orchestration_waits_v2 RENAME TO orchestration_waits')
            conn.execute(_INDEX_DDL)
            conn.execute(_GUARD_DDL)
            _verify_migration(conn)
        return True
    finally:
        conn.execute('PRAGMA foreign_keys=ON')
        _require_fk(conn)


class _Stop(Exception):
    pass


def _require_fk(conn):
    if conn.execute('PRAGMA foreign_keys').fetchone()[0] != 1:
        raise RuntimeError('orchestration wait requires SQLite foreign keys')


def _valid(task, run, tenant, owner, generation, origin, request, payload):
    return (type(run) is int and run > 0 and type(generation) is int and generation >= 0
            and all(type(v) is str and bool(v) for v in (task, tenant, owner, origin, request))
            and type(payload) is str)


def _matches_board(conn, task, run, tenant, owner, generation):
    row = conn.execute('''SELECT t.status, t.current_run_id, t.tenant, t.assignee,
                COALESCE(g.generation,0), r.task_id, r.profile, r.status
            FROM tasks t LEFT JOIN task_owner_generations g ON g.task_id=t.id
            JOIN task_runs r ON r.id=? WHERE t.id=?''', (run, task)).fetchone()
    return row is not None and tuple(row) == ('blocked', None, tenant, owner, generation, task, owner, 'blocked')


def _existing(conn, request):
    row = conn.execute('''SELECT task,run,tenant,owner,generation,origin,payload,state
        FROM orchestration_waits WHERE request=?''', (request,)).fetchone()
    return tuple(row) if row is not None else ()


def park(conn, *, task, run, tenant, owner, generation, origin, request, payload, claim_lock=None):
    _require_fk(conn)
    if not _valid(task, run, tenant, owner, generation, origin, request, payload):
        return 'refused'
    binding = (task, run, tenant, owner, generation, origin)

    def stage(c, closed_run):
        if closed_run != run or not _matches_board(c, *binding[:-1]):
            raise _Stop('refused')
        # Park clears the card lock but retains it on the closed run. Refusing
        # here rolls back the entire park, not just the wait insertion.
        if claim_lock is not None and c.execute(
                'SELECT 1 FROM task_runs WHERE id=? AND task_id=? AND claim_lock=?',
                (run, task, claim_lock)).fetchone() is None:
            raise _Stop('refused')
        cursor = c.execute('''INSERT INTO orchestration_waits
            (request,task,run,tenant,owner,generation,origin,payload,state)
            VALUES (?,?,?,?,?,?,?,?,'pending') ON CONFLICT DO NOTHING''', (request, *binding, payload))
        if cursor.rowcount != 1:
            raise _Stop('refused')

    try:
        if board.block_task(conn, task, kind='transient', expected_run_id=run, on_park=stage, durable_wait=True):
            return 'committed'
    except _Stop as exc:
        return str(exc)
    return 'duplicate' if _existing(conn, request)[:7] == (*binding, payload) else 'refused'


def cancel_wait(conn, *, task, run, tenant, owner, generation, origin, request):
    """Cancel a wait using an upstream-authorized binding; do not resume the task."""
    _require_fk(conn)
    if not _valid(task, run, tenant, owner, generation, origin, request, ''):
        return 'refused'
    binding = (task, run, tenant, owner, generation, origin)
    with board.write_txn(conn):
        prior = _existing(conn, request)
        if prior[:6] != binding:
            return 'refused'
        if prior[7] == 'cancelled':
            return 'duplicate'
        if prior[7] != 'pending' or not _matches_board(conn, *binding[:-1]):
            return 'refused'
        updated = conn.execute("UPDATE orchestration_waits SET state='cancelled' WHERE request=? AND state='pending'", (request,))
        if updated.rowcount != 1:
            raise RuntimeError('cancellation did not update the pending wait')
        board._append_event(conn, task, 'orchestration_wait_cancelled', {'request': request}, run_id=run)
        return 'committed'


def deliver_result(conn, *, task, run, tenant, owner, generation, origin, request, payload, project_result=None):
    """Commit a return; optional internal projection must only write to this DB."""
    _require_fk(conn)
    if not _valid(task, run, tenant, owner, generation, origin, request, payload):
        return 'refused'
    binding = (task, run, tenant, owner, generation, origin)

    def guard(c):
        prior = _existing(c, request)
        if prior[:6] != binding:
            raise _Stop('refused')
        if prior[7] == 'returned':
            row = c.execute('SELECT origin,payload FROM orchestration_outbox WHERE request=?', (request,)).fetchone()
            raise _Stop('duplicate' if row is not None and tuple(row) == (origin,payload) else 'refused')
        if prior[7] != 'pending' or not _matches_board(c, *binding[:-1]):
            raise _Stop('refused')
        c.execute("UPDATE orchestration_waits SET state='returned',receipt=request WHERE request=?", (request,))

    def stage(c, landing):
        c.execute('INSERT INTO orchestration_outbox VALUES (?,?,?,?)', (request,origin,payload,landing))
        if project_result is not None:
            project_result(c, task, payload)

    try:
        # If UPDATE is a no-op, the deferred receipt FK rejects the commit and
        # the Hermes transaction helper rolls the guard's change back.
        if not board.unblock_task(conn, task, guard=guard, on_resume=stage):
            raise RuntimeError('proved wait did not resume')
    except _Stop as exc:
        return str(exc)
    return 'committed'

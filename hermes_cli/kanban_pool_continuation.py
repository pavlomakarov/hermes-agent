"""Managed pool continuation candidate. Internal callers supply authorized transport and owner guard."""
import json
import re
import time
from hermes_cli import kanban_db as kb
from hermes_cli.kanban_managed_pool import _receipt, _call, _job_id, PoolRejected

ON_MISSING = "Return no native review mutation; keep the exact task scheduled and report the absent/uncertain result-read permission or receipt. Never submit or create a replacement."


async def read_exact_result(session, job_id):
    """One bounded read through an already-authenticated managed MCP session."""
    job = _job_id(job_id)
    return await _call(session, "result", {"job_id": job, "max_chars": 0})

REASON = 'Reconcile the recorded OpenCode job or submit key; do not resubmit'


def record_job(conn, task, run, *, job, key, model, worktree, head):
    if not isinstance(job,str) or not re.fullmatch(r'[a-f0-9]{32}',job):
        raise PoolRejected('invalid external job ID')
    with kb.write_txn(conn):
        now = int(time.time())
        row = conn.execute('''SELECT t.id FROM tasks t JOIN task_runs r ON r.id=t.current_run_id AND r.task_id=t.id
            WHERE t.id=? AND r.id=? AND t.status='running' AND r.status='running' AND r.ended_at IS NULL
            AND t.claim_lock=? AND r.claim_lock=t.claim_lock AND t.claim_expires>=? AND r.claim_expires>=?''', (task.id,run,task.claim_lock,now,now)).fetchone()
        if not row: raise PoolRejected('external job owner no longer holds the claim')
        data = dict(job_id=job,idempotency_key=key,model=model,worktree=worktree,base_head=head)
        prior = _latest(conn,task.id,run,'native_pool_job')
        if prior:
            if json.loads(prior['payload']) != data: raise PoolRejected('external job identity changed')
            return
        kb._append_event(conn,task.id,'native_pool_job',data,run_id=run)


def _latest(conn,task,run,kind):
    return conn.execute('SELECT id,payload FROM task_events WHERE task_id=? AND run_id=? AND kind=? ORDER BY id DESC LIMIT 1',(task,run,kind)).fetchone()


class StaleWait(Exception):
    pass


def _binding(conn, task, run):
    parked = _latest(conn,task,run,'scheduled')
    job = _latest(conn,task,run,'native_pool_job')
    row = kb.get_task(conn,task)
    latest = conn.execute("SELECT id FROM task_events WHERE task_id=? AND kind IN ('scheduled','unblocked','claimed','review_requested') ORDER BY id DESC LIMIT 1",(task,)).fetchone()
    if (not row or row.status!='scheduled' or row.current_run_id is not None or row.claim_lock
        or not parked or not job or parked['id']<=job['id'] or not latest or latest[0]!=parked['id']
        or json.loads(parked['payload']).get('reason')!=REASON):
        raise StaleWait()
    return (parked['id'],job['id'],json.loads(job['payload']))


async def resume_for_review(conn, task, run, *, session, authorize):
    """Read exactly one job and move to review, not ready (which could resubmit).

    The session and side-effect-free authorization check come from the control
    plane, never from task data. Caller owns polling on live/unavailable.
    """
    try:
        principal = authorize(conn,task)
        if not principal:
            return False
        binding = _binding(conn,task,run)
        data = binding[2]
        response = await read_exact_result(session, data['job_id'])
        status = _receipt(response,data['job_id'],data['model'],data['worktree'],data['base_head'])
        if status!='completed' or type(response.get('exit_code')) is not int or response['exit_code']!=0:
            return False
        def guard(c):
            actor = authorize(c,task)
            if actor!=principal or _binding(c,task,run)!=binding:
                raise StaleWait()
            return actor
        return kb.request_review(conn,task,summary='Existing external result: verify effective model, diff and tests; do not resubmit',scheduled_guard=guard)
    except (StaleWait,PoolRejected,KeyError,ValueError,TypeError):
        return False

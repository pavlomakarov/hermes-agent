"""Transaction-bound, immutable recovery receipts and dispatcher-consumed wake outbox."""
import ast
import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from agent.estop import is_engaged
from hermes_cli import kanban_db as kb
from hermes_cli.kanban_db_dispatch import check_respawn_guard
from hermes_cli.kanban_recovery.workspace import preflight
from hermes_cli.profiles import profile_exists
from persistence.core.errors import AuthorityRefusal


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


@contextmanager
def board_connection(board, *, dry_run):
    kb._require_slug(board)
    path = kb.kanban_db_path(board=board).resolve()
    # No board creation or migration on an ingress, especially a preview.
    if not path.is_file() or kb.read_board_metadata(board).get("archived"):
        raise AuthorityRefusal("not_found")
    conn = sqlite3.connect(path.as_uri() + ("?mode=ro" if dry_run else "?mode=rw"), uri=True,
                           isolation_level=None, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        yield conn, str(path)
    finally:
        conn.close()


def _rows(conn, sql, args):
    return [dict(row) for row in conn.execute(sql, args)]


def _snapshot(conn, task_id):
    task = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
    if task is None:
        raise AuthorityRefusal("not_found")
    links = _rows(conn, "SELECT * FROM task_links WHERE parent_id=? OR child_id=? ORDER BY parent_id,child_id",
                  (task_id, task_id))
    neighbors = sorted({link[key] for link in links for key in ("parent_id", "child_id")} - {task_id})
    return {
        "task": dict(task), "links": links,
        "neighbors": [dict(conn.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()) for tid in neighbors],
        "runs": _rows(conn, "SELECT * FROM task_runs WHERE task_id=? ORDER BY id", (task_id,)),
        "events": _rows(conn, "SELECT * FROM task_events WHERE task_id=? ORDER BY id", (task_id,)),
        "comments": _rows(conn, "SELECT * FROM task_comments WHERE task_id=? ORDER BY id", (task_id,)),
    }


def _idle(conn, task):
    if (task["current_run_id"] is not None or task["claim_lock"] is not None
            or task["worker_pid"] is not None or task["claim_expires"] is not None
            or conn.execute("SELECT 1 FROM task_runs WHERE task_id=? AND ended_at IS NULL",
                            (task["id"],)).fetchone()):
        raise AuthorityRefusal("live_run")


def _canonical_path(value):
    if not isinstance(value, str) or any(ord(c) < 32 for c in value):
        return None
    path = Path(value)
    try:
        # Do not normalize traversal, redundant separators or symlink aliases into evidence.
        if path.is_absolute() and str(path) == value and str(path.resolve()) == value:
            return path
    except (OSError, RuntimeError):
        return None
    return None


def _legacy_allocator_failure(task, run, metadata, events):
    prefix = "workspace: [Errno 13] Permission denied: "
    if not run["error"].startswith(prefix):
        return False
    literal = run["error"][len(prefix):]
    try:
        failed = ast.literal_eval(literal)
    except (ValueError, SyntaxError):
        return False
    # One complete Python OSError filename, not prose, multiple paths or a truncated message.
    if not isinstance(failed, str) or repr(failed) != literal:
        return False
    saved, failed = _canonical_path(task["workspace_path"]), _canonical_path(failed)
    failures = metadata.get("failures")
    keys = {"failures", "retry_status"}
    if run["outcome"] == "gave_up":
        keys |= {"trigger_outcome", "effective_limit", "limit_source"}
    if (saved is None or failed is None or (failed != saved and failed not in saved.parents)
            or type(failures) is not int or failures <= 0
            or failures != task["consecutive_failures"] or set(metadata) != keys):
        return False
    claimed = any(e["kind"] == "claimed"
                  and kb._json_dict(e["payload"]).get("lock") == run["claim_lock"]
                  and run["claim_lock"] is not None for e in events)
    recorded = any(e["kind"] == run["outcome"]
                   and kb._json_dict(e["payload"]) == {"error": run["error"], **metadata}
                   for e in events)
    return claimed and recorded


def _workspace_failure(snapshot):
    task, runs = snapshot["task"], snapshot["runs"]
    if not runs:
        raise AuthorityRefusal("workspace_failure_required")
    run = runs[-1]
    error = run["error"]
    metadata = kb._json_dict(run["metadata"])
    evidence = metadata.get("workspace_failure")
    expected = {"kind": "dir", "path": task["workspace_path"]}
    if (task["workspace_kind"] != "dir" or not task["workspace_path"]
            or not isinstance(error, str) or not error.startswith("workspace: ")
            or error != task["last_failure_error"]
            or run["outcome"] not in ("spawn_failed", "gave_up")
            or (run["outcome"] == "gave_up" and metadata.get("trigger_outcome") != "spawn_failed")
            or metadata.get("retry_status") != "ready"
            or run["status"] != run["outcome"] or run["ended_at"] is None
            or run["worker_pid"] is not None or run["worker_started_at"] is not None
            or (evidence is not None and evidence != expected)):
        raise AuthorityRefusal("workspace_failure_required")
    if run["profile"] != task["assignee"]:
        raise AuthorityRefusal("workspace_failure_required")
    events = [e for e in snapshot["events"] if e["run_id"] == run["id"]]
    if evidence is None and not _legacy_allocator_failure(task, run, metadata, events):
        raise AuthorityRefusal("workspace_failure_required")
    # Older dispatchers did not include workspace_failure metadata. Their exact-run
    # allocator error AND matching failure event still distinguish this from an
    # executor/auth failure; a bare task stamp or a prose comment never qualifies.
    recorded = any(e["run_id"] == run["id"] and e["kind"] == run["outcome"]
                   and kb._json_dict(e["payload"]).get("error") == error
                   for e in snapshot["events"])
    if not recorded:
        raise AuthorityRefusal("workspace_failure_required")
    # A failed allocator never reached an executor. Missing evidence is not an auth override.
    if any(e["run_id"] == run["id"] and e["kind"] in (
            "spawned", "worker_bound", "owner_admitted", "native_reserved", "native_wsl_intent")
           for e in snapshot["events"]):
        raise AuthorityRefusal("workspace_failure_required")


def _eligible(conn, action, snapshot, expected_run_id):
    task, runs = snapshot["task"], snapshot["runs"]
    _idle(conn, task)
    if (runs[-1]["id"] if runs else None) != expected_run_id:
        raise AuthorityRefusal("stale_state")
    if not task["assignee"] or task["block_kind"] or kb._has_sticky_block(conn, task["id"]):
        raise AuthorityRefusal("ineligible")
    if not profile_exists(task["assignee"]) or kb._claim_paused(conn) or is_engaged():
        raise AuthorityRefusal("dispatch_ineligible")
    if not kb._parents_satisfied(conn, task["id"]):
        raise AuthorityRefusal("prerequisites_unsatisfied")
    if any(n["tenant"] != task["tenant"] for n in snapshot["neighbors"]):
        raise AuthorityRefusal("ineligible")
    # Never re-gate, interrupt or rewrite another card via this narrow ingress.
    if any(link["parent_id"] == task["id"] for link in snapshot["links"]):
        raise AuthorityRefusal("unsafe_edges")
    guard = check_respawn_guard(conn, task["id"])
    if action == "reopen":
        if task["status"] != "done" or guard not in (None, "recent_success"):
            raise AuthorityRefusal("ineligible")
    else:
        if task["status"] not in ("ready", "blocked") or guard not in (None, "blocker_auth"):
            raise AuthorityRefusal("ineligible")
        _workspace_failure(snapshot)


def _receipt(conn, request_id):
    exists = conn.execute("SELECT 1 FROM sqlite_schema WHERE name='kanban_recovery_requests'").fetchone()
    return (conn.execute("SELECT * FROM kanban_recovery_requests WHERE request_id=?", (request_id,)).fetchone()
            if exists else None)


@contextmanager
def _transaction(conn, dry_run):
    if not dry_run:
        with kb.write_txn(conn):
            yield
        return
    conn.execute("BEGIN")
    try:
        yield
    finally:
        conn.rollback()


def recover(conn, *, action, actor, database, params, admit):
    """Preview reads only; confirmation repeats all checks under BEGIN IMMEDIATE."""
    dry_run = params["dry_run"]
    binding = {**params, "action": action, "actor": actor, "database": database}
    binding.pop("dry_run")
    binding.pop("expected_state", None)
    # Read transaction gives the preview one consistent snapshot too.
    with _transaction(conn, dry_run):
        admit()
        prior = _receipt(conn, params["request_id"])
        request = _json({**binding, "expected_state": params.get("expected_state")})
        if prior:
            if prior["request"] != request:
                raise AuthorityRefusal("request_conflict")
            result = json.loads(prior["result"])
        else:
            snapshot = _snapshot(conn, params["task_id"])
            if snapshot["task"]["tenant"] != params["tenant"]:
                raise AuthorityRefusal("not_found")
            _eligible(conn, action, snapshot, params["expected_run_id"])
            state = hashlib.sha256(_json([binding, snapshot]).encode()).hexdigest()
            if not dry_run and params.get("expected_state") != state:
                raise AuthorityRefusal("stale_state")
            if action == "workspace_retry":
                preflight(kb.get_task(conn, params["task_id"]), params["board"], allocate=not dry_run)
            result = {"task_id": params["task_id"], "action": action, "status": "ready",
                      "expected_state": state, "applied": not dry_run}
            if not dry_run:
                _apply(conn, snapshot["task"], params, action, actor, request, result)
        return result


def _apply(conn, old, params, action, actor, request, result):
    conn.execute("""CREATE TABLE IF NOT EXISTS kanban_recovery_requests (
        request_id TEXT PRIMARY KEY, request TEXT NOT NULL, result TEXT NOT NULL,
        task_id TEXT NOT NULL, wake_consumed INTEGER NOT NULL DEFAULT 0)""")
    if action == "workspace_retry":
        changes = "workspace_kind='scratch', workspace_path=NULL, consecutive_failures=0, last_failure_error=NULL"
    else:
        changes = "completed_at=NULL"
    updated = conn.execute(f"""UPDATE tasks SET status='ready', {changes}
        WHERE id=? AND status=? AND current_run_id IS NULL AND claim_lock IS NULL AND worker_pid IS NULL""",
                           (old["id"], old["status"]))
    if updated.rowcount != 1:
        raise AuthorityRefusal("stale_state")
    new = dict(conn.execute("SELECT * FROM tasks WHERE id=?", (old["id"],)).fetchone())
    changed = [key for key in old if old[key] != new[key]]
    kb._append_event(conn, old["id"], "status", {
        "action": action, "actor": actor, "reason": params["reason"], "request_id": params["request_id"],
        "previous_status": old["status"], "status": "ready", "expected_run_id": params["expected_run_id"],
        "old": {key: old[key] for key in changed}, "new": {key: new[key] for key in changed},
    })
    conn.execute("INSERT INTO kanban_recovery_requests(request_id,request,result,task_id) VALUES(?,?,?,?)",
                 (params["request_id"], request, _json(result), old["id"]))

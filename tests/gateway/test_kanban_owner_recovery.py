"""Synthetic-board public ingress contracts for owner-gated same-card recovery."""
import asyncio
import json
import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from gateway.owner_identity import host_owner_subject
from gateway.session_authority import SessionAuthority
from gateway.session_controls import AuthorityConnection
from hermes_cli import kanban_db as kb, kanban_db_connect as kbc, kanban_db_dispatch as dispatch
from hermes_cli import kanban_db_notify as notify, kanban_db_workspace as workspace
from persistence_assembly import open_persistence, profile_scope
from persistence.core.errors import AuthorityRefusal


@pytest.fixture
def board(tmp_path, monkeypatch):
    home = tmp_path / "owner"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    with open_persistence(profile_scope(home=home)) as store:
        conn = kbc.connect(board="default")
        epoch = store.runtime.begin_epoch(instance_id="test")
        authority = SessionAuthority(SimpleNamespace(_draining=False), profile_id=str(home),
                                     instance_id="test", epoch=epoch, persistence=store)
        identity = {"user_id": host_owner_subject(), "provider": "local", "native_bootstrap": True,
                    "profile_id": str(home), "instance_id": "test",
                    "capabilities": ["session:read", "session:submit", "session:control"]}
        owner = AuthorityConnection(authority, object(), identity, operator=True)
        yield SimpleNamespace(conn=conn, owner=owner, home=home, identity=identity, authority=authority)
        conn.close()


async def rpc(board, action, params, connection=None):
    return await (connection or board.owner).dispatch(
        {"jsonrpc": "2.0", "id": 1, "method": f"kanban.{action}", "params": params})


def seed(board, action):
    stale = board.home / "old-dir"
    task = kb.create_task(board.conn, title="Synthetic recovery target", body="Keep this specification.",
                          assignee="default", tenant="tenant-a", workspace_kind="dir" if action == "workspace_retry" else "scratch",
                          workspace_path=str(stale) if action == "workspace_retry" else None)
    if action == "reopen":
        claimed = kb.claim_task(board.conn, task)
        assert claimed
        assert kb.complete_task(board.conn, task, result="Synthetic completion", expected_run_id=claimed.current_run_id)
    else:
        original = workspace.resolve_workspace
        try:
            def fail(*args, **kwargs):
                raise PermissionError(f"synthetic filesystem permission denied: {args[0].workspace_path!r}")
            workspace.resolve_workspace = fail
            result = dispatch.dispatch_once(board.conn, spawn_fn=lambda *a, **k: pytest.fail("allocator failed"),
                                            board="default", failure_limit=1)
            assert result.auto_blocked == [task]
        finally:
            workspace.resolve_workspace = original
    run_id = board.conn.execute("SELECT MAX(id) FROM task_runs WHERE task_id=?", (task,)).fetchone()[0]
    return {"board": "default", "tenant": "tenant-a", "task_id": task, "request_id": "recovery-1",
            "reason": "Owner requests a new attempt", "expected_run_id": run_id, "dry_run": True,
            **({"workspace_kind": "scratch"} if action == "workspace_retry" else {})}


def dump(conn):
    return list(conn.iterdump())


async def confirm_params(board, action, params):
    response = await rpc(board, action, params)
    assert "result" in response, response
    return {**params, "dry_run": False, "expected_state": response["result"]["expected_state"]}


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["reopen", "workspace_retry"])
async def test_preview_confirm_preserve_and_dispatch_notify(board, action):
    params = seed(board, action)
    tid = params["task_id"]
    notify.add_notify_sub(board.conn, task_id=tid, platform="telegram", chat_id="synthetic", notifier_profile="default")
    old = dict(board.conn.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone())
    runs = [tuple(r) for r in board.conn.execute("SELECT * FROM task_runs ORDER BY id")]
    events = [tuple(r) for r in board.conn.execute("SELECT * FROM task_events ORDER BY id")]
    subs = [tuple(r) for r in board.conn.execute("SELECT * FROM kanban_notify_subs")]
    before = dump(board.conn)
    confirmed = await confirm_params(board, action, params)
    assert dump(board.conn) == before
    assert not (board.home / "kanban" / "workspaces" / tid).exists()
    response = await rpc(board, action, confirmed)
    assert response["result"]["applied"] is True, response
    assert await rpc(board, action, confirmed) == response
    new = dict(board.conn.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone())
    changed = {"status", "completed_at"} if action == "reopen" else {
        "status", "workspace_kind", "workspace_path", "consecutive_failures", "last_failure_error"}
    assert {k: v for k, v in old.items() if k not in changed} == {k: v for k, v in new.items() if k not in changed}
    assert [tuple(r) for r in board.conn.execute("SELECT * FROM task_runs ORDER BY id")] == runs
    assert [tuple(r) for r in board.conn.execute("SELECT * FROM task_events ORDER BY id")][:len(events)] == events
    assert [tuple(r) for r in board.conn.execute("SELECT * FROM kanban_notify_subs")] == subs
    audit = json.loads(board.conn.execute("SELECT payload FROM task_events WHERE kind='status' ORDER BY id DESC LIMIT 1").fetchone()[0])
    assert audit["actor"] == host_owner_subject() and audit["reason"] == params["reason"]
    assert audit["old"]["status"] == old["status"] and audit["new"]["status"] == "ready"
    if action == "workspace_retry":
        assert new["workspace_path"] is None and new["workspace_kind"] == "scratch"
        assert not (board.home / "old-dir").exists()
        assert audit["old"]["workspace_path"] == old["workspace_path"]
        assert audit["new"]["workspace_path"] is None
    assert not board.conn.execute("SELECT 1 FROM task_events WHERE kind='recovery_wake'").fetchone()
    spawned = []
    # A new connection simulates a dispatcher restart after confirmation committed.
    with kbc.connect_closing(board="default") as restarted:
        result = dispatch.dispatch_once(restarted, board="default",
                                        spawn_fn=lambda task, path, **kw: spawned.append((task.id, path)))
        assert [item[0] for item in result.spawned] == [tid]
        dispatch.dispatch_once(restarted, board="default", max_spawn=0)
    assert len(spawned) == 1
    assert board.conn.execute("SELECT count(*) FROM task_events WHERE kind='recovery_wake'").fetchone()[0] == 1
    # The native subscription consumer sees the same status event, then durably dedupes it.
    kwargs = {"task_id": tid, "platform": "telegram", "chat_id": "synthetic", "kinds": ["status"]}
    _, _, notices = notify.claim_unseen_events_for_sub(board.conn, **kwargs)
    assert len(notices) == 1 and notices[0].payload["action"] == action
    assert notify.claim_unseen_events_for_sub(board.conn, **kwargs)[2] == []
    assert await rpc(board, action, confirmed) == response  # no replay even after a new live run


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["reopen", "workspace_retry"])
@pytest.mark.parametrize("extra", [
    {"actor": "owner"}, {"role": "owner"}, {"profile": "default"}, {"assignee": "other"},
    {"parents": []}, {"executor": "ssh"}, {"workspace_path": "/anything"}, {"body": "replacement"},
    {"dry_run": "false"}, {"expected_run_id": True}, {"reason": ""}, {"request_id": "../bad"},
    {"task_id": "prefix"}, {"board": "../bad"}, {"expected_state": 1},
])
async def test_closed_strict_action_schema(board, action, extra):
    params = seed(board, action)
    before = dump(board.conn)
    response = await rpc(board, action, {**params, **extra})
    assert response["error"]["data"]["reason"] in ("invalid_params", "profile_mismatch"), response
    assert dump(board.conn) == before


@pytest.mark.asyncio
async def test_action_specific_and_required_schema(board):
    params = seed(board, "reopen")
    assert "error" in await rpc(board, "reopen", {**params, "workspace_kind": "scratch"})
    for field in params:
        assert "error" in await rpc(board, "reopen", {k: v for k, v in params.items() if k != field})
    for kind in ("dir", "worktree", None):
        assert "error" in await rpc(board, "workspace_retry", {**params, "workspace_kind": kind})
    assert "error" in await rpc(board, "reopen", {**params, "dry_run": False})


@pytest.mark.asyncio
@pytest.mark.parametrize("grant", ["payload", "worker", "delegate", "foreign", "browser", "nonowner"])
async def test_only_transport_admitted_local_owner(board, grant):
    params = seed(board, "reopen")
    overrides = {
        "payload": {"capabilities": ["session:operator"]},
        "worker": {"capabilities": ["session:read", "session:submit", "session:control"]},
        "delegate": {"capabilities": ["session:read", "session:submit", "session:control"]},
        "foreign": {"profile_id": "foreign"},
        "browser": {"native_bootstrap": False},
        "nonowner": {"user_id": "uid:foreign"},
    }
    identity = {**board.identity, **overrides[grant]}
    operator = grant not in ("payload", "worker", "delegate")
    other = AuthorityConnection(board.authority, object(), identity, operator=operator)
    before = dump(board.conn)
    try:
        response = await rpc(board, "reopen", params, other)
        assert response["error"]["data"]["reason"] == "permission_denied"
        assert dump(board.conn) == before
    finally:
        await other.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["reopen", "workspace_retry"])
@pytest.mark.parametrize("mutation", ["body", "assignee", "graph", "run", "event",
                                    "model_override", "provider_override", "workspace_kind", "workspace_path"])
async def test_confirmation_revalidates_snapshot(board, action, mutation):
    params = seed(board, action)
    confirmed = await confirm_params(board, action, params)
    tid = params["task_id"]
    with kb.write_txn(board.conn):
        if mutation == "graph":
            parent = kb.create_task(board.conn, title="Synthetic prerequisite", tenant="tenant-a")
            board.conn.execute("INSERT INTO task_links(parent_id,child_id) VALUES(?,?)", (parent, tid))
        elif mutation == "run":
            board.conn.execute("UPDATE tasks SET current_run_id=?,status='running' WHERE id=?",
                               (params["expected_run_id"], tid))
        elif mutation == "event":
            kb._append_event(board.conn, tid, "comment", {"new": "evidence"})
        else:
            board.conn.execute(f"UPDATE tasks SET {mutation}=? WHERE id=?", ("changed", tid))
    before = dump(board.conn)
    response = await rpc(board, action, confirmed)
    assert "error" in response, response
    assert dump(board.conn) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["reopen", "workspace_retry"])
@pytest.mark.parametrize("case", ["absent", "tenant", "board", "run", "running", "archived", "hold", "child"])
async def test_absent_foreign_live_and_ineligible_denied(board, action, case):
    params = seed(board, action)
    tid = params["task_id"]
    if case in ("absent", "tenant", "board", "run"):
        key, value = {"absent": ("task_id", "t_00000000"), "tenant": ("tenant", "foreign"),
                      "board": ("board", "absent"), "run": ("expected_run_id", 98765)}[case]
        params[key] = value
    else:
        with kb.write_txn(board.conn):
            if case == "child":
                child = kb.create_task(board.conn, title="Synthetic dependent", tenant="tenant-a")
                board.conn.execute("INSERT INTO task_links(parent_id,child_id) VALUES(?,?)", (tid, child))
            elif case == "hold":
                kb._append_event(board.conn, tid, "blocked", {"reason": "manual hold"})
            else:
                board.conn.execute("UPDATE tasks SET status=? WHERE id=?", (case, tid))
    before = dump(board.conn)
    assert "error" in await rpc(board, action, params)
    assert dump(board.conn) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["reopen", "workspace_retry"])
async def test_concurrent_identical_and_conflicting_reuse(board, action):
    params = seed(board, action)
    confirmed = await confirm_params(board, action, params)
    replies = await asyncio.gather(*(rpc(board, action, confirmed) for _ in range(4)))
    assert all(r == replies[0] and "result" in r for r in replies), replies
    assert board.conn.execute("SELECT count(*) FROM kanban_recovery_requests").fetchone()[0] == 1
    for key, value in (("reason", "Different intent"), ("expected_run_id", 1234),
                       ("task_id", "t_00000000"), ("expected_state", "0" * 64)):
        reply = await rpc(board, action, {**confirmed, key: value})
        assert reply["error"]["data"]["reason"] == "request_conflict"


@pytest.mark.asyncio
async def test_failed_real_preflight_rolls_back_without_retry_or_wake(board, monkeypatch):
    params = seed(board, "workspace_retry")
    confirmed = await confirm_params(board, "workspace_retry", params)
    before = dump(board.conn)
    def fail(*a, **kw):
        raise OSError("synthetic scratch allocation failure")
    monkeypatch.setattr("hermes_cli.kanban_recovery.workspace.resolve_workspace", fail)
    response = await rpc(board, "workspace_retry", confirmed)
    assert response["error"]["data"]["reason"] == "workspace_preflight_failed"
    assert dump(board.conn) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["reopen", "workspace_retry"])
async def test_transaction_failure_rolls_back_receipt_audit_and_card(board, action, monkeypatch):
    from hermes_cli.kanban_recovery import store
    params = seed(board, action)
    confirmed = await confirm_params(board, action, params)
    before = dump(board.conn)
    original = store._apply
    def fail(*a, **kw):
        original(*a, **kw)
        raise sqlite3.OperationalError("synthetic failed transaction")
    with monkeypatch.context() as scoped:
        scoped.setattr(store, "_apply", fail)
        reply = await rpc(board, action, confirmed)
    assert "error" in reply
    assert dump(board.conn) == before
    assert "result" in await rpc(board, action, confirmed)


@pytest.mark.asyncio
@pytest.mark.parametrize("evidence", ["auth", "missing_event", "wrong_path", "executed"])
async def test_retry_cannot_clear_unrelated_guard_or_replay_execution(board, evidence):
    params = seed(board, "workspace_retry")
    tid, rid = params["task_id"], params["expected_run_id"]
    with kb.write_txn(board.conn):
        if evidence == "executed":
            kb._append_event(board.conn, tid, "native_reserved", {}, run_id=rid)
        elif evidence == "auth":
            board.conn.execute("UPDATE task_runs SET error='authentication failed' WHERE id=?", (rid,))
            board.conn.execute("UPDATE tasks SET last_failure_error='authentication failed' WHERE id=?", (tid,))
        else:
            metadata = json.loads(board.conn.execute("SELECT metadata FROM task_runs WHERE id=?", (rid,)).fetchone()[0])
            if evidence == "missing_event":
                board.conn.execute("UPDATE task_events SET kind='unverified' WHERE task_id=? AND kind='gave_up'", (tid,))
            else:
                metadata["workspace_failure"]["path"] = "/other"
            board.conn.execute("UPDATE task_runs SET metadata=? WHERE id=?", (json.dumps(metadata), rid))
    before = dump(board.conn)
    assert "error" in await rpc(board, "workspace_retry", params)
    assert dump(board.conn) == before


@pytest.mark.asyncio
async def test_legacy_allocator_evidence_and_remote_context_preserved(board):
    params = seed(board, "workspace_retry")
    tid, rid = params["task_id"], params["expected_run_id"]
    with kb.write_txn(board.conn):
        metadata = json.loads(board.conn.execute("SELECT metadata FROM task_runs WHERE id=?", (rid,)).fetchone()[0])
        metadata.pop("workspace_failure")
        board.conn.execute("UPDATE task_runs SET metadata=? WHERE id=?", (json.dumps(metadata), rid))
        board.conn.execute("UPDATE tasks SET body=? WHERE id=?",
                           ("SSH execution context: host=synthetic-remote cwd=/remote/project; keep separate", tid))
    confirmed = await confirm_params(board, "workspace_retry", params)
    assert "result" in await rpc(board, "workspace_retry", confirmed)
    assert "cwd=/remote/project" in kb.get_task(board.conn, tid).body
    assert kb.get_task(board.conn, tid).workspace_path is None


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["reopen", "workspace_retry"])
async def test_satisfied_graph_edges_preserved(board, action):
    params = seed(board, action)
    parent = kb.create_task(board.conn, title="Synthetic completed prerequisite", assignee="default", tenant="tenant-a")
    claimed = kb.claim_task(board.conn, parent)
    assert kb.complete_task(board.conn, parent, result="Synthetic parent done", expected_run_id=claimed.current_run_id)
    with kb.write_txn(board.conn):
        board.conn.execute("INSERT INTO task_links(parent_id,child_id) VALUES(?,?)", (parent, params["task_id"]))
    edges = [tuple(r) for r in board.conn.execute("SELECT * FROM task_links")]
    old_parent = kb.get_task(board.conn, parent)
    confirmed = await confirm_params(board, action, params)
    assert "result" in await rpc(board, action, confirmed)
    assert [tuple(r) for r in board.conn.execute("SELECT * FROM task_links")] == edges
    assert kb.get_task(board.conn, parent) == old_parent


@pytest.mark.asyncio
@pytest.mark.parametrize("context", ["worker", "delegate"])
async def test_inherited_execution_context_never_gains_owner_ingress(board, monkeypatch, context):
    from agent.delegation_context import delegated_child_context
    from contextlib import nullcontext
    params = seed(board, "reopen")
    before = dump(board.conn)
    if context == "worker":
        monkeypatch.setenv("HERMES_KANBAN_TASK", "t_ffffffff")
    env = dict(os.environ)
    with delegated_child_context() if context == "delegate" else nullcontext():
        reply = await rpc(board, "reopen", params)
    assert reply["error"]["data"]["reason"] == "permission_denied"
    assert os.environ == env
    assert dump(board.conn) == before


@pytest.mark.asyncio
async def test_owner_admission_rechecked_under_transaction(board, monkeypatch):
    from gateway import session_kanban_recovery as ingress
    params = seed(board, "reopen")
    confirmed = await confirm_params(board, "reopen", params)
    before = dump(board.conn)
    original, calls = ingress._admit, []
    def revoke(connection):
        calls.append(True)
        if len(calls) == 3:
            raise AuthorityRefusal("permission_denied")
        original(connection)
    monkeypatch.setattr(ingress, "_admit", revoke)
    reply = await rpc(board, "reopen", confirmed)
    assert len(calls) == 3 and reply["error"]["data"]["reason"] == "permission_denied"
    assert dump(board.conn) == before


@pytest.mark.asyncio
async def test_wake_consumer_rollback_and_restart(board, monkeypatch):
    from hermes_cli.kanban_recovery.outbox import consume_wakes
    params = seed(board, "reopen")
    confirmed = await confirm_params(board, "reopen", params)
    assert "result" in await rpc(board, "reopen", confirmed)
    before = dump(board.conn)
    original = kb._append_event
    def interrupted(*a, **kw):
        original(*a, **kw)
        raise sqlite3.OperationalError("synthetic wake commit failure")
    with monkeypatch.context() as scoped:
        scoped.setattr(kb, "_append_event", interrupted)
        with pytest.raises(sqlite3.OperationalError):
            consume_wakes(board.conn, kb=kb)
    assert dump(board.conn) == before
    with kbc.connect_closing(board="default") as restarted:
        consume_wakes(restarted, kb=kb)
        consume_wakes(restarted, kb=kb)
    assert board.conn.execute("SELECT wake_consumed FROM kanban_recovery_requests").fetchone()[0] == 1
    assert board.conn.execute("SELECT count(*) FROM task_events WHERE kind='recovery_wake'").fetchone()[0] == 1


@pytest.mark.asyncio
async def test_scratch_symlink_refused_without_touching_target(board):
    params = seed(board, "workspace_retry")
    confirmed = await confirm_params(board, "workspace_retry", params)
    root = kb.workspaces_root(board="default")
    root.mkdir(parents=True, exist_ok=True)
    outside = board.home / "not-managed"
    outside.mkdir()
    (root / params["task_id"]).symlink_to(outside, target_is_directory=True)
    before = dump(board.conn)
    reply = await rpc(board, "workspace_retry", confirmed)
    assert reply["error"]["data"]["reason"] == "workspace_preflight_failed"
    assert list(outside.iterdir()) == []
    assert dump(board.conn) == before

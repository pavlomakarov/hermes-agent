"""Run an opted-in coding claim through its exact-model managed pool."""
from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path

from hermes_cli import kanban_db as kb
from hermes_cli.kanban_pool_continuation import REASON, record_job
from hermes_cli.kanban_managed_pool import PoolRejected, dispatch_pool_job, pool_clock_identity, validate_placement

_REQUIRED = {"submit", "wait", "result"}


def pool_transport(profile):
    server = profile.get("mcp_servers", {}).get("opencode_pool")
    if not isinstance(server, dict) or server.get("enabled", True) is not True:
        raise PoolRejected("The coding managed pool must be enabled explicitly in the route")
    command, args = server.get("command"), server.get("args", [])
    if (not isinstance(command, str) or not Path(command).is_absolute()
            or not isinstance(args, list) or not all(isinstance(a, str) for a in args)
            or server.get("url") or server.get("env")):
        raise PoolRejected("Managed pool requires a fixed stdio launcher without overrides")
    policy = server.get("tools", {})
    if not isinstance(policy, dict):
        raise PoolRejected("Invalid managed pool tool policy")
    include, exclude = policy.get("include"), policy.get("exclude", [])
    if ((include is not None and (not isinstance(include, list) or not _REQUIRED.issubset(include)))
            or not isinstance(exclude, list) or _REQUIRED.intersection(exclude)):
        raise PoolRejected("Managed pool tool policy forbids a lifecycle operation")
    return command, args


def pool_transport_digest(profile):
    return hashlib.sha256(json.dumps(pool_transport(profile)).encode()).hexdigest()


async def execute_managed_pool(conn, task, route, workspace, run_id, profile):
    from hermes_cli.kanban_native import RouteRejected, require_managed_pool_route
    from hermes_cli.kanban_native_worker import start_receipt
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    try:
        require_managed_pool_route(task, route)
    except RouteRejected as exc:
        raise PoolRejected(str(exc)) from None
    command, args = pool_transport(profile)
    if route.get("pool_transport_digest") != pool_transport_digest(profile):
        raise PoolRejected("Managed pool launcher differs from the admitted route")
    # Gateway workspace controls the dispatch claim; only the separately enrolled
    # WSL worktree and base are sent to the pool. Do not resolve that path locally.
    pool_worktree = route.get("pool_worktree")
    expected_head = route.get("pool_expected_head")
    validate_placement(pool_worktree, expected_head)
    if not Path(workspace).is_dir() or str(Path(workspace).resolve()) != workspace:
        raise PoolRejected("Managed pool needs a canonical dispatcher-local workspace")
    budget = start_receipt(conn, task, run_id, route, workspace=workspace)
    key = "hermes-native-" + hashlib.sha256(json.dumps([
        conn.execute("PRAGMA database_list").fetchone()[2], task.id, run_id,
    ]).encode()).hexdigest()
    ambiguous = False

    def owns():
        return kb.heartbeat_claim(conn, task.id, claimer=task.claim_lock)

    def event(kind, value):
        with kb.write_txn(conn):
            current = kb.get_task(conn, task.id)
            if not current or current.status != "running" or current.current_run_id != run_id or current.claim_lock != task.claim_lock:
                raise PoolRejected("Managed pool claim no longer owns this run")
            kb._append_event(conn, task.id, kind, kb.redact_review_value(value), run_id=run_id)

    def intent():
        nonlocal ambiguous
        event("native_pool_submit_intent", {"idempotency_key": key, "worktree": pool_worktree,
                                         "base_head": expected_head})
        ambiguous = True

    def on_job(job):
        record_job(conn,task,run_id,job=job,key=key,model=f'{route["provider"]}/{route["model"]}',
                   worktree=pool_worktree,head=expected_head)

    shared = route.get('shared_deadline')
    clock = None
    try:
        if shared is not None:
            import time
            from hermes_cli.kanban_native import fallback_clock_id
            from hermes_cli.kanban_native_worker import fallback_worktree_snapshot
            if (route.get('clock_id') != fallback_clock_id() or pool_worktree != workspace
                    or route.get('fallback_snapshot', {}).get('status') != 'clean'
                    or route['fallback_snapshot'].get('head') != expected_head
                    or fallback_worktree_snapshot(workspace) != route['fallback_snapshot']):
                raise PoolRejected('Managed fallback worktree or clock changed')
            clock = pool_clock_identity()
            if shared <= time.monotonic():
                raise PoolRejected('Managed fallback deadline expired')
        async with asyncio.timeout(10860 if shared is None else shared - time.monotonic()):
            async with stdio_client(StdioServerParameters(command=command, args=args)) as (reader, writer):
                async with ClientSession(reader, writer) as session:
                    await asyncio.wait_for(session.initialize(), timeout=10)
                    result = await dispatch_pool_job(
                        session, model=f'{route["provider"]}/{route["model"]}', workspace=pool_worktree,
                        expected_head=expected_head, key=key, timeout_seconds=budget, prompt=f"{task.title}\n\n{task.body or ''}",
                        on_job=on_job, on_submit=intent, on_wait=owns,
                        shared_deadline=shared, deadline_clock=clock,
                    )
    except Exception:
        if owns():
            if ambiguous:
                kb.schedule_task(conn, task.id, expected_run_id=run_id,
                                 reason=REASON)
            else:
                kb.block_task(conn, task.id, expected_run_id=run_id, kind="transient",
                              reason="Managed OpenCode preflight failed before submission")
        return 1
    event("native_finished", {**result, "worktree": pool_worktree, "base_head": expected_head,
                              "dispatcher_workspace": workspace, "configured_adapter": "opencode",
                              "max_runtime_seconds": budget, "test_evidence": "not_collected",
                              **({"shared_deadline": shared} if shared is not None else {})})
    if result["status"] == "completed":
        return 0 if kb.request_review(conn, task.id, expected_run_id=run_id,
                    summary="Managed OpenCode process exited; independently verify effective model, diff and tests") else 1
    kb.block_task(conn, task.id, expected_run_id=run_id, kind="transient",
                  reason="Managed OpenCode job did not complete; recorded result requires inspection")
    return 1

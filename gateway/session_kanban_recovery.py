"""Closed public owner ingress; worker, delegate and browser grants confer no recovery authority."""
import asyncio
import re
from functools import partial

from pydantic import ValidationError

from agent.delegation_context import explicit_board_intent_is_pinned
from gateway.owner_identity import host_owner_subject
from gateway.session_runtime_workers import track_mutation
from hermes_cli.kanban_recovery.store import board_connection, recover
from persistence.core.errors import AuthorityRefusal
from tui_gateway.contracts.canonical_kanban import KanbanRecoveryParams, KanbanWorkspaceRetryParams


def _admit(connection):
    actor = connection.actor
    if (not connection.native_owner or connection._operator is not True
            or "session:operator" not in actor.capabilities
            or actor.subject != host_owner_subject()
            or actor.profile_id != connection.authority.profile_id
            or explicit_board_intent_is_pinned()):
        raise AuthorityRefusal("permission_denied")
    connection.authority._require_admission_open()


def _parse(action, params):
    model = {"reopen": KanbanRecoveryParams, "workspace_retry": KanbanWorkspaceRetryParams}[action]
    try:
        parsed = model.model_validate(params, strict=True).model_dump()
    except ValidationError as exc:
        raise AuthorityRefusal("invalid_params") from exc
    if (not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", parsed["board"])
            or not re.fullmatch(r"t_[0-9a-f]{8}", parsed["task_id"])
            or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", parsed["request_id"])
            or not parsed["reason"].strip() or len(parsed["reason"]) > 2000
            or (parsed["expected_run_id"] is not None and parsed["expected_run_id"] <= 0)
            or (not parsed["dry_run"] and not re.fullmatch(r"[0-9a-f]{64}", parsed["expected_state"] or ""))
            or (parsed["tenant"] is not None and not 0 < len(parsed["tenant"]) <= 128)):
        raise AuthorityRefusal("invalid_params")
    return parsed


async def _handle(connection, ref, params, *, action):
    _admit(connection)
    parsed = _parse(action, params)

    def apply():
        # to_thread retains the authority's profile and request fences. Never clear env/context.
        _admit(connection)
        with board_connection(parsed["board"], dry_run=parsed["dry_run"]) as (conn, database):
            return recover(conn, action=action, actor=connection.actor.subject, database=database, params=parsed,
                           admit=partial(_admit, connection))

    return await asyncio.shield(track_mutation(connection.authority, asyncio.to_thread(apply)))


def handlers(connection):
    return {f"kanban.{action}": partial(_handle, connection, action=action)
            for action in ("reopen", "workspace_retry")}

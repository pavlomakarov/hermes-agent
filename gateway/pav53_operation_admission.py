"""Gateway turn context adapter for PAV-53 trusted operation scope."""
from __future__ import annotations

import json
from contextlib import contextmanager
from typing import Any

from agent.operation_admission import OperationAuthority, operation_scope
from agent.pav53_replay_window import discord_event_millis, inside_replay_window
from gateway.config import Platform
from gateway.session import SessionSource
from gateway.turn_context import TurnContext


def authority_from_turn(ctx: Any) -> OperationAuthority | None:
    """Derive actor/turn only from the Gateway's typed inbound turn context."""
    if type(ctx) is not TurnContext:
        return None
    source = ctx.source
    if type(source) is not SessionSource:
        return None
    if ctx.scheduled_heartbeat or ctx.persist_user_display_kind is not None:
        return None
    if source.is_bot is not False:
        return None
    if source.platform is not Platform.DISCORD:
        return None
    platform = source.platform.value
    actor_id = source.user_id
    session_id = ctx.session_id
    inbound_id = ctx.inbound_message_id
    if any(type(value) is not str or not value.strip() for value in (actor_id, session_id, inbound_id)):
        return None
    issued_ms = discord_event_millis(inbound_id)
    if issued_ms is None or not inside_replay_window(issued_ms):
        return None
    actor = f"{platform}:{actor_id}"
    turn = json.dumps(
        {"session_id": session_id, "inbound_message_id": inbound_id},
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    )
    return OperationAuthority(actor=actor, turn=turn, issued_ms=issued_ms)


@contextmanager
def gateway_operation_scope(ctx: Any):
    authority = authority_from_turn(ctx)
    with operation_scope(authority):
        yield authority

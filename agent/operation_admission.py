"""Gateway-scoped, per-tool-call PAV-53 operation binding construction."""
from __future__ import annotations

import json
import logging
import re
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from agent.pav53_replay_window import inside_replay_window, operation_uuid

logger = logging.getLogger(__name__)
_BINDING_FIELDS = {
    "operation_id", "principal", "action", "target_id", "generation",
    "expected_revision", "request_fingerprint",
}
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


@dataclass(frozen=True)
class OperationAuthority:
    """Trusted Gateway actor/turn scope; never construct this from tool arguments."""

    actor: str
    turn: str
    issued_ms: int | None = None

    def bind_calls(self, memory_manager: Any, tool_calls: list) -> dict[str, dict[str, Any]]:
        if type(self.actor) is not str or not self.actor or type(self.turn) is not str or not self.turn:
            return {}
        if self.issued_ms is not None and not inside_replay_window(self.issued_ms):
            return {}
        issuer = getattr(memory_manager, "issue_operation_binding", None)
        if not callable(issuer) or not isinstance(tool_calls, (list, tuple)):
            return {}
        call_ids = [getattr(call, "id", None) for call in tool_calls]
        if any(type(call_id) is not str or not call_id.strip() for call_id in call_ids):
            return {}
        if len(set(call_ids)) != len(call_ids):
            return {}

        bindings = {}
        for call in tool_calls:
            function = getattr(call, "function", None)
            tool_name = getattr(function, "name", None)
            if tool_name not in {"mem0_update", "mem0_delete"}:
                continue
            raw_args = getattr(function, "arguments", None)
            if type(raw_args) is not str:
                continue
            try:
                args = json.loads(raw_args, object_pairs_hook=_unique_object)
            except (ValueError, RecursionError):
                continue
            required_args = {"memory_id", "text"} if tool_name == "mem0_update" else {"memory_id"}
            if (type(args) is not dict or set(args) != required_args
                    or type(args["memory_id"]) is not str or not args["memory_id"]
                    or (tool_name == "mem0_update" and type(args["text"]) is not str)):
                continue

            call_id = call.id
            op_key = json.dumps(
                {"domain": "hermes-pav53-operation", "actor": self.actor,
                 "turn": self.turn, "call_id": call_id},
                ensure_ascii=False, sort_keys=True, separators=(",", ":"),
            )
            operation_id = (operation_uuid(self.issued_ms, op_key) if self.issued_ms is not None
                            else str(uuid.uuid5(uuid.NAMESPACE_URL, op_key)))
            try:
                binding = issuer(
                    tool_name, args, actor=self.actor, turn=self.turn,
                    call_id=call_id, operation_id=operation_id,
                )
            except Exception as exc:
                logger.warning("PAV-53 binding issuer unavailable (%s)", type(exc).__name__)
                continue
            if type(binding) is not dict or not self._valid_binding(
                binding, operation_id, args["memory_id"], tool_name.removeprefix("mem0_"),
            ):
                continue
            bindings[call_id] = dict(binding)
        return bindings

    @staticmethod
    def _valid_binding(binding: Any, operation_id: str, target_id: str, action: str = "update") -> bool:
        if type(binding) is not dict or set(binding) != _BINDING_FIELDS:
            return False
        if any(type(binding[key]) is not str or not binding[key] for key in _BINDING_FIELDS - {"expected_revision"}
               if key != "request_fingerprint"):
            return False
        if type(binding["expected_revision"]) is not int or binding["expected_revision"] < 1:
            return False
        if (type(binding["request_fingerprint"]) is not str
                or not _SHA256.fullmatch(binding["request_fingerprint"])):
            return False
        try:
            uuid.UUID(binding["operation_id"])
        except (ValueError, TypeError, AttributeError):
            return False
        return (binding["operation_id"] == operation_id and binding["action"] == action
                and binding["target_id"] == target_id)


_CURRENT_OPERATION_AUTHORITY: ContextVar[OperationAuthority | None] = ContextVar(
    "hermes_pav53_operation_authority", default=None,
)
_CURRENT_OPERATION_BINDINGS: ContextVar[dict[str, dict[str, Any]] | None] = ContextVar(
    "hermes_pav53_operation_bindings", default=None,
)


def current_operation_authority() -> OperationAuthority | None:
    return _CURRENT_OPERATION_AUTHORITY.get()


def current_operation_binding(call_id: Any) -> dict[str, Any] | None:
    if type(call_id) is not str or not call_id:
        return None
    bindings = _CURRENT_OPERATION_BINDINGS.get()
    binding = bindings.get(call_id) if isinstance(bindings, dict) else None
    return dict(binding) if type(binding) is dict else None


@contextmanager
def operation_scope(authority: OperationAuthority | None):
    if authority is not None and type(authority) is not OperationAuthority:
        authority = None
    token = _CURRENT_OPERATION_AUTHORITY.set(authority)
    try:
        yield authority
    finally:
        _CURRENT_OPERATION_AUTHORITY.reset(token)


@contextmanager
def tool_batch_bindings(agent: Any, tool_calls: list):
    authority = current_operation_authority()
    manager = getattr(agent, "_memory_manager", None)
    bindings = authority.bind_calls(manager, tool_calls) if type(authority) is OperationAuthority else {}
    token = _CURRENT_OPERATION_BINDINGS.set(bindings)
    try:
        yield bindings
    finally:
        _CURRENT_OPERATION_BINDINGS.reset(token)

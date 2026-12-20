import time
import json
import sys
import unittest
import uuid
from unittest.mock import patch
from pathlib import Path
from types import SimpleNamespace

_TEST_MESSAGE_ID = str(((time.time_ns() // 1_000_000 - 1420070400000) << 22) | 77)

REPO = Path(__file__).parents[1]
sys.path.insert(0, str(REPO))

from agent.operation_admission import (
    OperationAuthority,
    current_operation_authority,
    operation_scope,
)
from gateway.config import Platform
from gateway.pav53_operation_admission import authority_from_turn, gateway_operation_scope
from gateway.session import SessionSource
from gateway.turn_context import TurnContext


class IssuerSpy:
    def __init__(self):
        self.calls = []

    def issue_operation_binding(self, tool_name, args, *, actor, turn, call_id, operation_id):
        self.calls.append((tool_name, args, actor, turn, call_id, operation_id))
        return {
            "operation_id": operation_id,
            "principal": "profile:operator",
            "action": tool_name.removeprefix("mem0_"),
            "target_id": args["memory_id"],
            "generation": "generation-1",
            "expected_revision": 4,
            "request_fingerprint": "a" * 64,
        }


class OperationAdmissionTests(unittest.TestCase):
    def _call(self, name="mem0_update", arguments='{"memory_id":"m-1","text":"after"}', call_id="call-1"):
        return SimpleNamespace(id=call_id, function=SimpleNamespace(name=name, arguments=arguments))

    def test_authority_binds_exact_update_to_gateway_actor_turn_and_call(self):
        authority = OperationAuthority("discord:42", "session-1/message-7")
        manager = IssuerSpy()
        call = self._call()

        bindings = authority.bind_calls(manager, [call])

        key = json.dumps(
            {"domain": "hermes-pav53-operation", "actor": authority.actor,
             "turn": authority.turn, "call_id": call.id},
            ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        )
        expected_operation_id = str(uuid.uuid5(uuid.NAMESPACE_URL, key))
        self.assertEqual(set(bindings), {call.id})
        self.assertEqual(bindings[call.id]["operation_id"], expected_operation_id)
        self.assertEqual(manager.calls, [(
            "mem0_update", {"memory_id": "m-1", "text": "after"},
            authority.actor, authority.turn, call.id, expected_operation_id,
        )])

    def test_malformed_or_extra_arguments_never_reach_issuer(self):
        authority = OperationAuthority("discord:42", "session-1/message-7")
        manager = IssuerSpy()
        for call in (
            self._call(arguments='{"memory_id":"m-1","memory_id":"m-2","text":"after"}'),
            self._call(arguments='{"memory_id":"m-1","text":"after","principal":"forged"}'),
            self._call(name="read_file", arguments="{}"),
        ):
            with self.subTest(call=call):
                self.assertEqual(authority.bind_calls(manager, [call]), {})
        self.assertEqual(manager.calls, [])

    def test_malformed_issuer_fingerprint_fails_closed_without_raising(self):
        class MalformedIssuer(IssuerSpy):
            def issue_operation_binding(self, tool_name, args, **kwargs):
                binding = super().issue_operation_binding(tool_name, args, **kwargs)
                binding["request_fingerprint"] = None
                return binding

        authority = OperationAuthority("discord:42", "session-1/message-7")
        self.assertEqual(authority.bind_calls(MalformedIssuer(), [self._call()]), {})

    def test_operation_scope_restores_previous_authority(self):
        first = OperationAuthority("discord:42", "turn-1")
        second = OperationAuthority("discord:43", "turn-2")
        with operation_scope(first):
            self.assertIs(current_operation_authority(), first)
            with operation_scope(second):
                self.assertIs(current_operation_authority(), second)
            self.assertIs(current_operation_authority(), first)
        self.assertIsNone(current_operation_authority())


class GatewayTurnAuthorityTests(unittest.TestCase):
    def test_discord_replay_clock_is_stable_and_expiry_fails_closed(self):
        ctx = self._ctx()
        authority = authority_from_turn(ctx)
        assert authority is not None and authority.issued_ms is not None
        manager = IssuerSpy()
        call = SimpleNamespace(id="call-expiry", function=SimpleNamespace(name="mem0_delete", arguments='{"memory_id":"m-1"}'))
        first = authority.bind_calls(manager, [call])[call.id]["operation_id"]
        second = authority.bind_calls(manager, [call])[call.id]["operation_id"]
        self.assertEqual(first, second)
        self.assertEqual(uuid.UUID(first).version, 8)
        self.assertEqual(uuid.UUID(first).int >> 80, authority.issued_ms)
        with patch('agent.pav53_replay_window.time.time_ns', return_value=(authority.issued_ms + 86_400_000) * 1_000_000):
            self.assertIsNone(authority_from_turn(ctx))
            self.assertEqual(authority.bind_calls(manager, [call]), {})
        self.assertEqual(len(manager.calls), 2)

    def _ctx(self, **overrides):
        values = {
            "source": SessionSource(platform=Platform.DISCORD, chat_id="channel-1", user_id="42"),
            "session_id": "session-1",
            "inbound_message_id": _TEST_MESSAGE_ID,
        }
        values.update(overrides)
        return TurnContext(**values)

    def test_authority_comes_from_typed_human_discord_turn(self):
        authority = authority_from_turn(self._ctx())
        self.assertIsNotNone(authority)
        self.assertEqual(authority.actor, "discord:42")
        self.assertEqual(authority.turn, json.dumps(
            {"session_id": "session-1", "inbound_message_id": _TEST_MESSAGE_ID},
            ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        ))

    def test_bot_internal_heartbeat_local_and_missing_id_have_no_authority(self):
        contexts = (
            self._ctx(source=SessionSource(platform=Platform.DISCORD, chat_id="c", user_id="bot", is_bot=True)),
            self._ctx(scheduled_heartbeat=True),
            self._ctx(inbound_message_id=None),
            self._ctx(persist_user_display_kind="internal_notification"),
            self._ctx(source=SessionSource(platform=Platform.LOCAL, chat_id="local", user_id="42")),
        )
        for ctx in contexts:
            with self.subTest(ctx=ctx):
                self.assertIsNone(authority_from_turn(ctx))

    def test_gateway_context_manager_scopes_authority_for_one_turn(self):
        ctx = self._ctx()
        self.assertIsNone(current_operation_authority())
        with gateway_operation_scope(ctx) as authority:
            self.assertIsNotNone(authority)
            self.assertIs(current_operation_authority(), authority)
        self.assertIsNone(current_operation_authority())


if __name__ == "__main__":
    unittest.main()

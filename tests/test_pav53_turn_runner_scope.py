import time
import sys
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

_TEST_MESSAGE_ID = str(((time.time_ns() // 1_000_000 - 1420070400000) << 22) | 77)

REPO = Path(__file__).parents[1]
sys.path.insert(0, str(REPO))

from agent.operation_admission import current_operation_authority
from gateway.config import Platform
from gateway.run_turn_runner import TurnRunner
from gateway.session import SessionSource
from gateway.turn_context import TurnContext


class TurnRunnerOperationScopeTests(unittest.TestCase):
    def test_run_conversation_receives_authority_from_native_turn_context(self):
        ctx = TurnContext(
            source=SessionSource(platform=Platform.DISCORD, chat_id="channel-1", user_id="42"),
            session_id="session-1",
            inbound_message_id=_TEST_MESSAGE_ID,
        )
        runner = object.__new__(TurnRunner)
        runner._ctx = ctx
        runner._approval_owner = None
        runner._native_image_run_message = lambda: "inbound"
        seen = []

        def run_conversation(*args, **kwargs):
            seen.append((args, kwargs, current_operation_authority()))
            return current_operation_authority()

        agent = SimpleNamespace(run_conversation=run_conversation)
        with (
            patch("gateway.run._wrap_current_message_with_observed_context", side_effect=lambda msg, _ctx: msg),
            patch("approval.gate.register_gateway_notify"),
            patch("approval.gate.unregister_gateway_notify"),
            patch("gateway.run_turn_runner_approval_transport.approval_transport", return_value=lambda *a, **k: None),
            patch("gateway.session_onboarding.arm_onboarding_turn", return_value=None),
            patch("agent.notification_presentation.notification_turn", side_effect=lambda *a, **k: nullcontext()),
            patch("gateway.response_filters.silence_allowed", return_value=True),
            patch("approval.clarify_gateway.clear_session"),
        ):
            result = runner._run_conversation_with_approval(agent, [], None, None, None)

        self.assertEqual(len(seen), 1)
        self.assertIsNotNone(result)
        self.assertIs(seen[0][2], result)
        self.assertEqual(result.actor, "discord:42")
        self.assertIn(f'"inbound_message_id":"{_TEST_MESSAGE_ID}"', result.turn)

    def test_nonhuman_or_internal_turn_never_gets_authority(self):
        ctx = TurnContext(
            source=SessionSource(platform=Platform.DISCORD, chat_id="channel-1", user_id="42", is_bot=True),
            session_id="session-1",
            inbound_message_id=_TEST_MESSAGE_ID,
        )
        runner = object.__new__(TurnRunner)
        runner._ctx = ctx
        runner._approval_owner = None
        runner._native_image_run_message = lambda: "inbound"
        agent = SimpleNamespace(run_conversation=lambda *a, **k: current_operation_authority())
        with (
            patch("gateway.run._wrap_current_message_with_observed_context", side_effect=lambda msg, _ctx: msg),
            patch("approval.gate.register_gateway_notify"),
            patch("approval.gate.unregister_gateway_notify"),
            patch("gateway.run_turn_runner_approval_transport.approval_transport", return_value=lambda *a, **k: None),
            patch("gateway.session_onboarding.arm_onboarding_turn", return_value=None),
            patch("agent.notification_presentation.notification_turn", side_effect=lambda *a, **k: nullcontext()),
            patch("gateway.response_filters.silence_allowed", return_value=True),
            patch("approval.clarify_gateway.clear_session"),
        ):
            result = runner._run_conversation_with_approval(agent, [], None, None, None)
        self.assertIsNone(result)


if __name__ == "__main__":
    unittest.main()

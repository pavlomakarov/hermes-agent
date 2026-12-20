import sys
import unittest
from pathlib import Path
from unittest.mock import patch

REPO = Path(__file__).parents[1]
sys.path.insert(0, str(REPO))

from agent.memory_manager import MemoryManager


class ProviderIssuer:
    def __init__(self):
        self.call = None

    def issue_operation_binding(self, tool_name, args, **kwargs):
        self.call = (tool_name, args, kwargs)
        return {"operation_id": kwargs["operation_id"]}


class MemoryManagerOperationBindingTests(unittest.TestCase):
    def _manager(self, provider):
        manager = object.__new__(MemoryManager)
        setattr(manager, "_tool_to_provider", {"mem0_update": provider})
        setattr(manager, "_bound_scope", {"hermes_home": "/scratch/profile"})
        return manager

    def test_memory_manager_delegates_binding_to_selected_provider_after_scope_check(self):
        provider = ProviderIssuer()
        manager = self._manager(provider)
        args = {"memory_id": "m-1", "text": "replacement"}
        scope = {
            "actor": "discord:42",
            "turn": "session-1/message-7",
            "call_id": "call-1",
            "operation_id": "7db530c2-5d85-5f4e-90d8-fb833c39c9d1",
        }

        with patch("agent.memory_manager.caller_scope", return_value={"hermes_home": "/scratch/profile"}) as check:
            result = manager.issue_operation_binding("mem0_update", args, **scope)

        self.assertEqual(result, {"operation_id": scope["operation_id"]})
        self.assertEqual(provider.call, ("mem0_update", args, scope))
        check.assert_called_once_with(manager._bound_scope, "operation binding mem0_update")

    def test_missing_profile_scope_refuses_without_calling_provider(self):
        provider = ProviderIssuer()
        manager = self._manager(provider)

        with patch("agent.memory_manager.caller_scope", return_value=None):
            result = manager.issue_operation_binding(
                "mem0_update", {"memory_id": "m-1", "text": "replacement"},
                actor="discord:42", turn="turn-1", call_id="call-1",
                operation_id="7db530c2-5d85-5f4e-90d8-fb833c39c9d1",
            )

        self.assertIsNone(result)
        self.assertIsNone(provider.call)

    def test_non_memory_tool_does_not_request_a_binding(self):
        provider = ProviderIssuer()
        manager = self._manager(provider)

        with patch("agent.memory_manager.caller_scope") as check:
            result = manager.issue_operation_binding(
                "read_file", {}, actor="discord:42", turn="turn-1",
                call_id="call-1", operation_id="7db530c2-5d85-5f4e-90d8-fb833c39c9d1",
            )

        self.assertIsNone(result)
        self.assertIsNone(provider.call)
        check.assert_not_called()


if __name__ == "__main__":
    unittest.main()

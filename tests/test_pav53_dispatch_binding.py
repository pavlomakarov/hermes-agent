import sys
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

REPO = Path(__file__).parents[1]
sys.path.insert(0, str(REPO))

import run_agent
from agent.inline_tool_executors import InlineToolContext, resolve_invoke_tool_executor
from agent.operation_admission import OperationAuthority, current_operation_authority, operation_scope
from agent.tool_executor import _ToolCallRef, _resolve_sequential_dispatch


BINDING = {
    "operation_id": "7db530c2-5d85-5f4e-90d8-fb833c39c9d1",
    "principal": "profile:operator",
    "action": "update",
    "target_id": "m-1",
    "generation": "generation-1",
    "expected_revision": 4,
    "request_fingerprint": "a" * 64,
}


class MemoryManagerSpy:
    def __init__(self, binding=None):
        self.binding = binding or BINDING
        self.calls = []

    def has_tool(self, name):
        return name == "mem0_update"

    def issue_operation_binding(self, tool_name, args, *, actor, turn, call_id, operation_id):
        return {**self.binding, "operation_id": operation_id, "target_id": args["memory_id"]}

    def handle_tool_call(self, tool_name, args, **kwargs):
        self.calls.append((tool_name, args, kwargs))
        return "ok"


class DispatchBindingTests(unittest.TestCase):
    def _agent(self, manager):
        return SimpleNamespace(
            _memory_manager=manager,
            _context_engine_tool_names=set(),
            quiet_mode=False,
        )

    def test_sequential_memory_dispatch_passes_binding_separately_from_tool_args(self):
        manager = MemoryManagerSpy()
        agent = self._agent(manager)
        args = {"memory_id": "m-1", "text": "after"}
        ref = _ToolCallRef("mem0_update", args, "task-1", "call-1", [], admission_binding=BINDING)

        with patch("agent.tool_executor._start_quiet_tool_spinner", return_value=None):
            dispatch = _resolve_sequential_dispatch(agent, ref, [])
            dispatch.execute(args)

        self.assertEqual(manager.calls[0][0], "mem0_update")
        self.assertEqual(manager.calls[0][1], args)
        self.assertEqual(manager.calls[0][2].get("admission_binding"), BINDING)

    def test_invoke_memory_dispatch_passes_binding_separately_from_tool_args(self):
        manager = MemoryManagerSpy()
        agent = self._agent(manager)
        args = {"memory_id": "m-1", "text": "after"}
        executor = resolve_invoke_tool_executor(agent, "mem0_update")
        self.assertIsNotNone(executor)
        context = InlineToolContext("task-1", "call-1", [], admission_binding=BINDING)
        result = executor(agent, args, context)

        self.assertEqual(result, "ok")
        self.assertEqual(manager.calls[0][0], "mem0_update")
        self.assertEqual(manager.calls[0][1], args)
        self.assertEqual(manager.calls[0][2].get("admission_binding"), BINDING)

    def test_agent_tool_batch_issues_binding_only_inside_gateway_operation_scope(self):
        manager = MemoryManagerSpy()
        agent = object.__new__(run_agent.AIAgent)
        agent._memory_manager = manager
        agent._trim_after_tool_batch = False
        observed = []
        def execute(*_args):
            from agent.tool_executor import _parse_tool_call
            ref = _parse_tool_call(agent, call).ref("task-1")
            observed.append((current_operation_authority(), getattr(ref, "admission_binding", None),
                            hasattr(agent, "_pav53_operation_bindings")))
        agent._execute_tool_calls_sequential = execute
        call = SimpleNamespace(
            id="call-1",
            function=SimpleNamespace(name="mem0_update", arguments='{"memory_id":"m-1","text":"after"}'),
        )
        message = SimpleNamespace(tool_calls=[call])
        authority = OperationAuthority("discord:42", "session-1/message-7")

        with patch("run_agent.agent_connection_surface", return_value=object()), \
             patch("run_agent.scoped_connection_surface", side_effect=lambda *_: nullcontext()):
            with operation_scope(authority):
                agent._execute_tool_calls(message, [], "task-1", 0)

        self.assertEqual(len(observed), 1)
        self.assertIs(observed[0][0], authority)
        self.assertIsNotNone(observed[0][1])
        self.assertEqual(observed[0][1]["principal"], "profile:operator")
        self.assertEqual(observed[0][1]["target_id"], "m-1")
        self.assertFalse(observed[0][2])
        self.assertFalse(hasattr(agent, "_pav53_operation_bindings"))


if __name__ == "__main__":
    unittest.main()

from types import SimpleNamespace

import pytest

from agent import turn_stop_gates
from tools.todo_tool import TodoStore


@pytest.mark.parametrize("profile", ["default", "operator", "pbot", "coding"])
def test_todo_stop_is_scoped_to_pilot_and_current_plan(monkeypatch, profile):
    monkeypatch.setattr("hermes_cli.profiles.current_profile_name", lambda: profile)
    store = TodoStore()
    store.write([{"id": "old", "content": "Previous turn", "status": "pending"}])
    store.begin_turn()
    agent = SimpleNamespace(_todo_store=store)
    assert not turn_stop_gates._has_open_turn_todos(agent)
    store.write([{"id": "new", "content": "Verify with pytest", "status": "in_progress"}])
    assert turn_stop_gates._has_open_turn_todos(agent) == (profile != "coding")
    agent._interrupt_requested = True
    assert not turn_stop_gates._has_open_turn_todos(agent)


def test_blocked_item_requires_owner_and_reason_and_round_trips(monkeypatch):
    monkeypatch.setattr("hermes_cli.profiles.current_profile_name", lambda: "operator")
    store = TodoStore()
    store.begin_turn()
    agent = SimpleNamespace(_todo_store=store)
    store.write([{"id": "a", "content": "Check exit code", "status": "pending"}])
    before = store.snapshot()
    with pytest.raises(ValueError, match="owner"):
        store.write([{"id": "a", "status": "blocked", "reason": "Waiting for approval"}], merge=True)
    assert store.snapshot() == before
    assert turn_stop_gates._has_open_turn_todos(agent)
    store.write([{"id": "a", "status": "blocked", "reason": "Waiting for approval", "owner": "Operator"}], merge=True)
    assert not turn_stop_gates._has_open_turn_todos(agent)
    restored = TodoStore()
    restored.restore(**store.snapshot())
    assert restored.snapshot() == store.snapshot()
    assert "Waiting for approval (owner: Operator)" in restored.format_for_injection()
    restored.write([{"id": "a", "status": "completed"}], merge=True)
    assert "reason" not in restored.read()[0]
    assert "owner" not in restored.read()[0]


def test_stop_gate_rejects_premature_answer_and_unsafe_budget_fallback(monkeypatch):
    monkeypatch.setattr("hermes_cli.profiles.current_profile_name", lambda: "default")
    monkeypatch.setattr(turn_stop_gates, "_late_lsp_verdicts", lambda _: None)
    monkeypatch.setattr("agent.turn_finite_completions.finite_completion_note", lambda *_: None)
    store = TodoStore()
    agent = SimpleNamespace(_todo_store=store,
                            _interim_content_was_streamed=lambda _: False)
    store.write([{"id": "a", "content": "Verify with pytest"}])
    messages = [{"role": "user", "content": "Implement and test"}]
    final = {"role": "assistant", "content": "Done"}
    verdict = turn_stop_gates.apply_stop_gates(
        agent, final, final_response="Done", messages=messages, conversation_history=[],
        pending_verification_response=None, pending_verification_response_previewed=False,
    )
    assert verdict.continue_turn and verdict.final_response is None
    assert "incomplete" in verdict.pending_verification_response
    assert final["finish_reason"] == "todo_completion_required"
    assert messages[-1]["_todo_stop_synthetic"]


def test_hydrated_siblings_do_not_activate_on_unrelated_merge(monkeypatch):
    monkeypatch.setattr("hermes_cli.profiles.current_profile_name", lambda: "pbot")
    store = TodoStore()
    store.restore([
        {"id": "a", "content": "An old action", "status": "pending"},
        {"id": "b", "content": "Other old work", "status": "pending"},
    ], revision=7)
    agent = SimpleNamespace(_todo_store=store)
    assert not turn_stop_gates._has_open_turn_todos(agent)
    store.write([{"id": "a", "status": "completed"}], merge=True)
    assert not turn_stop_gates._has_open_turn_todos(agent)
    rev = store.snapshot()["revision"]
    store.write([{"id": "b", "status": "pending"}], merge=True)
    assert store.snapshot()["revision"] == rev  # explicit no-op still adopts the todo
    assert turn_stop_gates._has_open_turn_todos(agent)
    store.begin_turn()
    assert not turn_stop_gates._has_open_turn_todos(agent)

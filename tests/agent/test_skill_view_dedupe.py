"""PAV-179: pruning must not drop the only copy of a skill body."""
import json

from agent.context_compressor import ContextCompressor


def _pair(call_id, payload, **args):
    return [
        {"role": "assistant", "content": "", "tool_calls": [
            {"id": call_id, "type": "function",
             "function": {"name": "skill_view", "arguments": json.dumps({"name": "x", **args})}}]},
        {"role": "tool", "tool_call_id": call_id, "content": json.dumps(payload)},
    ]


FULL = {"success": True, "name": "x", "content": "BODY " * 200}


def test_unchanged_stub_does_not_supersede_body():
    stub = {"success": True, "status": "unchanged", "dedup": True, "content_returned": False, "message": "m" * 300}
    msgs = _pair("a", FULL) + _pair("b", stub)
    ContextCompressor._dedupe_tool_results(msgs)
    assert "BODY" in msgs[1]["content"]


def test_reference_file_does_not_supersede_skill_body():
    msgs = _pair("a", FULL) + _pair("b", {**FULL, "content": "REF " * 200}, file_path="references/r.md")
    ContextCompressor._dedupe_tool_results(msgs)
    assert "BODY" in msgs[1]["content"]


def test_newer_full_copy_still_supersedes():
    msgs = _pair("a", FULL) + _pair("b", {**FULL, "content": "NEW " * 200})
    assert ContextCompressor._dedupe_tool_results(msgs) == 1
    assert msgs[1]["content"].startswith("[Superseded skill_view")

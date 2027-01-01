"""Reminder only: after FIRST tool calls in one turn without delegate_task, append a note to the result.

Silent in subagents and wherever delegate_task is not offered to the model. Fails open.
"""
import threading
from collections import OrderedDict

FIRST, EVERY, _MAX = 8, 15, 512
NOTE = ("\n\n[delegate-nudge] {n} tool calls in this turn without delegate_task. If more than a couple of steps "
        "remain, dispatch them with delegate_task in the background now and keep only decisions and final checks here.")
_lock = threading.Lock()
_turns: "OrderedDict[tuple, dict]" = OrderedDict()   # (session_id, turn_id) -> state
_children: "OrderedDict[str, bool]" = OrderedDict()


def _put(d, key, value):
    d[key] = value
    while len(d) > _MAX:
        d.popitem(last=False)


def _offers_delegate(node, depth=0):
    """Find a tool definition named *delegate_task in the request's ``tools`` list."""
    if depth > 3 or not isinstance(node, dict):
        return False
    for tool in node.get("tools") or []:
        if isinstance(tool, dict):
            name = tool.get("name") or (tool.get("function") or {}).get("name") or ""
            if str(name).endswith("delegate_task"):
                return True
    return any(_offers_delegate(v, depth + 1) for v in node.values() if isinstance(v, dict))


def on_request(session_id="", turn_id="", platform="", request=None, **_):
    if not session_id or not turn_id or platform == "subagent" or not _offers_delegate(request):
        return
    with _lock:
        if session_id not in _children and (session_id, turn_id) not in _turns:
            _put(_turns, (session_id, turn_id), {"n": 0, "delegated": False, "seen": set()})


def on_subagent_start(child_session_id=None, **_):
    if child_session_id:
        with _lock:
            _put(_children, child_session_id, True)


def on_result(tool_name="", result=None, session_id="", turn_id="", tool_call_id="", **_):
    with _lock:
        state = _turns.get((session_id, turn_id))
        if state is None or state["delegated"] or session_id in _children:
            return None
        if str(tool_name).endswith("delegate_task"):
            state["delegated"] = True
            return None
        if tool_call_id:
            if tool_call_id in state["seen"]:
                return None
            state["seen"].add(tool_call_id)
        state["n"] += 1
        n = state["n"]
    if isinstance(result, str) and n >= FIRST and (n - FIRST) % EVERY == 0:
        return result + NOTE.format(n=n)
    return None


def register(ctx):
    ctx.register_hook("pre_api_request", on_request)
    ctx.register_hook("subagent_start", on_subagent_start)
    ctx.register_hook("transform_tool_result", on_result)

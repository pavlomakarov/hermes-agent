from hermes_cli import plugin_session
from gateway import session_context


def _bind_route(monkeypatch, session_key, values):
    monkeypatch.setattr(session_context, "bound_session_key", lambda: session_key)
    monkeypatch.setattr(session_context, "bound_session_env", lambda name: values.get(name, ""))
    monkeypatch.setattr(plugin_session, "_in_delegated_child", lambda: False)
    monkeypatch.setattr(plugin_session, "fork_origin", lambda: "")


def test_turn_route_uses_profile_parent_channel_and_exact_thread(monkeypatch):
    key = "agent:operator:discord:thread:thread-9:thread-9"
    _bind_route(monkeypatch, key, {
        "HERMES_SESSION_PROFILE": "operator",
        "HERMES_SESSION_PLATFORM": "discord",
        "HERMES_SESSION_CHAT_ID": "thread-9",
        "HERMES_SESSION_THREAD_ID": "thread-9",
        "HERMES_SESSION_PARENT_CHAT_ID": "channel-3",
    })

    assert plugin_session.turn_route() == {
        "profile": "operator",
        "platform": "discord",
        "channel_id": "channel-3",
        "thread_id": "thread-9",
        "session_key": key,
    }


def test_turn_route_fails_closed_for_missing_or_conflicting_identity(monkeypatch):
    values = {
        "HERMES_SESSION_PROFILE": "operator",
        "HERMES_SESSION_PLATFORM": "discord",
        "HERMES_SESSION_CHAT_ID": "channel-3",
        "HERMES_SESSION_PARENT_CHAT_ID": "",
    }
    _bind_route(monkeypatch, "", values)
    assert plugin_session.turn_route() is None

    _bind_route(monkeypatch, "agent:operator:discord:channel:channel-3", {
        **values, "HERMES_SESSION_PROFILE": "pbot",
    })
    assert plugin_session.turn_route() is None


def test_turn_route_fails_closed_when_thread_parent_channel_is_missing(monkeypatch):
    key = "agent:operator:discord:thread:thread-9:thread-9"
    _bind_route(monkeypatch, key, {
        "HERMES_SESSION_PROFILE": "operator",
        "HERMES_SESSION_PLATFORM": "discord",
        "HERMES_SESSION_CHAT_ID": "thread-9",
        "HERMES_SESSION_THREAD_ID": "thread-9",
    })
    assert plugin_session.turn_route() is None


def test_turn_route_rejects_thread_metadata_when_session_key_is_channel_route(monkeypatch):
    key = "agent:operator:discord:channel:channel-3"
    _bind_route(monkeypatch, key, {
        "HERMES_SESSION_PROFILE": "operator",
        "HERMES_SESSION_PLATFORM": "discord",
        "HERMES_SESSION_CHAT_ID": "channel-3",
        "HERMES_SESSION_THREAD_ID": "thread-9",
        "HERMES_SESSION_PARENT_CHAT_ID": "channel-3",
    })
    assert plugin_session.turn_route() is None


def test_turn_route_rejects_conflicting_parent_channel_metadata(monkeypatch):
    from gateway import session

    key = "agent:operator:discord:thread:thread-9:thread-9"
    monkeypatch.setattr(session, "parse_session_key", lambda _: {
        "profile": "operator",
        "platform": "discord",
        "chat_id": "thread-9",
        "thread_id": "thread-9",
        "parent_chat_id": "channel-3",
    })
    _bind_route(monkeypatch, key, {
        "HERMES_SESSION_PROFILE": "operator",
        "HERMES_SESSION_PLATFORM": "discord",
        "HERMES_SESSION_CHAT_ID": "thread-9",
        "HERMES_SESSION_THREAD_ID": "thread-9",
        "HERMES_SESSION_PARENT_CHAT_ID": "channel-4",
    })
    assert plugin_session.turn_route() is None


def test_turn_route_is_unavailable_in_delegated_or_detached_context(monkeypatch):
    key = "agent:operator:discord:channel:channel-3"
    values = {
        "HERMES_SESSION_PROFILE": "operator",
        "HERMES_SESSION_PLATFORM": "discord",
        "HERMES_SESSION_CHAT_ID": "channel-3",
    }
    _bind_route(monkeypatch, key, values)
    monkeypatch.setattr(plugin_session, "_in_delegated_child", lambda: True)
    assert plugin_session.turn_route() is None

    monkeypatch.setattr(plugin_session, "_in_delegated_child", lambda: False)
    monkeypatch.setattr(plugin_session, "fork_origin", lambda: "plugin-fork")
    assert plugin_session.turn_route() is None

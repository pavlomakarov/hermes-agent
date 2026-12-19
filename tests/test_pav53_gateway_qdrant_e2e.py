import time
import asyncio
import importlib.util
import json
import os
import sys
import tempfile
import types
import unittest
import uuid
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path
from threading import RLock
from types import SimpleNamespace
from unittest.mock import patch

_TEST_MESSAGE_ID = str(((time.time_ns() // 1_000_000 - 1420070400000) << 22) | 77)

ROOT = Path("/opt/data/profiles/operator/cache/scratch/pav53-qdrant-delete-20261210")
CORE = Path(__file__).parents[1]


@contextmanager
def _test_hermes_home(home):
    from hermes_constants import reset_hermes_home_override, set_hermes_home_override
    token = set_hermes_home_override(home)
    try:
        yield
    finally:
        reset_hermes_home_override(token)


def _qdrant_client():
    from qdrant_client import QdrantClient
    endpoint = os.environ.get("PAV53_QDRANT_URL")
    return QdrantClient(url=endpoint) if endpoint else QdrantClient(":memory:")


sys.path.insert(0, "/opt/hermes")
sys.path.insert(0, str(CORE))
import agent
agent.__path__.insert(0, str(CORE / "agent"))
import run_agent
import gateway
gateway.__path__.insert(0, str(CORE / "gateway"))
try:
    import gateway.elvea_capture  # optional route telemetry, outside this mutation acceptance
except ModuleNotFoundError as exc:
    if exc.name != "gateway.elvea_capture":
        raise
    telemetry_fixture = types.ModuleType("gateway.elvea_capture")
    telemetry_fixture.emit = lambda *args, **kwargs: None
    telemetry_fixture.inbound_boundary = lambda *args, **kwargs: nullcontext()
    sys.modules["gateway.elvea_capture"] = telemetry_fixture
    gateway.elvea_capture = telemetry_fixture
from agent.memory_manager import MemoryManager
from agent.operation_admission import current_operation_authority
from agent import inline_tool_executors as candidate_inline_executors
from agent import tool_executor as candidate_tool_executor
from agent.inline_tool_executors import resolve_invoke_tool_executor
from gateway.config import GatewayConfig, Platform
from gateway.session import SessionSource, SessionStore
from gateway.turn_context import TurnContext
from gateway.run_turn import GatewayTurnMixin
from gateway.run_turn_runner import TurnRunner

spec = importlib.util.spec_from_file_location(
    "pav53_update_candidate_plugin", ROOT / "candidate/__init__.py",
    submodule_search_locations=[str(ROOT / "candidate")],
)
plugin = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = plugin
spec.loader.exec_module(plugin)


class Embedder:
    def embed(self, text, kind):
        return [1.0, 0.0]


class GatewayQdrantAcceptanceTests(unittest.TestCase):
    def _run_case(self, concurrent, action="update"):
        from qdrant_client import QdrantClient, models
        from mem0 import Memory
        from mem0.memory.main import SQLiteManager
        from mem0.vector_stores.qdrant import Qdrant
        from pav53_update_candidate_plugin._backend import OSSBackend

        tool_name = f"mem0_{action}"
        client = _qdrant_client()
        collection = f"pav53_gateway_{uuid.uuid4().hex[:12]}"
        store = Qdrant(collection, embedding_model_dims=2, client=client)
        entity_collection = f"pav53_entities_{uuid.uuid4().hex[:12]}"
        entity_store = Qdrant(entity_collection, embedding_model_dims=2, client=client)
        memory_id, generation = str(uuid.uuid4()), str(uuid.uuid4())
        profiles_root = ROOT / "profiles"
        profiles_root.mkdir(mode=0o700, exist_ok=True)
        temp_home = tempfile.TemporaryDirectory(prefix="gateway-qdrant-", dir=profiles_root)
        home = Path(temp_home.name)
        from pav53_update_candidate_plugin._safe_capture import profile_scope
        principal = profile_scope(home)
        client.upsert(collection, [models.PointStruct(
            id=memory_id, vector=[1.0, 0.0],
            payload={
                "user_id": principal, "agent_id": "operator", "data": "before",
                "created_at": "2026-12-09T00:00:00+00:00", "_pav53_generation": generation,
                "_pav53_revision": 1, "_pav53_state": "active", "_pav53_operations": [],
            },
        )], wait=True)
        if action == "delete":
            client.upsert(entity_collection, [models.PointStruct(
                id=str(uuid.uuid4()), vector=[0.0, 1.0], payload={
                    "user_id": principal, "agent_id": "operator", "data": "Alice",
                    "linked_memory_ids": [memory_id],
                },
            )], wait=True)
        memory = object.__new__(Memory)
        memory.vector_store = store
        memory.embedding_model = Embedder()
        memory.api_version = "v1.1"
        memory.reranker = None
        memory.db = SQLiteManager(":memory:")
        memory._entity_store = entity_store
        memory._remove_memory_from_entity_store = Memory._remove_memory_from_entity_store.__get__(memory, Memory)
        real_remove_memory = memory._remove_memory_from_entity_store
        real_link_entities = Memory._link_entities_for_memory.__get__(memory, Memory)
        entity_link_failures = [0]
        def link_then_lose_checkpoint(memory_id, text, filters):
            real_link_entities(memory_id, text, filters)
            if entity_link_failures[0] == 0:
                entity_link_failures[0] += 1
                raise RuntimeError("injected interruption after Qdrant entity write")
        def remove_then_lose_checkpoint(memory_id, filters):
            real_remove_memory(memory_id, filters)
            if entity_link_failures[0] == 0:
                entity_link_failures[0] += 1
                raise RuntimeError("injected interruption after Qdrant entity cleanup")
        if action == "delete":
            memory._remove_memory_from_entity_store = remove_then_lose_checkpoint
        else:
            memory._link_entities_for_memory = link_then_lose_checkpoint
        backend = object.__new__(OSSBackend)
        backend._memory, backend._lock, backend._closed = memory, RLock(), False

        provider = plugin.Mem0MemoryProvider()
        config = {
            "mode": "oss", "user_id": principal, "agent_id": "operator", "oss": {},
            "safe_capture_version": 1,
        }
        with patch("hermes_constants.get_hermes_home", return_value=home), \
             patch("agent.secret_scope.refresh_installed_secret_scope"), \
             patch("hermes_cli.env_loader.hydrate_profile_secret_sources"), \
             patch.object(plugin, "_load_config", return_value=config), \
             patch.object(provider, "_create_backend", return_value=backend):
            provider.initialize("synthetic-session")
        self.addCleanup(client.close)
        self.addCleanup(temp_home.cleanup)
        self.addCleanup(provider.shutdown)

        manager = object.__new__(MemoryManager)
        manager._tool_to_provider = {tool_name: provider}
        manager._tool_call_keywords_cache = {}
        from agent.memory_caller_scope import bound_scope
        manager._bound_scope = bound_scope(home)
        if action == "delete":
            visible_before = backend.search("before", filters={"user_id": principal})
            self.assertIn(memory_id, {row.get("id") for row in visible_before})
        agent_obj = object.__new__(run_agent.AIAgent)
        agent_obj._memory_manager = manager
        agent_obj._session_db = None
        setattr(agent_obj, "tool_progress_callback", None)
        setattr(agent_obj, "tool_complete_callback", None)
        agent_obj._tool_guardrails = SimpleNamespace(before_call=lambda *args, **kwargs: SimpleNamespace(allows_execution=True))
        agent_obj._append_guardrail_observation = lambda name, args, result, **kwargs: result
        agent_obj._subdirectory_hints = SimpleNamespace(check_tool_call=lambda *args, **kwargs: "")
        agent_obj._context_engine_tool_names = set()
        agent_obj.verbose_logging = False
        agent_obj._trim_after_tool_batch = False
        agent_obj.quiet_mode = False
        agent_obj._should_emit_quiet_tool_messages = lambda: False
        agent_obj._interrupt_requested = False
        agent_obj._tool_worker_threads_lock = RLock()
        agent_obj._tool_worker_threads = set()
        agent_obj._touch_activity = lambda *args, **kwargs: None
        agent_obj.log_prefix = ""
        agent_obj.session_id = "session-gateway"
        agent_obj.valid_tool_names = []
        args = {"memory_id": memory_id, "text": "after"} if action == "update" else {"memory_id": memory_id}
        call = SimpleNamespace(
            id=f"call-gateway-{action}",
            function=SimpleNamespace(name=tool_name, arguments=json.dumps(args, separators=(",", ":"))),
        )
        calls = [call]
        tool_results = []

        if concurrent:
            calls.append(SimpleNamespace(id="call-other", function=SimpleNamespace(name="read_file", arguments="{}")))

        assistant_message = SimpleNamespace(tool_calls=calls)
        completed_batches = []
        def run_conversation(*message_args, **kwargs):
            for _ in range(2):
                messages = []
                run_agent.AIAgent._execute_tool_calls(agent_obj, assistant_message, messages, "task-gateway")
                if not concurrent:
                    tool_results.extend(row.get("content") for row in messages if row.get("role") == "tool")
            authorities.append(current_operation_authority())
            if concurrent:
                for batch in completed_batches:
                    outcome = next(item for item in batch.results if item is not None and item.ref.name == tool_name)
                    tool_results.append(outcome.result)
            return {"final_response": "synthetic done", "messages": [], "api_calls": 0, "completed": True, "tools": [], "agent_persisted": False}
        agent_obj.run_conversation = run_conversation
        from plugins.platforms.discord.adapter import DiscordAdapter, MessageDeduplicator, discord
        if discord is None:
            import plugins.platforms.discord.adapter as discord_adapter_module
            discord = SimpleNamespace(
                DMChannel=type("DMChannel", (), {}),
                Thread=type("Thread", (), {}),
                TextChannel=type("TextChannel", (), {}),
                MessageType=SimpleNamespace(default=0, reply=1),
            )
            discord_adapter_module.discord = discord
        adapter = object.__new__(DiscordAdapter)
        adapter.platform = Platform.DISCORD
        adapter.gateway_runner = None
        adapter._owner_profile = None
        adapter._ready_event = asyncio.Event()
        adapter._ready_event.set()
        adapter._text_batch_delay_seconds = 0
        adapter._bot_tag_debounce_until = {}
        adapter._dedup = MessageDeduplicator()
        adapter._client = SimpleNamespace(user=SimpleNamespace(id=999))
        adapter._allowed_user_ids = {"42"}
        adapter._allowed_role_ids = set()
        adapter._is_pairing_approved_user = lambda user_id: False
        adapter._should_auto_tts_for_chat = lambda chat_id: False
        async def collect_media(attachments):
            return [], [], [], None
        adapter._collect_attachment_media = collect_media
        adapter._get_effective_topic = lambda channel, is_thread=False: None
        adapter._resolve_channel_skills = lambda channel_id, parent_id=None: None
        adapter._resolve_channel_prompt = lambda channel_id, parent_id=None: None
        from gateway.platforms.base import BasePlatformAdapter
        captured_events = []
        captured_sessions = []
        authorities = []
        adapter._message_handler = None
        adapter._active_sessions = {}
        adapter._session_tasks = {}
        adapter._background_tasks = set()
        adapter._expected_cancelled_tasks = set()
        adapter._topic_recovery_fn = None
        adapter._drop_unresolved = lambda event: False
        adapter._event_session_key = lambda event: "session-gateway"
        async def noop_async(*args, **kwargs):
            return None
        adapter._pending_messages = {}
        adapter._requeue_counts = {}
        adapter._streaming_tts_completed_turns = set()
        adapter._run_processing_hook = noop_async
        adapter._notify_turn_error = noop_async
        adapter._start_typing_refresh = lambda *args, **kwargs: None
        adapter._media_delivery_scope = lambda source: nullcontext()
        adapter._release_turn_marker = noop_async
        adapter._stop_typing_refresh = noop_async
        adapter._fire_post_delivery_callback = noop_async
        adapter._flush_text_debounce_now = noop_async
        adapter._finish_session_task = BasePlatformAdapter._finish_session_task.__get__(adapter, DiscordAdapter)
        adapter._streaming_tts_turn_key = lambda *args, **kwargs: None
        adapter._process_message_background = BasePlatformAdapter._process_message_background.__get__(adapter, DiscordAdapter)
        adapter._start_session_processing = BasePlatformAdapter._start_session_processing.__get__(adapter, DiscordAdapter)
        adapter.handle_message = BasePlatformAdapter.handle_message.__get__(adapter, DiscordAdapter)
        dm_channel = object.__new__(discord.DMChannel)
        dm_channel.id = 51
        discord_message = SimpleNamespace(
            id=int(_TEST_MESSAGE_ID), content=f"synthetic {action}", channel=dm_channel,
            author=SimpleNamespace(id=42, name="Pavlo", display_name="Pavlo", bot=False),
            guild=None, attachments=[], message_snapshots=[], reference=None,
            created_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc),
            type=discord.MessageType.default,
        )
        gateway_errors = []
        from gateway.run import GatewayRunner
        gateway_runner = object.__new__(GatewayRunner)
        session_config = GatewayConfig(
            sessions_dir=home / "sessions", write_sessions_json=True, multiplex_profiles=False,
        )
        with ExitStack() as stack:
            stack.enter_context(patch("hermes_constants.get_hermes_home", return_value=home))
            session_store = SessionStore(session_config.sessions_dir, session_config)
            scratch_session_db = session_store._open_persistence_for_active_scope(home=home)
        self.assertIsNotNone(scratch_session_db)
        session_store._db = scratch_session_db
        self.addCleanup(scratch_session_db.close)
        gateway_runner.config = session_config
        gateway_runner._busy_text_mode = "interrupt"
        gateway_runner._human_delay = None
        gateway_runner._busy_text_timing = None
        gateway_runner.session_store = session_store
        gateway_runner._handle_adapter_fatal_error = noop_async
        gateway_runner._handle_active_session_busy_message = noop_async
        gateway_runner._standalone_launch_scope = lambda: nullcontext()
        gateway_runner.adapters = {Platform.DISCORD: adapter}
        gateway_runner._hm_estop_gate = lambda event, source, is_internal: None
        gateway_runner._session_key_for_source = lambda source: "session-gateway"
        async def pre_gateway_dispatch(event, source):
            return event
        gateway_runner._hm_pre_gateway_dispatch_hook = pre_gateway_dispatch
        gateway_runner._scale_to_zero_note_real_inbound = lambda: None
        gateway_runner._hm_pending_reply_intercepts = noop_async
        gateway_runner._hm_evict_idle_stale_agent = lambda key: None
        gateway_runner._hm_evict_reaped_agent = lambda key: None
        gateway_runner._is_session_running = lambda key: False
        async def no_idle_command(event, source, session_key):
            return False, None
        gateway_runner._hm_dispatch_idle_commands = no_idle_command
        gateway_runner._external_drain_active = False
        gateway_runner._is_telegram_topic_root_lobby = lambda source: False
        gateway_runner._claim_active_session_slot = lambda key, source: (None, None)
        gateway_runner._hm_rescue_orphaned_fifo = lambda event, source, internal, key: (event, source, internal)
        gateway_runner._session_state = lambda key: SimpleNamespace(turn=SimpleNamespace(
            lease=None, agent=None, event=None, started_ts=None,
        ))
        gateway_runner._begin_session_run_generation = lambda key: 1
        gateway_runner._persist_active_agents = lambda: None
        async def capture_resolved_session(event, source):
            captured_events.append(event)
            result = await GatewayRunner._hmwa_resolve_session(gateway_runner, event, source)
            captured_sessions.append(result[1])
            return result
        turn_display = SimpleNamespace(
            user_config={}, platform_key="discord", needs_progress_queue=False,
            resolve_display_setting=lambda *args, **kwargs: False,
            _live_status_adapter=None, _live_status_mode=None, _thinking_enabled=False,
            progress_mode="off", progress_grouping=None, tool_progress_enabled=False,
            log_queue=None, enabled_toolsets=[], disabled_toolsets=[], log_mode_enabled=False,
            interim_assistant_messages_enabled=False, _native_slack_task_cards=False,
        )
        gateway_runner._hmwa_resolve_session = capture_resolved_session
        gateway_runner._recover_telegram_topic_thread_id = lambda source: None
        gateway_runner._is_telegram_topic_lane = lambda source: False
        gateway_runner._hmwa_prepare_turn = GatewayRunner._hmwa_prepare_turn.__get__(gateway_runner, GatewayRunner)
        gateway_runner._set_session_env = lambda context: None
        gateway_runner._pinned_session_context_prompt = lambda *args, **kwargs: ""
        gateway_runner._hmwa_acquire_turn_lease = noop_async
        gateway_runner._mark_durable_active_turn = noop_async
        async def keep_history(event, source, session_entry, session_key, history, *args):
            return history
        gateway_runner._hmwa_run_session_hygiene = keep_history
        gateway_runner._hmwa_first_contact_notes = noop_async
        gateway_runner._voice_channel_sidecar_note = lambda *args: None
        async def prepare_inbound_text(*, event, **kwargs):
            return event.text
        gateway_runner._prepare_profile_scoped_inbound_message_text = prepare_inbound_text
        gateway_runner._hmwa_apply_message_timestamp = lambda event, text: (text, None, None)
        gateway_runner._set_pending_turn_sidecar_notes = lambda *args: None
        gateway_runner._delivery_adapter_for = lambda source: None
        gateway_runner._bind_adapter_run_generation = lambda *args: None
        gateway_runner.hooks = SimpleNamespace(emit=noop_async)
        gateway_runner._pinned_channel_inputs = lambda key, prompt, source, internal: (prompt, source)
        gateway_runner._persist_prompt_pins = noop_async
        gateway_runner._hmwa_stop_typing_for_turn = noop_async
        gateway_runner._is_session_run_current = lambda *args: True
        async def shape_response(agent_result, *args, **kwargs):
            return agent_result.get("final_response"), False, []
        gateway_runner._hmwa_shape_agent_response = shape_response
        gateway_runner._hmwa_prepend_reasoning = lambda result, response, source, silent: response
        gateway_runner._hmwa_runtime_footer_line = lambda *args, **kwargs: None
        gateway_runner._hmwa_post_turn_hooks = noop_async
        gateway_runner._hmwa_classify_turn_failure = lambda *args, **kwargs: (False, False, False)
        async def keep_response(agent_result, response, session_entry, session_key, source, **kwargs):
            return response, session_entry
        gateway_runner._hmwa_compression_exhaustion_reset = keep_response
        gateway_runner._session_db = None
        gateway_runner._hmwa_persist_turn_transcript = GatewayRunner._hmwa_persist_turn_transcript.__get__(gateway_runner, GatewayRunner)
        gateway_runner._refresh_agent_cache_message_count = noop_async
        gateway_runner._hmwa_deliver_turn_response = noop_async
        gateway_runner._clear_session_env = lambda *args: None
        async def fail_agent(error, *args, **kwargs):
            gateway_errors.append(error)
            raise error
        gateway_runner._hmwa_agent_error_reply = fail_agent
        gateway_runner._profile_scope_for_source = lambda source: _test_hermes_home(home)
        gateway_runner._run_agent_display_settings = lambda source: turn_display
        gateway_runner._resolve_session_agent_runtime = lambda **kwargs: ("fixture-model", {"provider": "fixture"})
        gateway_runner._resolve_session_reasoning_config = lambda **kwargs: None
        gateway_runner._resolve_session_service_tier = lambda **kwargs: None
        gateway_runner._provider_routing = SimpleNamespace()
        gateway_runner._resolve_turn_agent_config = lambda *args, **kwargs: {"model": "fixture-model", "runtime": {"provider": "fixture"}}
        gateway_runner._resolve_turn_agent = lambda *args, **kwargs: (agent_obj, False)
        gateway_runner._wire_turn_agent_callbacks = lambda *args, **kwargs: None
        gateway_runner._load_turn_history = lambda *args, **kwargs: ([], None, [])
        gateway_runner._prepare_turn_message = lambda *args, **kwargs: (None, None)
        gateway_runner._sync_session_after_run = lambda *args, **kwargs: (False, "session-gateway", 0)
        gateway_runner._finish_stream_consumer = lambda *args, **kwargs: None
        gateway_runner._run_agent_bind_turn_wiring = lambda *args, **kwargs: None
        gateway_runner._run_agent_start_streaming_tts = lambda *args, **kwargs: None
        gateway_runner._run_agent_stream_consumer_task = noop_async
        gateway_runner._run_agent_track_agent = noop_async
        gateway_runner._run_agent_monitor_for_interrupt = noop_async
        gateway_runner._run_agent_notify_long_running = noop_async
        gateway_runner._run_agent_finalize_streaming_tts = noop_async
        async def no_pending(*args, **kwargs):
            return None, None
        gateway_runner._run_agent_drain_pending = no_pending
        gateway_runner._run_agent_evict_on_fallback = lambda *args, **kwargs: None
        gateway_runner._run_agent_mark_streamed_delivery = noop_async
        gateway_runner._run_agent_schedule_bubble_cleanup = lambda *args, **kwargs: None
        gateway_runner._run_agent_inner = GatewayRunner._run_agent_inner.__get__(gateway_runner, GatewayRunner)
        gateway_runner._run_agent = GatewayRunner._run_agent.__get__(gateway_runner, GatewayRunner)
        gateway_runner._run_post_turn_hooks = noop_async
        gateway_runner._restore_pending_one_turn_model_override = lambda *args, **kwargs: None
        gateway_runner._clear_durable_active_turn = noop_async
        gateway_runner._release_running_agent_state = lambda *args, **kwargs: None
        gateway_runner._release_turn_lease = lambda *args, **kwargs: None
        self.assertIs(GatewayRunner._handle_message_with_agent.__get__(gateway_runner, GatewayRunner).__func__, GatewayRunner._handle_message_with_agent)
        gateway_runner._handle_message_with_agent = GatewayRunner._handle_message_with_agent.__get__(gateway_runner, GatewayRunner)
        production_handle_message = GatewayRunner._handle_message.__get__(gateway_runner, GatewayRunner)
        async def checked_handle_message(event):
            try:
                return await production_handle_message(event)
            except BaseException as error:
                gateway_errors.append(error)
                raise
        gateway_runner._handle_message = checked_handle_message
        adapter.gateway_runner = gateway_runner
        gateway_runner._wire_adapter_handlers(
            adapter,
            authorization_check=lambda *args, **kwargs: True,
            platform_event_handler=noop_async,
        )
        async def dispatch_and_wait(message):
            accepted = await adapter._dispatch_discord_message(message)
            tasks = tuple(adapter._background_tasks)
            if tasks:
                await asyncio.gather(*tasks)
            return accepted
        def resolve_fixture_agent(turn_runner, *args, **kwargs):
            turn_runner._ctx.agent_holder[0] = agent_obj
            return agent_obj, False
        with ExitStack() as stack:
            stack.enter_context(patch("mem0.memory.main.extract_entities", return_value=[("PERSON", "Alice")]))
            stack.enter_context(patch("gateway.run_turn.build_session_context", return_value={}))
            stack.enter_context(patch("gateway.run._resolve_gateway_model", return_value="fixture-model"))
            stack.enter_context(patch("gateway.authz_mixin._auth_env", side_effect=lambda key: "42" if key == "DISCORD_ALLOWED_USERS" else ""))
            stack.enter_context(patch("gateway.run_heartbeat_acceptance.heartbeat_owner_is_current", return_value=True))
            stack.enter_context(patch("gateway.run._float_env", return_value=0.0))
            stack.enter_context(patch.object(TurnRunner, "_resolve_turn_agent", new=resolve_fixture_agent))
            stack.enter_context(patch.object(TurnRunner, "_wire_turn_agent_callbacks", new=lambda *args, **kwargs: None))
            stack.enter_context(patch.object(TurnRunner, "_sync_session_after_run", new=lambda *args, **kwargs: (False, "session-gateway", 0)))
            if concurrent:
                import model_tools
                def middleware(agent, **managed_kwargs):
                    call_args = managed_kwargs["function_args"]
                    managed_kwargs["begin_execution"]()
                    result = managed_kwargs["execute"](call_args)
                    return SimpleNamespace(
                        result=result, args=call_args,
                        middleware_trace=managed_kwargs.get("tool_request_middleware_trace") or [],
                        blocked=False, dispatched=True, data_use=None,
                    )
                def collect_batch(_agent, _messages, _task_id, batch, _budget):
                    completed_batches.append(batch)
                    return True
                stack.enter_context(patch.object(candidate_tool_executor, "_run_agent_tool_execution_middleware", side_effect=middleware))
                stack.enter_context(patch.object(candidate_tool_executor, "_append_batch_results", side_effect=collect_batch))
                stack.enter_context(patch.object(candidate_tool_executor, "_finalize_tool_batch"))
                stack.enter_context(patch.object(candidate_inline_executors, "emit_terminal_post_tool_call"))
                stack.enter_context(patch.object(candidate_inline_executors, "apply_transform_tool_result", side_effect=lambda *args, **kwargs: kwargs["result"]))
                stack.enter_context(patch.object(model_tools, "handle_function_call", return_value="{}"))
                stack.enter_context(patch("agent.tool_dispatch_helpers._plan_tool_batch_segments", return_value=[("parallel", calls)]))
            else:
                import model_tools
                def middleware(agent, **managed_kwargs):
                    call_args = managed_kwargs["function_args"]
                    result = managed_kwargs["execute"](call_args)
                    return SimpleNamespace(
                        result=result, args=call_args,
                        middleware_trace=managed_kwargs.get("middleware_trace") or [],
                        blocked=False, dispatched=True, data_use=frozenset(),
                    )
                stack.enter_context(patch.object(candidate_tool_executor, "_run_agent_tool_execution_middleware", side_effect=middleware))
                stack.enter_context(patch.object(candidate_tool_executor, "_finalize_tool_batch"))
                stack.enter_context(patch.object(candidate_tool_executor, "_print_tool_completed"))
                stack.enter_context(patch.object(candidate_tool_executor, "emit_terminal_post_tool_call"))
                stack.enter_context(patch.object(candidate_inline_executors, "emit_terminal_post_tool_call"))
                stack.enter_context(patch.object(candidate_inline_executors, "apply_transform_tool_result", side_effect=lambda *args, **kwargs: kwargs["result"]))
                stack.enter_context(patch.object(model_tools, "handle_function_call", return_value="{}"))
            self.assertTrue(asyncio.run(dispatch_and_wait(discord_message)))
        self.assertEqual(gateway_errors, [])
        self.assertEqual(len(captured_events), 1)
        transcript = asyncio.run(gateway_runner.async_session_store.load_transcript(captured_sessions[0].session_id))
        self.assertEqual(sum(row.get("role") == "user" for row in transcript), 1, repr(transcript))
        self.assertEqual(sum(row.get("role") == "assistant" for row in transcript), 1)
        self.assertIn(f"synthetic {action}", [row.get("content") for row in transcript])
        self.assertIn("synthetic done", [row.get("content") for row in transcript])
        event = captured_events[0]
        source = event.source
        self.assertTrue(event._gateway_accepted)
        self.assertEqual(source.user_id, "42")
        self.assertEqual(source.message_id, _TEST_MESSAGE_ID)
        self.assertEqual(len(authorities), 1)
        self.assertEqual(authorities[0].actor, "discord:42")
        results = [json.loads(raw) for raw in tool_results]
        stored = client.retrieve(collection, ids=[memory_id], with_payload=True, with_vectors=False)[0]
        self.assertEqual(len(results), 2)
        self.assertEqual([row.get("result") for row in results], [None, "applied"], repr(results))
        expected_error = (
            "Update failed: injected interruption after Qdrant entity write"
            if action == "update" else
            "Delete failed: injected interruption after Qdrant entity cleanup"
        )
        self.assertEqual(results[0].get("error"), expected_error)
        self.assertEqual(entity_link_failures[0], 1)
        self.assertEqual(stored.payload["_pav53_revision"], 2)
        self.assertEqual(len(stored.payload["_pav53_operations"]), 1)
        self.assertEqual(results[1]["operation_id"], stored.payload["_pav53_operations"][0]["operation_id"])
        self.assertEqual(len(memory.db.get_history(memory_id)), 1)
        entity_rows = entity_store.list(filters={"user_id": principal, "agent_id": "operator"}, top_k=10000)
        if isinstance(entity_rows, (list, tuple)) and entity_rows and isinstance(entity_rows[0], list):
            entity_rows = entity_rows[0]
        if action == "update":
            self.assertEqual(stored.payload["data"], "after")
            self.assertEqual(stored.payload["_pav53_state"], "active")
            self.assertEqual(len(entity_rows), 1)
            self.assertEqual(entity_rows[0].payload["data"], "Alice")
            self.assertEqual(entity_rows[0].payload["linked_memory_ids"], [memory_id])
            self.assertFalse(provider._capture_store.is_denied("after"))
        else:
            self.assertEqual(stored.payload["data"], "before")
            self.assertEqual(stored.payload["_pav53_state"], "deleted")
            self.assertEqual(len(entity_rows), 0)
            history = memory.db.connection.execute("SELECT event,is_deleted FROM history WHERE memory_id=?", (memory_id,)).fetchall()
            self.assertEqual(history, [("DELETE", 1)])
            self.assertIsNone(backend.get(memory_id))
            self.assertEqual(backend.search("before", filters={"user_id": principal}), [])
        self.assertTrue(provider._capture_store.is_denied("before"))
        denied_message = SimpleNamespace(**vars(discord_message))
        denied_message.id = int(_TEST_MESSAGE_ID) + 1
        denied_message.author = SimpleNamespace(id=43, name="Other", display_name="Other", bot=False)
        self.assertFalse(asyncio.run(dispatch_and_wait(denied_message)))
        self.assertEqual(len(captured_events), 1)

    def test_gateway_context_to_qdrant_update_through_sequential_dispatch(self):
        self._run_case(concurrent=False)

    def test_gateway_context_to_qdrant_update_through_parallel_dispatch(self):
        self._run_case(concurrent=True)

    def test_gateway_context_to_qdrant_delete_through_sequential_dispatch(self):
        self._run_case(concurrent=False, action="delete")

    def test_gateway_context_to_qdrant_delete_through_parallel_dispatch(self):
        self._run_case(concurrent=True, action="delete")


if __name__ == "__main__":
    unittest.main()

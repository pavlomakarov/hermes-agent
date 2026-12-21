"""Kanban board watcher methods for GatewayRunner.

Background loops that subscribe to kanban boards, deliver notifications and
artifacts, and drive the multi-agent dispatcher. They use only ``self`` state,
so they live on a mixin ``GatewayRunner`` inherits. Per-tick work lives in
``kanban_watchers_notifier`` / ``kanban_watchers_dispatcher``; shared plumbing
in ``kanban_watchers_common``.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from pathlib import Path
from typing import Any, Optional

from gateway.kanban_watchers_common import (
    _acquire_singleton_lock,
    _kanban_dispatch_allowed,
    _kanban_lifecycle_draining,
    _release_singleton_lock,
    _resolve_auto_decompose_settings,
    _gc_retention_days,
    _to_thread_process_service,
    logger,
)
from gateway.kanban_watchers_notifier import _KanbanNotification, _notifier_collect
from gateway.kanban_watchers_dispatcher import (
    _KanbanDispatcher,
    _log_spawn_results,
    _resolve_dispatcher_settings,
)

_IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
_VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".3gp"}
_GC_INTERVAL_SECONDS = 3600.0
_HEALTH_WINDOW = 6


class GatewayKanbanWatchersMixin:
    """Kanban watcher / notifier / dispatcher loops for GatewayRunner."""

    def _owns_kanban_dispatcher_lock(self) -> bool:
        handles = getattr(self, "_kanban_dispatcher_lock_handles", None)
        if handles is None:
            return getattr(self, "_kanban_dispatcher_lock_handle", None) is not None
        from hermes_cli import kanban_db
        root = kanban_db.kanban_home().resolve()
        return handles.get(str(root)) is not None

    def _release_kanban_dispatcher_lock(self, root: Optional[str] = None) -> None:
        """Clear notifier-visible ownership before releasing the OS lock."""
        handles = getattr(self, "_kanban_dispatcher_lock_handles", None)
        if handles is None:
            handle = getattr(self, "_kanban_dispatcher_lock_handle", None)
            self._kanban_dispatcher_lock_handle = None
            _release_singleton_lock(handle)
            return
        if root is not None:
            handle = handles.pop(str(Path(root).resolve()), None)
            if getattr(self, "_kanban_dispatcher_lock_handle", None) is handle:
                self._kanban_dispatcher_lock_handle = None
            _release_singleton_lock(handle)
            return
        released: set[int] = set()
        for handle in list(handles.values()):
            if handle is not None and id(handle) not in released:
                _release_singleton_lock(handle)
                released.add(id(handle))
        handles.clear()
        legacy = getattr(self, "_kanban_dispatcher_lock_handle", None)
        self._kanban_dispatcher_lock_handle = None
        if legacy is not None and id(legacy) not in released:
            _release_singleton_lock(legacy)

    async def _sleep_between_ticks(self, interval: float) -> None:
        """Sleep *interval* (floored to 1s) in 1s slices so stop() never waits a full interval."""
        interval = max(interval, 1.0)
        slept = 0.0
        while slept < interval and self._running:
            await asyncio.sleep(min(1.0, interval - slept))
            slept += 1.0

    async def _kanban_notifier_watcher(self, interval: float = 5.0) -> None:
        """Poll ``kanban_notify_subs`` and deliver terminal events to users.

        Per subscription, claims ``task_events`` newer than the stored cursor
        (kinds in TERMINAL_KINDS), sends one message per event, then advances
        the cursor. The subscription is removed only when the task is
        ``archived``: ``done`` is reversible, so the cursor — not unsubscribing
        — is the dedup mechanism (unsub-on-terminal dropped users when the
        dispatcher respawned a crashed task). All SQLite work runs in a thread;
        one tick's failure never stops the next.
        """
        from gateway.kanban_watchers_common import _profile_kanban_targets
        targets = _profile_kanban_targets(self, enable_key="notify_in_gateway")
        if not targets:
            logger.info("kanban notifier: disabled or no usable profile Kanban roots")
            return
        from gateway.config import Platform as _Platform
        try:
            from hermes_cli import kanban_db as _kb
        except Exception:
            logger.warning("kanban notifier: kanban_db not importable; notifier disabled")
            return

        sub_fail_counts: dict[tuple, int] = getattr(self, "_kanban_sub_fail_counts", {})
        self._kanban_sub_fail_counts = sub_fail_counts
        self._kanban_notifier_profile = targets[0][0]

        # Initial delay so the gateway can finish wiring adapters.
        await asyncio.sleep(5)
        gc_next_at: dict[str, float] = {}

        while self._running:
            try:
                from gateway.run import _profile_runtime_scope
                for notifier_profile, profile_home, root, _profile_config in targets:
                    root_key = str(root)
                    gc_due = time.monotonic() >= gc_next_at.get(root_key, 0.0)
                    if gc_due:
                        gc_next_at[root_key] = time.monotonic() + _GC_INTERVAL_SECONDS
                    with _profile_runtime_scope(profile_home, hydrate_secrets=False):
                        retention = _gc_retention_days() if gc_due else 30
                        deliveries = await _to_thread_process_service(
                            lambda: _notifier_collect(
                                self, _kb, notifier_profile=notifier_profile,
                                gc_due=gc_due, gc_retention_days=retention,
                            )
                        )
                        scoped_home = _kb.scoped_kanban_home()
                        for delivery in deliveries:
                            delivery["kanban_home"] = str(scoped_home) if scoped_home else None
                            await _KanbanNotification(
                                self, delivery, platform_cls=_Platform, sub_fail_counts=sub_fail_counts,
                            ).deliver()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("kanban notifier tick failed: %s", exc)
            await self._sleep_between_ticks(interval)

    def _kanban_sub_op(
        self, board: Optional[str], op: str, sub: dict, *, kanban_home: Optional[str] = None, **extra: Any,
    ) -> Any:
        """Sync helper (runs in to_thread): call ``kanban_db_notify.<op>`` for one subscription on its board."""
        from hermes_cli import kanban_db as _kb
        from hermes_cli import kanban_db_connect as _kbc
        from hermes_cli import kanban_db_notify as _kbn
        # Cursor writes are machine flow: the sub's board slug must resolve
        # through the env pin on a dispatcher-pinned box (same as the notifier
        # tick), or advance/rewind land on a per-slug DB the notifier never
        # reads and cursors silently reset.
        scope = _kb.kanban_home_scope(kanban_home) if kanban_home else contextlib.nullcontext()
        with scope, _kb.pin_first_board_resolution():
            conn = _kbc.connect(board=board)
            try:
                return getattr(_kbn, op)(
                    conn, task_id=sub["task_id"], platform=sub["platform"], chat_id=sub["chat_id"],
                    thread_id=sub.get("thread_id") or "", **extra,
                )
            finally:
                conn.close()

    def _kanban_advance(
        self, sub: dict, cursor: int, board: Optional[str] = None, kanban_home: Optional[str] = None,
    ) -> None:
        self._kanban_sub_op(board, "advance_notify_cursor", sub, kanban_home=kanban_home, new_cursor=cursor)

    def _kanban_unsub(self, sub: dict, board: Optional[str] = None, kanban_home: Optional[str] = None) -> None:
        self._kanban_sub_op(board, "remove_notify_sub", sub, kanban_home=kanban_home)

    def _kanban_rewind(
        self, sub: dict, claimed_cursor: int, old_cursor: int, board: Optional[str] = None,
        kanban_home: Optional[str] = None,
    ) -> None:
        """Undo a claimed notification cursor after send failure."""
        self._kanban_sub_op(
            board, "rewind_notify_cursor", sub, kanban_home=kanban_home,
            claimed_cursor=claimed_cursor, old_cursor=old_cursor,
        )

    async def _deliver_kanban_artifacts(self, *, adapter, chat_id: str, metadata: dict, event_payload: Optional[dict], task) -> None:
        """Upload artifact files referenced by a completed kanban task.

        Sources, in priority order: ``event_payload['artifacts']``,
        ``event_payload['summary']``, then ``task.result`` (legacy). Paths are
        deduplicated, missing files are skipped (may be mentioned for
        reference only), and upload errors are logged, never raised.
        """
        raw_paths: list[str] = []
        prose_paths: list[str] = []
        if isinstance(event_payload, dict):
            raw = event_payload.get("artifacts")
            if isinstance(raw, (list, tuple)):
                raw_paths += [item for item in raw if isinstance(item, str)]
            summary = event_payload.get("summary")
            if isinstance(summary, str) and summary:
                prose_paths += adapter.extract_local_files(summary)[0]
        if task is not None and getattr(task, "result", None):
            prose_paths += adapter.extract_local_files(str(task.result))[0]
        # A staged copy and the scratch original it was copied from are the
        # same deliverable; on a review handoff the original still exists, so
        # prose mentions of it must not upload the file a second time.
        staged_names = {os.path.basename(p) for p in raw_paths}
        raw_paths += [p for p in prose_paths if os.path.basename(p) not in staged_names]
        candidates: list[str] = []
        for path in raw_paths:
            expanded = os.path.expanduser(path) if path else ""
            if expanded and expanded not in candidates and os.path.isfile(expanded):
                candidates.append(expanded)
        if not candidates:
            return

        from gateway.platforms.base import BasePlatformAdapter
        candidates = BasePlatformAdapter.filter_local_delivery_paths(candidates)
        if not candidates:
            return

        from urllib.parse import quote as _quote

        # Images ride one send_multiple_images call (batch uploads on Signal/Slack).
        image_paths = [p for p in candidates if Path(p).suffix.lower() in _IMAGE_EXTS]
        other_paths = [p for p in candidates if Path(p).suffix.lower() not in _IMAGE_EXTS]
        if image_paths:
            try:
                batch = [(f"file://{_quote(p)}", "") for p in image_paths]
                await adapter.send_multiple_images(chat_id=chat_id, images=batch, metadata=metadata)
            except Exception as exc:
                logger.warning("kanban notifier: image batch upload failed: %s", exc)
        for path in other_paths:
            try:
                if Path(path).suffix.lower() in _VIDEO_EXTS:
                    await adapter.send_video(chat_id=chat_id, video_path=path, metadata=metadata)
                else:
                    await adapter.send_document(chat_id=chat_id, file_path=path, metadata=metadata)
            except Exception as exc:
                logger.warning("kanban notifier: artifact upload (%s) failed: %s", path, exc)

    def _kanban_dispatcher_boot(self) -> Optional[tuple]:
        """Resolve config, kanban_db and the singleton lock; None when the dispatcher must not run.

        Config is read once at boot (restart to apply), except the auto-decompose
        toggle which is re-read every tick. The env var is an escape hatch to
        disable without editing YAML.
        """
        try:
            from hermes_cli.config import load_config as _load_config
        except Exception:
            logger.warning("kanban dispatcher: config loader unavailable; disabled")
            return None
        env_override = os.environ.get("HERMES_KANBAN_DISPATCH_IN_GATEWAY", "").strip().lower()
        if env_override in {"0", "false", "no", "off"}:
            logger.info("kanban dispatcher: disabled via HERMES_KANBAN_DISPATCH_IN_GATEWAY env")
            return None
        try:
            cfg = _load_config()
        except Exception as exc:
            logger.warning("kanban dispatcher: cannot load config (%s); disabled", exc)
            return None
        kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
        if not kanban_cfg.get("dispatch_in_gateway", True):
            logger.info("kanban dispatcher: disabled via config kanban.dispatch_in_gateway=false")
            return None
        try:
            from hermes_cli import kanban_db as _kb
        except Exception:
            logger.warning("kanban dispatcher: kanban_db not importable; dispatcher disabled")
            return None

        # One process lock per effective Kanban root. Profiles sharing a root
        # still serialize; isolated profile roots can dispatch independently.
        self._kanban_dispatcher_lock_handles = getattr(self, "_kanban_dispatcher_lock_handles", {})
        root = _kb.kanban_home().resolve()
        root_key = str(root)
        if root_key in self._kanban_dispatcher_lock_handles:
            return _load_config, _kb, kanban_cfg
        _lock_path = root / "kanban" / ".dispatcher.lock"
        _lock_handle, _lock_state = _acquire_singleton_lock(_lock_path)
        if _lock_state == "contended":
            logger.info("kanban dispatcher: another gateway already holds the dispatcher "
                        "lock (%s); this gateway will NOT dispatch.", _lock_path)
            return None
        if _lock_state == "held":
            self._kanban_dispatcher_lock_handles[root_key] = _lock_handle  # hold for process lifetime
            self._kanban_dispatcher_lock_handle = _lock_handle
            logger.info("kanban dispatcher: holding singleton dispatcher lock (%s)", _lock_path)
        else:
            logger.warning("kanban dispatcher: advisory lock unavailable at %s; proceeding "
                           "on config control alone.", _lock_path)
        return _load_config, _kb, kanban_cfg

    async def _kanban_dispatcher_watcher(self) -> None:
        """Embedded kanban dispatcher — one tick every `dispatch_interval_seconds`.

        Gated by `kanban.dispatch_in_gateway` (default True); when false the
        loop exits and an external `hermes kanban daemon` is expected. Each
        tick runs :func:`kanban_db_dispatch.dispatch_once` in a thread; one tick's
        failure never stops the next. Shutdown: ``self._running`` is checked
        between ticks and the in-flight ``to_thread`` returns on its own.
        """
        try:
            from gateway.kanban_watchers_common import _profile_kanban_targets
            from gateway.run import _profile_runtime_scope
            targets = []
            for profile, profile_home, root, _profile_config in _profile_kanban_targets(
                self, enable_key="dispatch_in_gateway",
            ):
                with _profile_runtime_scope(profile_home, hydrate_secrets=False):
                    boot = self._kanban_dispatcher_boot()
                    if boot is None:
                        continue
                    load_config, kb, kanban_cfg = boot
                    settings = _resolve_dispatcher_settings(kanban_cfg, kb)
                    targets.append({
                        "profile": profile, "profile_home": profile_home, "root": root,
                        "load_config": load_config, "kb": kb, "settings": settings,
                        "dispatcher": _KanbanDispatcher(kb, settings), "interval": settings.interval,
                        "bad_ticks": 0, "last_warn_at": 0, "next_tick": 0.0,
                    })
            if not targets:
                return

            await asyncio.sleep(5)
            from hermes_cli import kanban_db_dispatch as _kbd
            from gateway.dispatcher_stuck_aggregation import IncidentEpisodes
            incidents = {(target["root"], target["profile"]): IncidentEpisodes() for target in targets}
            logger.info("kanban dispatcher: embedded in gateway for %d Kanban root(s)", len(targets))
            while self._running:
                for target in targets:
                    if time.monotonic() < target["next_tick"]:
                        continue
                    target["next_tick"] = time.monotonic() + target["interval"]
                    try:
                        with _profile_runtime_scope(target["profile_home"], hydrate_secrets=False):
                            try:
                                pids = await _to_thread_process_service(_kbd.reap_worker_zombies)
                                if pids:
                                    logger.info("kanban dispatcher: reaped %d zombie worker(s), pids=%s", len(pids), pids)
                            except Exception:
                                logger.exception("kanban dispatcher: zombie reaper failed for profile %s", target["profile"])
                            if _kanban_lifecycle_draining(self) or not _kanban_dispatch_allowed():
                                for event in incidents[(target["root"], target["profile"])].transition(target["profile"], [], condition="paused"):
                                    logger.info("dispatcher_incident %s", event)
                                target["bad_ticks"] = 0
                                continue
                            enabled, per_tick = _resolve_auto_decompose_settings(target["load_config"])
                            dispatcher = target["dispatcher"]
                            if enabled:
                                await _to_thread_process_service(dispatcher.auto_decompose_tick, per_tick)
                            if _kanban_lifecycle_draining(self):
                                continue
                            results = await _to_thread_process_service(dispatcher.tick_once)
                            any_spawned = _log_spawn_results(results)
                            ready_pending = await _to_thread_process_service(dispatcher.ready_nonempty)
                            target["bad_ticks"] = target["bad_ticks"] + 1 if ready_pending and not any_spawned else 0
                            if target["bad_ticks"] == 0:
                                incident_events = incidents[(target["root"], target["profile"])].transition(target["profile"], results, condition="recovered")
                            elif target["bad_ticks"] >= _HEALTH_WINDOW:
                                incident_events = incidents[(target["root"], target["profile"])].transition(target["profile"], results, condition="stuck")
                            else:
                                incident_events = incidents[(target["root"], target["profile"])].transition(target["profile"], [], condition="healthy")
                            for event in incident_events:
                                logger.info("dispatcher_incident %s", event)
                            now = int(time.time())
                            if target["bad_ticks"] >= _HEALTH_WINDOW and now - target["last_warn_at"] >= 300:
                                held = _kbd.describe_suppression(res for _slug, res in (results or []))
                                logger.warning(
                                    "kanban dispatcher stuck on profile %s: ready queue non-empty for "
                                    "%d consecutive ticks but 0 workers spawned.%s Check profile health.",
                                    target["profile"], target["bad_ticks"],
                                    f" Last tick held back: {held}." if held else "",
                                )
                                target["last_warn_at"] = now
                    except asyncio.CancelledError:
                        logger.debug("kanban dispatcher: cancelled")
                        raise
                    except Exception:
                        logger.exception("kanban dispatcher tick failed for profile %s", target["profile"])
                await self._sleep_between_ticks(min(target["interval"] for target in targets))
        finally:
            self._release_kanban_dispatcher_lock()

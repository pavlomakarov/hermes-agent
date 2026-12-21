"""Plumbing shared by the kanban notifier and dispatcher loops.

Thread offload, board enumeration, live-config coercers and the singleton
dispatcher lock live here so the notifier, dispatcher and mixin modules read
them from one place.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sqlite3
from contextvars import Context
from pathlib import Path
from typing import Any, Callable, Optional

# Keep the logger name run.py used so extracted log records are unchanged.
logger = logging.getLogger("gateway.run")


def _run_in_fresh_context(
    func: Callable[..., Any], /, *args: Any, kanban_home: Path | None = None,
) -> Any:
    """Run *func* in an empty ``Context`` so request-local ContextVars stay behind.

    ``asyncio.to_thread`` copies the caller's context; a lingering
    ``delegate_task`` child marker would make ``write_txn`` false-trip for
    these process-owned writers. An empty Context keeps the DB guard intact
    for real children without exempting dispatcher writes.
    """
    def invoke() -> Any:
        if kanban_home is None:
            return func(*args)
        from hermes_cli import kanban_db
        with kanban_db.kanban_home_scope(kanban_home):
            return func(*args)

    return Context().run(invoke)


async def _to_thread_process_service(func: Callable[..., Any], /, *args: Any) -> Any:
    """Offload blocking work without request ContextVars, preserving only the scoped Kanban root."""
    from hermes_cli import kanban_db
    home = kanban_db.scoped_kanban_home()
    return await asyncio.to_thread(_run_in_fresh_context, func, *args, kanban_home=home)


def _list_boards(kb: Any) -> list:
    """Enumerate live boards; fall back to the default board when listing fails."""
    try:
        return kb.list_boards(include_archived=False)
    except Exception:
        return [kb.read_board_metadata(kb.DEFAULT_BOARD)]


def _profile_kanban_targets(
    runner: Any, *, fail_closed: bool = False, enable_key: Optional[str] = None,
) -> list[tuple[str, Path, Path, dict]]:
    """Return one watcher target per effective root, preferring the active profile among enabled candidates."""
    from gateway.run import _multiplex_profile_homes, _profile_runtime_scope
    from hermes_cli import kanban_db

    config = getattr(runner, "config", None)
    active_name = getattr(runner, "_active_profile_name", lambda: "default")() or "default"
    active_home = getattr(runner, "_hermes_home", None)
    if not active_home:
        from hermes_constants import get_hermes_home
        active_home = str(get_hermes_home())
    if getattr(config, "multiplex_profiles", False):
        homes = list(_multiplex_profile_homes(config))
        if active_home and not any(name == active_name for name, _home in homes):
            homes.insert(0, (active_name, Path(active_home)))
    else:
        if not active_home:
            return []
        homes = [(active_name, Path(active_home))]
    homes.sort(key=lambda item: item[0] != active_name)

    grouped: dict[str, list[tuple[str, Path, Path, dict]]] = {}
    for name, raw_home in homes:
        profile_home = Path(raw_home).resolve()
        try:
            with _profile_runtime_scope(profile_home, hydrate_secrets=False):
                from hermes_cli.config import load_config
                profile_config = load_config()
                root = kanban_db.kanban_home().resolve()
        except Exception as exc:
            if fail_closed:
                raise RuntimeError(f"Kanban scope is unusable for profile {name}") from exc
            logger.warning("kanban watcher: skipping profile %s with unusable Kanban scope (%s)", name, exc)
            continue
        root_key = str(root)
        grouped.setdefault(root_key, []).append(
            (str(name), profile_home, root, profile_config if isinstance(profile_config, dict) else {}),
        )

    targets: list[tuple[str, Path, Path, dict]] = []
    for candidates in grouped.values():
        eligible = candidates
        if enable_key:
            eligible = []
            for candidate in candidates:
                kanban_cfg = candidate[3].get("kanban", {})
                enabled = not isinstance(kanban_cfg, dict) or kanban_cfg.get(enable_key, True)
                if enabled:
                    eligible.append(candidate)
        if eligible:
            targets.append(eligible[0])
    return targets


def _has_due_kanban_work(runner: Any) -> bool:
    """Fail closed if any effective profile board contains dispatcher work."""
    from hermes_cli import kanban_db

    targets = _profile_kanban_targets(runner, fail_closed=True)
    if not targets:
        raise RuntimeError("no usable profile Kanban scope for scale-to-zero check")
    statuses = ("scheduled", "ready", "running", "review")
    marks = ",".join("?" for _ in statuses)
    for _profile, _profile_home, root, _config in targets:
        with kanban_db.kanban_home_scope(root):
            for meta in kanban_db.list_boards(include_archived=False):
                slug = meta.get("slug") or kanban_db.DEFAULT_BOARD
                path = kanban_db.kanban_db_path(board=slug)
                if not path.is_file():
                    continue
                uri = path.resolve().as_uri() + "?mode=ro"
                with contextlib.closing(sqlite3.connect(uri, uri=True, timeout=2)) as conn:
                    if conn.execute(
                        f"SELECT 1 FROM tasks WHERE status IN ({marks}) LIMIT 1",
                        statuses,
                    ).fetchone():
                        return True
    return False


def _board_slugs(kb: Any) -> list:
    return [b.get("slug") or kb.DEFAULT_BOARD for b in _list_boards(kb)]


def _cap_int(raw: Any) -> Optional[int]:
    """Parse one ``kanban.*`` concurrency cap: a positive int, else None (unset, invalid or < 1).

    Silent so the dispatcher's per-tick re-read cannot log every tick;
    :func:`_positive_int_setting` adds the one-time boot log lines.
    """
    if raw is None:
        return None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None
    return value if value >= 1 else None


def _positive_int_setting(kanban_cfg: dict, key: str) -> Optional[int]:
    """Parse an optional ``kanban.<key>`` int cap at boot, logging the outcome once."""
    raw = kanban_cfg.get(key)
    value = _cap_int(raw)
    if raw is not None and value is None:
        logger.warning("kanban dispatcher: invalid kanban.%s=%r (must be an integer >= 1); ignoring", key, raw)
    elif value is not None:
        logger.info("kanban dispatcher: %s=%d", key, value)
    return value

def _resolve_auto_decompose_settings(load_config: Callable[[], Any]) -> tuple[bool, int]:
    """Live (enabled, per_tick) auto-decompose settings, re-read every dispatcher tick.

    Fails safe: a config read error returns ``(False, 3)`` rather than
    re-enabling a feature the user turned off. ``per_tick`` is clamped to ``>= 1``.

    Read fresh from config on every dispatcher tick (#49638) so that flipping ``kanban.auto_decompose:
    false`` to STOP runaway fan-out takes effect on the next tick instead of requiring a gateway restart.
    Auto-decompose is a safety toggle — a user who sees it create and launch tasks they didn't intend
    reaches for this flag to halt it, and a stale boot-captured value silently ignoring that change is the
    bug reported in #49638.
    """
    try:
        cfg = load_config()
    except Exception:
        return False, 3
    kcfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
    try:
        per_tick = int(kcfg.get("auto_decompose_per_tick", 3) or 3)
    except (TypeError, ValueError):
        per_tick = 3
    return bool(kcfg.get("auto_decompose", True)), max(per_tick, 1)


def _gc_retention_days() -> int:
    """``kanban.done_sub_retention_days`` (default 30; 0 disables), re-read per sweep; fails safe to 30."""
    try:
        from hermes_cli.config import load_config

        return int(((load_config() or {}).get("kanban") or {}).get("done_sub_retention_days", 30))
    except Exception:
        return 30


def _kanban_lifecycle_draining(runner: Any) -> bool:
    # Gateway-owned state, not the subscriber/board profile's current home.
    return bool(getattr(runner, '_draining', False) or
                getattr(runner, '_external_drain_active', False))


def _kanban_dispatch_allowed() -> bool:
    """False while the global emergency stop (`hermes pause`) is engaged.

    Checked every tick before spawning, so a pause applies on the next tick;
    in-flight workers are never touched. Fails open if estop is unimportable.
    """
    try:
        from agent.estop import check_paused
    except ImportError:
        return True
    return not check_paused("kanban", logger)


def _acquire_singleton_lock(lock_path) -> tuple[Optional[object], str]:
    """Take the exclusive, non-blocking advisory lock for the sole dispatcher.

    Only one gateway machine-wide may run the embedded dispatcher: concurrent
    dispatchers double reclaim frequency and claim events, and with
    ``wal_autocheckpoint=0`` concurrent manual checkpoints can corrupt index
    pages. ``dispatch_in_gateway`` is the primary control; this is the backstop.

    Returns ``(handle, "held")`` (release via :func:`_release_singleton_lock`),
    ``(None, "contended")`` when another process holds it (caller must NOT
    dispatch), or ``(None, "unavailable")`` when locking cannot be performed
    (caller falls back to config control).
    """
    try:
        from gateway.status import _try_acquire_file_lock  # deferred; same package
    except ImportError:
        return None, "unavailable"
    try:
        Path(lock_path).parent.mkdir(parents=True, exist_ok=True)
        handle = open(str(lock_path), "a+", encoding="utf-8")  # windows-footgun: ok (append-mode lock handle, write not read)
    except OSError:
        return None, "unavailable"
    if not _try_acquire_file_lock(handle):
        handle.close()
        return None, "contended"
    return handle, "held"


def _release_singleton_lock(handle) -> None:
    """Release a lock acquired via :func:`_acquire_singleton_lock`."""
    if handle is None:
        return
    with contextlib.suppress(Exception):
        from gateway.status import _release_file_lock

        _release_file_lock(handle)
    with contextlib.suppress(Exception):
        handle.close()

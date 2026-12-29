"""Opt-in exact native worker admission. No discovery, authentication or model probes."""

from __future__ import annotations

import hashlib
from contextlib import closing
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys


class RouteRejected(ValueError):
    """A native selection must never fall through to a different worker."""


_RATE_LIMIT_ADAPTERS = ('codex', 'claude', 'agy', 'opencode')
_MAX_SHORT_RETRY_SECONDS = 10


def rate_limit_decision(*, adapter, outcome, terminal, reconciled, pinned,
                        staging, retried, retry_after, remaining):
    """Choose a candidate action, not authorization or a dispatcher transition."""
    stop = ('stop', None, 0)
    if (adapter not in _RATE_LIMIT_ADAPTERS or outcome != 'rate_limited'
            or type(terminal) is not bool or type(reconciled) is not bool
            or pinned is not False or staging is not False
            or type(retried) is not bool):
        return stop

    def valid_seconds(value):
        return type(value) in (int, float) and 0 <= value < math.inf

    if not valid_seconds(remaining) or remaining == 0:
        return stop
    if retry_after is not None and not valid_seconds(retry_after):
        return stop
    if not terminal:
        return ('wait', adapter, 0)
    if not reconciled:
        return ('reconcile', adapter, 0)
    if (not retried and retry_after is not None
            and retry_after <= _MAX_SHORT_RETRY_SECONDS and retry_after < remaining):
        return ('retry', adapter, retry_after)
    next_index = _RATE_LIMIT_ADAPTERS.index(adapter) + 1
    if next_index == len(_RATE_LIMIT_ADAPTERS):
        return stop
    return ('advance', _RATE_LIMIT_ADAPTERS[next_index], 0)


def require_provider_adapter(provider: str, adapter: str) -> None:
    expected = {
        "openai": "codex", "openai-codex": "codex",
        "anthropic": "claude", "google": "agy", "gemini": "agy",
    }.get(provider.lower(), "opencode")
    if adapter != expected:
        raise RouteRejected(f"provider requires its {expected} adapter")


def _is_pav128_pool_stage(task, route: dict) -> bool:
    return (task.id == 't_bb192d1a' and task.assignee == 'coding'
            and route.get('staging') is True and route.get('adapter') == 'opencode'
            and route.get('mcp_server') == 'opencode_pool'
            and (task.provider_override, task.model_override) == ('openai', 'gpt-6.2-sol')
            and (route.get('provider'), route.get('model')) == ('openai', 'gpt-6.2-sol'))


def require_managed_pool_route(task, route: dict) -> None:
    if (task.assignee != 'coding' or route.get('adapter') != 'opencode'
            or route.get('mcp_server') != 'opencode_pool'):
        raise RouteRejected('OpenCode requires the coding managed pool explicitly')
    if not _is_pav128_pool_stage(task, route):
        require_provider_adapter(route['provider'], 'opencode')


def resolve_route(task, config: dict, profile: dict) -> dict | None:
    """Resolve only explicitly enrolled profiles and task-authorized exact pairs."""
    native = config.get("kanban", {}).get("native_routing", {})
    routes = native.get("routes", {})
    if task.assignee not in routes:
        return None
    route = routes[task.assignee]
    if not isinstance(route, dict):
        raise RouteRejected("native enrollment must be a route mapping")
    # Candidate-only trusted exact-pair coding enrollment. Existing staging route
    # remains authoritative whenever the task is explicitly listed there.
    policy = native.get("coding_exact_allowlist") if task.assignee == "coding" else None
    if policy is not None and task.id not in route.get("authorized_task_ids", []):
        if not isinstance(policy, dict) or not isinstance(policy.get("pairs"), list):
            raise RouteRejected("invalid coding exact-pair allowlist")
        pair = (task.provider_override or profile.get("model", {}).get("provider"),
                task.model_override or profile.get("model", {}).get("default"))
        matches = [item for item in policy["pairs"] if isinstance(item, dict)
                   and (item.get("provider"), item.get("model")) == pair]
        if len(matches) != 1:
            raise RouteRejected("provider/model pair is not in trusted coding allowlist")
        if not task.current_run_id:
            raise RouteRejected("coding admission requires an authenticated current run")
        selected = matches[0]
        route = {**selected, "authorized_task_ids": [task.id],
                 "authorization_id": f"{policy.get('policy_id', '')}:{task.id}:{task.current_run_id}"}
    if not isinstance(route, dict):
        raise RouteRejected("native enrollment must be a route mapping")
    if native.get("enabled") is not True:
        raise RouteRejected("native routing is disabled")
    # Check the task pair BEFORE consulting profile defaults. An unpaired
    # override is not authorization to combine two independently chosen values.
    if bool(task.provider_override) != bool(task.model_override):
        raise RouteRejected("task provider/model overrides must be paired")
    model_config = profile.get("model", {})
    provider = task.provider_override or model_config.get("provider")
    model = task.model_override or model_config.get("default")
    if not provider or not model:
        raise RouteRejected("an exact provider/model pair is required")
    if any(not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]*", value)
           for value in (provider, model)):
        raise RouteRejected("provider/model identifiers must be literal non-option strings")
    if model.lower() in {"auto", "default", "latest", "sonnet", "opus", "haiku"}:
        raise RouteRejected("model aliases are not exact native selections")
    if (provider, model) != (route.get("provider"), route.get("model")):
        raise RouteRejected("provider/model pair is not admitted")
    authorized_tasks = route.get("authorized_task_ids", [])
    if not isinstance(authorized_tasks, list) or task.id not in authorized_tasks:
        raise RouteRejected("task has no prior native request authorization")
    authorization = route.get("authorization_id")
    if not isinstance(authorization, str) or not authorization.strip():
        raise RouteRejected("a nonempty prior authorization id is required")
    if route.get("adapter") not in {"codex", "claude", "agy", "opencode"}:
        raise RouteRejected("unsupported native adapter")
    if route["adapter"] == "opencode":
        require_managed_pool_route(task, route)
    else:
        require_provider_adapter(provider, route["adapter"])
    if task.goal_mode or task.reasoning_effort or task.skills:
        raise RouteRejected("native adapter cannot honor goal/reasoning/skill controls")
    if route["adapter"] == "opencode":
        from hermes_cli.kanban_managed_pool import PoolRejected, validate_placement
        try:
            validate_placement(route.get("pool_worktree"), route.get("pool_expected_head"))
        except PoolRejected as exc:
            raise RouteRejected(str(exc)) from None
        admitted = {key: route[key] for key in ("adapter", "provider", "model", "authorization_id",
                                               "mcp_server", "pool_worktree", "pool_expected_head")}
        if _is_pav128_pool_stage(task, route):
            admitted["staging"] = True
        return admitted
    executable = route.get("executable", "")
    if not isinstance(executable, str) or not Path(executable).is_absolute():
        raise RouteRejected("native executable must be an explicit absolute path")
    return {key: route[key] for key in (
        "adapter", "provider", "model", "executable", "authorization_id",
    )}


def adapter_argv(route: dict) -> list[str]:
    """No model aliases, automatic provider detection, retry, or fallback."""
    exe, model, provider = (route[key] for key in ("executable", "model", "provider"))
    builders = {
        "codex": lambda: [exe, "exec", "--json", "--sandbox", "workspace-write", "--config", 'model_provider="openai"', "--model", model, "-"],
        "claude": lambda: [exe, "--print", "--setting-sources", "", "--no-session-persistence",
                           "--permission-mode", "acceptEdits", "--output-format", "json", "--model", model],
        "agy": lambda: [exe, "--input-format", "stream-json", "--output-format",
                        "stream-json", "--sandbox", "--mode", "accept-edits", "--model", model],
        "opencode": lambda: [exe, "run", "--model", f"{provider}/{model}", "--format", "json"],
    }
    require_provider_adapter(provider, route["adapter"])
    return builders[route["adapter"]]()


def route_digest(route: dict) -> str:
    return hashlib.sha256(json.dumps(route, sort_keys=True).encode()).hexdigest()


def load_selection(task):
    """Keep parser/config exception contents out of durable dispatcher errors."""
    from ruamel.yaml.error import YAMLError

    try:
        return _load_selection(task)
    except RouteRejected:
        raise
    except (OSError, ValueError, TypeError, AttributeError, KeyError, YAMLError):
        raise RouteRejected("native route configuration could not be read safely") from None



_OWNER_ADMISSION_FILE = Path('/opt/hermes/pav166-coding-admissions.json')

def _read_owner_canary_manifest():
    import os, stat
    from contextlib import ExitStack
    # Deliberately fixed and not redirected by YAML, env, or task fields.
    # Only a reviewed Gateway release may ship an enrollment here.
    with ExitStack() as stack:
        parent = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
        stack.callback(os.close, parent)
        for part in _OWNER_ADMISSION_FILE.parent.parts[1:]:
            parent = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            stack.callback(os.close, parent)
            info = os.fstat(parent)
            if info.st_uid != 0 or info.st_mode & 0o022:
                raise RouteRejected('owner canary manifest parent is not root-controlled')
        try:
            fd = os.open(_OWNER_ADMISSION_FILE.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        except FileNotFoundError:
            return {}
        with os.fdopen(fd, 'rb') as f:
            info = os.fstat(f.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o222 or info.st_size > 65536:
                raise RouteRejected('owner canary manifest is not a sealed root-owned file')
            raw = f.read(65537)
        if len(raw) > 65536:
            raise RouteRejected('owner canary manifest exceeds limit')
        def unique(items):
            out = {}
            for k, v in items:
                if k in out:
                    raise RouteRejected('duplicate owner manifest field')
                out[k] = v
            return out
        entries = json.loads(raw, object_pairs_hook=unique)
        if (not isinstance(entries, dict) or len(entries) > 1
                or any(not re.fullmatch(r't_[0-9a-f]{8}', k) for k in entries)):
            raise RouteRejected('owner manifest must bind at most one exact task')
        return entries

def ordinary_owner_admission(task, native):
    entries = _read_owner_canary_manifest()
    grant = entries.get(task.id)
    if grant is None:
        return None
    required = {'adapter','provider','model','executable','authorization_id','remote_wsl','created_by','tenant','project_id'}
    if (not isinstance(grant, dict) or set(grant) != required
            or grant['adapter'] != 'codex' or not isinstance(grant['created_by'], str)
            or task.provider_override or task.model_override
            or not grant['created_by'] or not task.current_run_id or not task.claim_lock
            or any(getattr(task, k, None) != grant[k] for k in ('created_by','tenant','project_id'))):
        raise RouteRejected('owner-preplaced coding binding does not match task')
    spec = grant['remote_wsl']
    if (not isinstance(spec, dict) or not isinstance(spec.get('worktree'), str)
            or set(spec) != {'checkout','state','worktree','head','max_runtime_seconds'}
            or Path(spec['worktree']).parts[-2:] != (task.id, 'tree')):
        raise RouteRejected('expected exact task-owned WSL worktree')
    return {**grant, 'scope':'listed_tasks', 'authorized_task_ids':[task.id],
            'policy_id':'owner-preplaced-single-task-v1'}


def _load_selection(task):
    """Read configuration in the assigned home, without loading secret scopes."""
    from hermes_cli.config_effective import load_user_config_effective
    from hermes_cli.profiles import normalize_profile_name, resolve_profile_env
    from hermes_constants import reset_hermes_home_override, set_hermes_home_override

    config = load_user_config_effective(fail_closed=True)
    native = config.get("kanban", {}).get("native_routing", {})
    home = resolve_profile_env(normalize_profile_name(task.assignee))
    token = set_hermes_home_override(home)
    try:
        profile = load_user_config_effective(Path(home) / "config.yaml", fail_closed=True)
    finally:
        reset_hermes_home_override(token)
    native = config.get("kanban", {}).get("native_routing", {})
    enrollment = native.get('routes', {}).get(task.assignee)
    if enrollment is None:
        return None, None
    if not isinstance(enrollment, dict):
        raise RouteRejected('native enrollment must be a route mapping')
    preplaced = (ordinary_owner_admission(task, native) if task.assignee == 'coding'
                 and task.id not in enrollment.get('authorized_task_ids', []) else None)
    if preplaced is not None:
        enrollment = preplaced
        config = {**config, 'kanban': {**config.get('kanban', {}), 'native_routing': {
            **native, 'routes': {**native.get('routes', {}), task.assignee: enrollment}}}}
    elif task.assignee == "coding" and task.id not in enrollment.get('authorized_task_ids', []):
        if 'coding_exact_allowlist' not in native and enrollment.get('scope') == 'listed_tasks':
            return None, None
        policy = native.get('coding_exact_allowlist')
        if (not isinstance(policy, dict) or not isinstance(policy.get('policy_id'), str)
                or not policy['policy_id'].strip() or not isinstance(policy.get('pairs'), list)):
            raise RouteRejected('trusted coding allowlist is invalid')
        if bool(task.provider_override) != bool(task.model_override):
            raise RouteRejected('task provider/model overrides must be paired')
        profile_model = profile.get('model', {})
        pair = (task.provider_override or profile_model.get('provider'),
                task.model_override or profile_model.get('default'))
        selected = [item for item in policy['pairs'] if isinstance(item, dict)
                    and (item.get('provider'), item.get('model')) == pair]
        if len(selected) != 1:
            raise RouteRejected('provider/model pair is not in trusted coding allowlist')
        effective = selected[0]
        if not isinstance(effective.get('remote_wsl'), dict) or 'projects' not in effective['remote_wsl']:
            raise RouteRejected('coding allowlist entry has no trusted WSL placement')
        legacy_remote = enrollment.get('remote_wsl')
        if isinstance(legacy_remote, dict) and effective['remote_wsl'].get('worktree') == legacy_remote.get('worktree'):
            raise RouteRejected('ordinary coding policy cannot reuse the staging worktree')
        if not task.current_run_id or not task.claim_lock:
            raise RouteRejected('coding allowlist requires an active run and claim')
        enrollment = {**effective, 'scope': 'listed_tasks',
                      'authorized_task_ids': [task.id], 'policy_id': policy['policy_id'],
                      'authorization_id': f"{policy['policy_id']}:{task.id}:{task.current_run_id}"}
        config = {**config, 'kanban': {**config.get('kanban', {}), 'native_routing': {
            **native, 'routes': {**native.get('routes', {}), task.assignee: enrollment}}}}
    scope = enrollment.get('scope', 'profile')
    if scope not in ('profile', 'listed_tasks'):
        raise RouteRejected('invalid native enrollment scope')
    if scope == 'listed_tasks':
        enrolled = enrollment.get('authorized_task_ids')
        if not isinstance(enrolled, list) or any(not isinstance(item, str) or not item for item in enrolled):
            raise RouteRejected('invalid native enrollment task list')
        if task.id not in enrolled:
            return None, None
    route = resolve_route(task, config, profile)
    if preplaced is not None:
        route['owner_preplaced'] = True
    if "remote_wsl" in enrollment:
        from hermes_cli.kanban_native_wsl import resolve_remote
        route.update(resolve_remote(task, enrollment))
    if (task.assignee == "coding" and task.id != "t_bb192d1a"
            and not enrollment.get("staging") and not task.provider_override and not task.model_override
            and route["adapter"] == "codex"):
        previous = route
        grants = {route["authorization_id"]}
        for adapter in ("claude", "agy", "opencode"):
            candidate = enrollment.get(f"fallback_{adapter}")
            if candidate is None:
                break
            if (not isinstance(candidate, dict) or candidate.get("adapter") != adapter
                    or candidate.get("staging")):
                raise RouteRejected(f"fallback must select the non-staging {adapter} adapter explicitly")
            other_config = {"kanban": {"native_routing": {"enabled": True, "routes": {"coding": candidate}}}}
            other_profile = {"model": {"provider": candidate.get("provider"), "default": candidate.get("model")}}
            successor = resolve_route(task, other_config, other_profile)
            if adapter == "opencode":
                from hermes_cli.kanban_pool_worker import PoolRejected, pool_transport_digest
                try:
                    successor["pool_transport_digest"] = pool_transport_digest(profile)
                except PoolRejected as exc:
                    raise RouteRejected(str(exc)) from None
            else:
                adapter_argv(successor)
            if successor["authorization_id"] in grants:
                raise RouteRejected("fallback requires a distinct request grant")
            grants.add(successor["authorization_id"])
            previous["fallback_next"] = successor
            previous = successor
    if route["adapter"] == "opencode":
        from hermes_cli.kanban_pool_worker import PoolRejected, pool_transport_digest
        try:
            route["pool_transport_digest"] = pool_transport_digest(profile)
        except PoolRejected as exc:
            raise RouteRejected(str(exc)) from None
    else:
        adapter_argv(route)  # Validate CLI compatibility before claiming a receipt.
    return route, home


def fallback_clock_id() -> str | None:
    try:
        value = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    except OSError:
        return None
    return value if re.fullmatch(r'[a-f0-9-]{36}', value) else None


def workspace_digest(workspace: str) -> str:
    return hashlib.sha256(os.fsencode(Path(workspace).resolve())).hexdigest()


def runtime_budget(task, route):
    budget = task.max_runtime_seconds or 3600
    remote = route.get('remote_wsl', {})
    cap = remote.get('max_runtime_seconds')
    if cap is not None:
        if type(cap) is not int or not 20 <= cap <= 90:
            raise RouteRejected('WSL pilot runtime cap must be 20 to 90 seconds')
        budget = min(budget, cap)
    return budget


def require_native_worker() -> None:
    """Fail before reserving a run if this installation cannot execute the worker."""
    import importlib.util

    try:
        spec = importlib.util.find_spec("hermes_cli.kanban_native_worker")
    except (ImportError, ModuleNotFoundError, ValueError) as exc:
        raise RouteRejected("native worker module is unavailable") from exc
    if spec is None or spec.loader is None:
        raise RouteRejected("native worker module is unavailable")


def reserve_receipt(conn, task, route: dict, *, workspace: str) -> None:
    """A durable at-most-once fence survives a dispatcher or supervisor crash."""
    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        current = kb.get_task(conn, task.id)
        if (not current or not task.current_run_id or not task.claim_lock
                or current.current_run_id != task.current_run_id
                or current.claim_lock != task.claim_lock or current.status != "running"):
            raise RouteRejected("native worker does not own the current run")
        prior = conn.execute(
            "SELECT 1 FROM task_events WHERE task_id=? AND run_id=? AND kind='native_reserved'",
            (task.id, task.current_run_id),
        ).fetchone()
        if prior:
            raise RouteRejected("native run already reserved; refusing duplicate")
        consumed = conn.execute(
            "SELECT payload FROM task_events WHERE task_id=? AND kind='native_reserved'",
            (task.id,),
        ).fetchall()
        authorization_digest = hashlib.sha256(route["authorization_id"].encode()).hexdigest()
        if any(json.loads(row["payload"]).get("authorization_digest") == authorization_digest
               for row in consumed):
            raise RouteRejected("native authorization already consumed; refusing retry")
        kb._append_event(
            conn, task.id, "native_reserved",
            kb.redact_review_value({
                "adapter": route["adapter"], "provider": route["provider"],
                "model": route["model"], "route_digest": route_digest(route),
                "authorization_digest": authorization_digest,
                "workspace_digest": workspace_digest(workspace),
                "max_runtime_seconds": runtime_budget(current, route),
                "selection": "explicit_pin", "status": "reserved",
            }), run_id=task.current_run_id,
        )


def spawn_native(task, workspace: str, *, board=None) -> tuple[bool, int | None]:
    """Return unhandled only for profiles with no native enrollment."""
    from hermes_cli import kanban_db as kb, kanban_db_connect as kbc
    from hermes_cli.kanban_db_dispatch import _restart_safe_worker_argv

    with closing(kbc.connect(board=board)) as conn:
        if conn.execute(
            "SELECT 1 FROM task_events i WHERE i.task_id=? AND i.kind='native_wsl_intent' "
            "AND NOT EXISTS (SELECT 1 FROM task_events f WHERE f.task_id=i.task_id "
            "AND f.run_id=i.run_id AND f.kind='native_finished') LIMIT 1", (task.id,),
        ).fetchone():
            raise RouteRejected('previous WSL attempt needs reconciliation; refusing another launch')
        # The persisted claim, not a task skill or caller hint, identifies the
        # review lane. Reviews retain the ordinary worker and its review skill.
        if (task.current_run_id is not None
                and kb._retry_status_for_run(conn, task.id, task.current_run_id) == 'review'):
            return False, None
        route, home = load_selection(task)
        if route is not None and route["adapter"] == "opencode":
            require_managed_pool_route(task, route)
        prior = conn.execute(
            "SELECT e.payload, e.run_id, r.outcome, r.ended_at FROM task_events e "
            "LEFT JOIN task_runs r ON r.id=e.run_id AND r.task_id=e.task_id "
            "WHERE e.task_id=? AND e.kind='native_fallback_ready' ORDER BY e.id DESC LIMIT 1",
            (task.id,),
        ).fetchone()
        if prior:
            from time import monotonic
            from hermes_cli.kanban_native_worker import fallback_worktree_snapshot

            predecessor = conn.execute(
                'SELECT id FROM task_runs WHERE task_id=? AND id<? ORDER BY id DESC LIMIT 1',
                (task.id, task.current_run_id),
            ).fetchone()
            if (not predecessor or predecessor['id'] != prior['run_id']
                    or prior['outcome'] != 'native_fallback_ready' or prior['ended_at'] is None):
                raise RouteRejected('native fallback predecessor is stale or not terminal')
            pin = json.loads(prior['payload'])
            candidate = route
            while candidate and candidate['adapter'] != pin.get('source_adapter', 'codex'):
                candidate = candidate.get('fallback_next')
            successor = (candidate or {}).get('fallback_next')
            if (not successor or route_digest(route) != pin['primary_digest']
                    or route_digest(successor) != pin['successor_digest']
                    or workspace_digest(workspace) != pin['workspace_digest']
                    or fallback_clock_id() != pin['clock_id'] or monotonic() >= pin['deadline']
                    or fallback_worktree_snapshot(workspace) != pin['snapshot']):
                raise RouteRejected('native fallback evidence changed or expired')
            route = dict(successor, shared_deadline=pin['deadline'], clock_id=pin['clock_id'],
                         fallback_snapshot=pin['snapshot'], chain_digest=pin['primary_digest'])
        if route is None:
            return False, None
        require_native_worker()
        if route.get('owner_preplaced') is True:
            import time
            claim = conn.execute("""SELECT t.claim_expires AS task_expiry, r.claim_expires AS run_expiry
                FROM tasks t JOIN task_runs r ON r.id=t.current_run_id AND r.task_id=t.id
                WHERE t.id=? AND r.id=? AND t.claim_lock=? AND r.claim_lock=t.claim_lock
                AND t.assignee='coding' AND r.profile=t.assignee AND t.status='running'
                AND r.status='running' AND r.ended_at IS NULL""",
                (task.id, task.current_run_id, task.claim_lock)).fetchone()
            if not claim or any(not isinstance(x, int) or x <= time.time() for x in claim):
                raise RouteRejected('owner-preplaced canary requires active task and run leases')
        reserve_receipt(conn, task, route, workspace=workspace)
    # Never inherit launch-profile credentials or routing variables. The native
    # CLI owns its own credential lookup, only after the durable authorization fence.
    env = {key: os.environ[key] for key in (
        "PATH", "HOME", "SYSTEMROOT", "USERPROFILE", "TEMP", "TMP",
    ) if key in os.environ}
    env["HERMES_HOME"] = str(home)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1])
    command = [
        sys.executable, "-m", "hermes_cli.kanban_native_worker",
        "--db", str(kb.kanban_db_path(board=board)), "--task", task.id,
        "--run", str(task.current_run_id), "--route", json.dumps(route),
        "--workspace", workspace,
    ]
    command = _restart_safe_worker_argv(task, command)
    proc = subprocess.Popen(
        command, cwd=workspace, env=env, stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
    )
    return True, proc.pid

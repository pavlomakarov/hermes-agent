"""Run-bound native supervisor; output is deliberately excluded from receipts."""

from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
import os
import re
from pathlib import Path
import signal
import sqlite3
import subprocess
import threading
from time import monotonic

# A module worker may run under PM's base Python rather than a venv. Lease the
# committed dependency generation before the first third-party/Hermes import.
if __name__ == "__main__":
    from pm.environments import activate_dependencies

    activate_dependencies(Path(__file__).resolve().parents[1])

from hermes_cli import kanban_db as kb
from hermes_cli.kanban_native import (
    RouteRejected, adapter_argv, fallback_clock_id, rate_limit_decision, route_digest, runtime_budget, workspace_digest,
)
from agent.memory_provider import spawn_context_thread


def start_receipt(conn, task, run_id: int, route: dict, *, workspace: str) -> int:
    with kb.write_txn(conn):
        current = kb.get_task(conn, task.id)
        if (not current or current.current_run_id != run_id or current.status != "running"
                or not task.claim_lock or current.claim_lock != task.claim_lock):
            raise RouteRejected("native run is no longer current")
        rows = conn.execute(
            "SELECT kind, payload FROM task_events WHERE task_id=? AND run_id=? "
            "AND kind IN ('native_reserved', 'native_started')", (task.id, run_id),
        ).fetchall()
        if len(rows) != 1 or rows[0]["kind"] != "native_reserved":
            raise RouteRejected("missing reservation or duplicate supervisor")
        reservation = json.loads(rows[0]["payload"])
        if reservation["route_digest"] != route_digest(route):
            raise RouteRejected("native route differs from reservation")
        if reservation.get("workspace_digest") != workspace_digest(workspace):
            raise RouteRejected("native workspace differs from reservation")
        budget = runtime_budget(current, route)
        if reservation.get("max_runtime_seconds") != budget:
            raise RouteRejected("native runtime budget differs from reservation")
        kb._append_event(conn, task.id, "native_started", {"status": "started"}, run_id=run_id)
        return budget


def observe_worktree(worktree: str) -> dict[str, str]:
    """Read HEAD and the clean/dirty bit, never persist paths or file content."""
    env = {**os.environ, 'GIT_OPTIONAL_LOCKS': '0'}
    options = dict(cwd=worktree, env=env, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        prefix = subprocess.check_output(['git', 'rev-parse', '--show-prefix'], timeout=2, **options)
        if prefix.strip():
            return {'status': 'unavailable'}
        head = subprocess.check_output(['git', 'rev-parse', '--verify', 'HEAD'], timeout=2, **options).strip()
        if not re.fullmatch(rb'[0-9a-f]{40}|[0-9a-f]{64}', head):
            return {'status': 'unavailable'}
        with subprocess.Popen(['git', 'status', '--porcelain=v1', '-z',
                               '--untracked-files=normal', '--ignore-submodules=none'],
                              stdout=subprocess.PIPE, **options) as proc:
            first = []

            def read_first():
                try:
                    first.append(proc.stdout.read(1))
                except OSError:
                    pass

            reader = threading.Thread(target=read_first, daemon=True)
            reader.start()
            reader.join(timeout=3)
            if not first or first[0]:
                proc.kill()
                if not first:
                    return {'status': 'unavailable'}
                status = 'dirty'
            elif proc.wait(timeout=1) == 0:
                status = 'clean'
            else:
                return {'status': 'unavailable'}
        return {'head': head.decode('ascii'), 'status': status}
    except (OSError, subprocess.SubprocessError):
        return {'status': 'unavailable'}


def fallback_worktree_snapshot(worktree: str) -> dict | None:
    """Pin dirty content without moving files, running filters, or emitting paths."""
    import stat

    root = Path(worktree).resolve()
    observation = observe_worktree(worktree)
    if observation.get('status') not in {'clean', 'dirty'}:
        return None
    tracked = tracked_diff_evidence(worktree)
    if tracked.get('status') != 'captured':
        return None
    digest = hashlib.sha256()
    try:
        with subprocess.Popen(
            ['git', 'ls-files', '-z', '--others', '--exclude-standard'], cwd=root,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        ) as proc:
            listed = []
            reader = threading.Thread(target=lambda: listed.append(proc.stdout.read(1024 * 1024 + 1)), daemon=True)
            reader.start()
            reader.join(timeout=3)
            if not listed or len(listed[0]) > 1024 * 1024:
                proc.kill()
                return None
            if proc.wait(timeout=1) != 0:
                return None
        remaining = 8 * 1024 * 1024
        for name in listed[0].split(b'\0')[:-1]:
            path = root / os.fsdecode(name)
            if path.resolve() != path or not path.is_relative_to(root):
                return None
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
                before = os.fstat(stream.fileno())
                if not stat.S_ISREG(before.st_mode) or before.st_size > remaining:
                    return None
                contents = stream.read(before.st_size + 1)
                after = os.fstat(stream.fileno())
                if len(contents) != before.st_size or before.st_mtime_ns != after.st_mtime_ns or before.st_ctime_ns != after.st_ctime_ns:
                    return None
                remaining -= len(contents)
            digest.update(name + b'\0' + before.st_mode.to_bytes(4, 'big') + hashlib.sha256(contents).digest())
        if observe_worktree(worktree) != observation:
            return None
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return None
    return {**observation, 'tracked': tracked['sha256'], 'untracked': digest.hexdigest()}


def tracked_diff_evidence(worktree: str) -> dict[str, str]:
    """Hash at most 8 MiB of the terminal tracked diff; never persist its bytes."""
    try:
        proc = subprocess.Popen(
            ["git", "diff", "--no-ext-diff", "--no-textconv", "--binary", "HEAD", "--"],
            cwd=worktree, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
    except OSError:
        return {"status": "unavailable"}

    evidence = {"status": "unavailable"}

    def digest_output():
        digest = hashlib.sha256()
        remaining = 8 * 1024 * 1024
        try:
            while chunk := proc.stdout.read(min(65536, remaining + 1)):
                remaining -= len(chunk)
                if remaining < 0:
                    evidence["status"] = "size_limit"
                    return
                digest.update(chunk)
        except OSError:
            return
        evidence.update(status="captured", sha256=digest.hexdigest())

    reader = threading.Thread(target=digest_output, daemon=True)
    with proc:
        reader.start()
        reader.join(timeout=5)
        if reader.is_alive() or evidence["status"] != "captured":
            status = "time_limit" if reader.is_alive() else evidence["status"]
            proc.kill()
            return {"status": status}
        try:
            return evidence if proc.wait(timeout=1) == 0 else {"status": "unavailable"}
        except subprocess.TimeoutExpired:
            proc.kill()
            return {"status": "time_limit"}


def _unique_json_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError('duplicate JSON field')
    return obj


def claude_terminal_429(output: bytes) -> bool:
    """Only Claude's terminal API status is evidence; never scan result text."""
    try:
        result = json.loads(output, object_pairs_hook=_unique_json_fields)
    except (ValueError, RecursionError):
        return False
    return (isinstance(result, dict) and result.get('type') == 'result'
            and result.get('subtype') in ('success', 'error_during_execution')
            and result.get('is_error') is True and not result.get('startup_failure_reason')
            and result.get('terminal_reason') == 'api_error'
            and type(result.get('api_error_status')) is int and result['api_error_status'] == 429)


def claude_model_verification(output: bytes, requested: str) -> str:
    """Reduce one terminal Claude result to an allowlisted outcome, never raw output."""
    try:
        result = json.loads(output, object_pairs_hook=_unique_json_fields)
    except (ValueError, RecursionError):
        return "unverified"
    if (not isinstance(result, dict) or result.get("type") != "result"
            or result.get("subtype") != "success" or result.get("is_error") is not False
            or result.get("api_error_status") is not None
            or result.get("terminal_reason") not in (None, "completed")):
        return "unverified"
    usage = result.get("modelUsage")
    if not isinstance(usage, dict) or not usage or not all(isinstance(v, dict) for v in usage.values()):
        return "unverified"
    return "match" if list(usage) == [requested] else "mismatch"


def codex_result_succeeded(output: bytes) -> bool:
    # Codex exec JSONL confirms turn completion, not the effective model.
    state = 'pending'
    try:
        for line in output.splitlines():
            if not line.strip():
                continue
            event = json.loads(line, object_pairs_hook=_unique_json_fields)
            if state == 'completed' or not isinstance(event, dict) or not isinstance(event.get('type'), str):
                return False
            kind = event['type']
            if kind in {'error', 'turn.failed'}:
                return False
            if kind == 'item.completed':
                item = event.get('item')
                if isinstance(item, dict) and item.get('type') == 'error':
                    message = item.get('message')
                    if isinstance(message, str) and message.startswith('model rerouted: '):
                        return False
            if kind == 'turn.started':
                if state != 'pending':
                    return False
                state = 'started'
            elif kind == 'turn.completed':
                if state != 'started' or not isinstance(event.get('usage'), dict):
                    return False
                state = 'completed'
    except (ValueError, RecursionError):
        return False
    return state == 'completed'


def codex_command_observation(output: bytes, *, observe_pav128_test: bool = False) -> dict | None:
    """Count paired shell executions and optionally attest the fixed canary test."""
    if observe_pav128_test and not codex_result_succeeded(output):
        return None
    state = 'pending'
    active = {}
    seen = set()
    counts = {'succeeded': 0, 'failed': 0}
    if observe_pav128_test:
        counts['pav128_check_py_pass'] = False
    try:
        for line in output.splitlines():
            if not line.strip():
                continue
            event = json.loads(line, object_pairs_hook=_unique_json_fields)
            if not isinstance(event, dict) or state == 'completed':
                return None
            kind = event.get('type')
            if kind == 'turn.started':
                if state != 'pending':
                    return None
                state = 'running'
            elif kind == 'turn.completed':
                if state != 'running' or active or not isinstance(event.get('usage'), dict):
                    return None
                state = 'completed'
            elif kind in ('turn.failed', 'error'):
                return None
            elif kind in ('item.started', 'item.completed'):
                item = event.get('item')
                if not isinstance(item, dict) or item.get('type') != 'command_execution':
                    continue
                key, command = item.get('id'), item.get('command')
                code, status = item.get('exit_code'), item.get('status')
                if state != 'running' or not isinstance(key, str) or not key or not isinstance(command, str):
                    return None
                if kind == 'item.started':
                    if key in seen or status != 'in_progress' or code is not None:
                        return None
                    seen.add(key)
                    active[key] = command
                    continue
                if active.pop(key, None) != command:
                    return None
                if status == 'declined' and code is None:
                    continue
                if type(code) is not int or status != ('completed' if code == 0 else 'failed'):
                    return None
                counts['succeeded' if code == 0 else 'failed'] += 1
                if observe_pav128_test and code == 0 and command in (
                        'python3 check.py', "/bin/bash -lc 'python3 check.py'",
                        '/bin/bash -lc "python3 check.py"'):
                    text = item.get('aggregated_output')
                    if isinstance(text, str) and 'PAV128_CODEX_TEST_PASS' in text.splitlines():
                        counts['pav128_check_py_pass'] = True
    except (ValueError, RecursionError):
        return None
    return counts if state == 'completed' else None


def codex_terminal_429(output: bytes) -> bool:
    """Recognize the pinned CLI's HTTP 429 diagnostic, not arbitrary agent text."""
    def unique_fields(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError('duplicate JSON field')
        return obj

    state = 'pending'
    try:
        for line in output.splitlines():
            if not line.strip():
                continue
            event = json.loads(line, object_pairs_hook=unique_fields)
            if not isinstance(event, dict) or state == 'failed':
                return False
            kind = event.get('type')
            if kind == 'turn.started' and state == 'pending':
                state = 'started'
            elif kind == 'turn.failed' and state == 'started':
                error = event.get('error')
                message = error.get('message') if isinstance(error, dict) else None
                if not isinstance(message, str) or not re.fullmatch(
                    r'exceeded retry limit, last status: 429 Too Many Requests(?:, request id: [A-Za-z0-9_.:-]{1,128})?',
                    message,
                ):
                    return False
                state = 'failed'
            elif kind == 'error' and state == 'started' and isinstance(event.get('message'), str):
                continue  # A diagnostic is not a terminal result.
            elif kind not in ('thread.started', 'item.started', 'item.updated', 'item.completed'):
                return False
    except (ValueError, RecursionError):
        return False
    return state == 'failed'


def agy_terminal_429(output: bytes) -> bool:
    """Use only a final headless ERROR envelope, not logs or model content."""
    terminal = None
    try:
        for line in output.splitlines():
            if not line.strip():
                continue
            if terminal is not None:
                return False
            event = json.loads(line, object_pairs_hook=_unique_json_fields)
            if not isinstance(event, dict) or not isinstance(event.get('event'), str):
                return False
            if event['event'] == 'result':
                terminal = event.get('result')
                if not isinstance(terminal, dict):
                    return False
    except (ValueError, RecursionError):
        return False
    if not terminal or terminal.get('status') != 'ERROR' or terminal.get('response') != '':
        return False
    error = terminal.get('error')
    return isinstance(error, str) and re.fullmatch(
        r'API error \(attempt [1-9][0-9]{0,3}\): RESOURCE_EXHAUSTED \(code 429\): '
        r'Individual quota reached\.(?: Please upgrade your subscription to increase your limits\.'
        r'(?: Resets in [0-9hms.]{1,40}\.)?)?', error,
    ) is not None


def agy_result_succeeded(output: bytes) -> bool:
    """One submitted turn requires exactly one successfully completed result."""
    status = None
    try:
        for line in output.splitlines():
            if not line.strip():
                continue
            if status is not None:
                return False
            event = json.loads(line, object_pairs_hook=_unique_json_fields)
            if not isinstance(event, dict):
                return False
            if event.get("event") == "result":
                result = event.get("result")
                if status is not None or not isinstance(result, dict) or result.get("status") != "SUCCESS":
                    return False
                status = "SUCCESS"
    except (ValueError, RecursionError):
        return False
    return status == "SUCCESS"


def execute_run(conn, task, route: dict, workspace: str, *, run_id: int) -> int:
    """Only a current durable reservation can cross the model-request boundary."""
    if route["adapter"] == "opencode":
        raise RouteRejected("OpenCode requires the managed pool; no standalone worker")
    worktree = str(Path(workspace).resolve())
    budget = start_receipt(conn, task, run_id, route, workspace=worktree)
    clock_id = fallback_clock_id() if "fallback_next" in route or "shared_deadline" in route else None
    deadline = route["shared_deadline"] if "shared_deadline" in route else monotonic() + budget
    if "shared_deadline" in route and (not clock_id or clock_id != route.get("clock_id")):
        raise RouteRejected("native fallback clock changed")
    command = adapter_argv(route)

    def remaining_time():
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(command[0], budget)
        return remaining
    auth_readiness = "not_checked"
    if route["adapter"] == "codex":
        try:
            check = subprocess.run(
                [command[0], "login", "status"], cwd=worktree, stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=min(remaining_time(), 10),
            )
            auth_readiness = "reported_ready" if check.returncode == 0 else "unavailable"
        except OSError:
            auth_readiness = "launch_failed"
        except subprocess.TimeoutExpired:
            auth_readiness = "unavailable"
        if not kb.heartbeat_claim(conn, task.id, claimer=task.claim_lock):
            return 1
        if auth_readiness != "reported_ready":
            status = "launch_failed" if auth_readiness == "launch_failed" else "auth_unavailable"
            with kb.write_txn(conn):
                current = kb.get_task(conn, task.id)
                if not current or current.current_run_id != run_id or current.claim_lock != task.claim_lock:
                    return 1
                kb._append_event(conn, task.id, "native_finished", {
                    "status": status, "exit_code": None, "model_started": False,
                    "auth_readiness": auth_readiness, "configured_adapter": "codex",
                }, run_id=run_id)
            kb.block_task(conn, task.id, reason=f"Codex preflight {status}; no model request was made",
                          kind="transient", expected_run_id=run_id)
            return 1
    prompt = (
        f"Kanban task {task.id}: {task.title}\n\n{task.body or ''}\n\n"
        "Work only in the assigned workspace. Do not authenticate, change model/provider, "
        "or delegate to another model. Return your implementation summary for human review."
    )
    stdin = prompt.encode()
    if route["adapter"] == "agy":
        turn = {"event": "user", "message": {"content": prompt}}
        stdin = (json.dumps(turn) + "\n").encode()
    stop = threading.Event()
    db_path = Path(conn.execute("PRAGMA database_list").fetchone()[2])

    def heartbeat():
        # A separate connection owns heartbeat writes while communicate waits.
        from hermes_cli import kanban_db_connect as kbc
        try:
            with closing(kbc.connect(db_path)) as heartbeat_conn:
                while not stop.wait(30):
                    if not kb.heartbeat_claim(heartbeat_conn, task.id, claimer=task.claim_lock):
                        kill_native_tree(proc)
                        return
        except (OSError, sqlite3.Error):
            # Losing the ownership check is not permission to keep requesting.
            kill_native_tree(proc)

    thread = None
    status, code = "failed", 1
    proc = None
    output_reader = None
    model_verification = "unverified"
    command_observation = None
    capture = bytearray()
    output_complete = threading.Event()
    capture_limit = 1024 * 1024
    diff_before = {"status": "not_collected"}
    workspace_before = {"status": "not_collected"}

    def drain_output(read_fd):
        try:
            with os.fdopen(read_fd, "rb", buffering=0) as output:
                while chunk := output.read(65536):
                    if len(capture) <= capture_limit:
                        capture.extend(chunk[:capture_limit + 1 - len(capture)])
            output_complete.set()
        except OSError:
            return

    try:
        remaining_time()
        diff_before = tracked_diff_evidence(worktree)
        workspace_before = observe_worktree(worktree)
        if "fallback_snapshot" in route and fallback_worktree_snapshot(worktree) != route["fallback_snapshot"]:
            raise RouteRejected("native fallback worktree changed before launch")
        if not kb.heartbeat_claim(conn, task.id, claimer=task.claim_lock):
            return 1
        remaining_time()  # Evidence collection must not extend the launch budget.
        if route["adapter"] in {"codex", "claude", "agy"}:
            read_fd, write_fd = os.pipe()
            try:
                proc = subprocess.Popen(command, cwd=worktree, stdin=subprocess.PIPE,
                                        stdout=write_fd, stderr=subprocess.DEVNULL)
            except BaseException:
                os.close(read_fd)
                raise
            finally:
                os.close(write_fd)
            output_reader = threading.Thread(target=drain_output, args=(read_fd,), daemon=True)
            output_reader.start()
        else:
            proc = subprocess.Popen(command, cwd=worktree, stdin=subprocess.PIPE,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        thread = spawn_context_thread(heartbeat, name="kanban-native-heartbeat")
        thread.start()
        proc.communicate(stdin, timeout=remaining_time())
        code = proc.returncode
        status = "completed" if code == 0 else "failed"
    except subprocess.TimeoutExpired:
        status = "timed_out"
    except OSError:
        # Do not persist exception strings, argv, prompts, environment or raw CLI output.
        status = "launch_failed"
    finally:
        if proc is not None and proc.poll() is None:
            kill_native_tree(proc)
        stop.set()
        if thread is not None:
            thread.join()
    if output_reader is not None:
        output_reader.join(timeout=1)
        complete = output_complete.is_set() and len(capture) <= capture_limit
        if complete and status in ("completed", "failed") and (
            (route["adapter"] == "codex" and code > 0 and codex_terminal_429(capture))
            or (route["adapter"] == "claude" and code >= 0 and claude_terminal_429(capture))
            or (route["adapter"] == "agy" and code > 0 and agy_terminal_429(capture))
        ):
            status = "rate_limited"
        if status == "completed":
            if complete and route["adapter"] == "codex":
                command_observation = codex_command_observation(capture)
            if route["adapter"] == "claude":
                if complete:
                    model_verification = claude_model_verification(capture, route["model"])
                if model_verification != "match":
                    status = f"model_{model_verification}"
            elif not complete or not (
                codex_result_succeeded(capture) if route["adapter"] == "codex"
                else agy_result_succeeded(capture)
            ):
                status = "result_unverified"
    tracked_diff = tracked_diff_evidence(worktree) if proc is not None else {"status": "not_collected"}
    workspace_after = observe_worktree(worktree) if proc is not None else {"status": "not_collected"}
    diff_changed = (
        diff_before["sha256"] != tracked_diff["sha256"]
        if diff_before["status"] == tracked_diff["status"] == "captured" else None
    )
    successor = route.get("fallback_next")
    snapshot = None
    if successor and status == "rate_limited" and workspace_before.get("head") and workspace_after.get("head"):
        before_head, after_head = workspace_before["head"], workspace_after["head"]
        forward = before_head == after_head
        if not forward:
            try:
                forward = subprocess.run(
                    ["git", "--no-replace-objects", "merge-base", "--is-ancestor", before_head, after_head],
                    cwd=worktree, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, timeout=2,
                ).returncode == 0
            except (OSError, subprocess.SubprocessError):
                pass
        if forward:
            snapshot = fallback_worktree_snapshot(worktree)
    reconciled = (snapshot is not None and snapshot["head"] == workspace_after["head"]
                  and snapshot["status"] == workspace_after["status"]
                  and snapshot["tracked"] == tracked_diff.get("sha256"))
    if successor and successor['adapter'] == 'opencode':
        # The pool admits only clean linked worktrees. Do not silently switch
        # to another checkout or drop edits made by an earlier attempt.
        reconciled = (reconciled and snapshot['status'] == 'clean'
                      and successor['pool_worktree'] == worktree
                      and successor['pool_expected_head'] == snapshot['head'])
    with kb.write_txn(conn):
        current = kb.get_task(conn, task.id)
        if (not current or current.status != "running"
                or current.current_run_id != run_id or current.claim_lock != task.claim_lock):
            return 1
        kb._append_event(conn, task.id, "native_finished",
                         kb.redact_review_value({
                             "status": status, "exit_code": code,
                             "worktree": worktree, "max_runtime_seconds": budget,
                             "configured_adapter": route["adapter"],
                             "requested_model": route["model"],
                             "effective_model": route["model"] if model_verification == "match" else None,
                             "model_verification": model_verification,
                             "auth_readiness": auth_readiness,
                             **({"model_started": False} if proc is None else {}),
                             "test_evidence": "not_collected", "tracked_diff": tracked_diff,
                             **({"command_observation": command_observation} if command_observation is not None else {}),
                             "tracked_diff_before": diff_before, "tracked_diff_changed": diff_changed,
                             "workspace_before": workspace_before, "workspace_after": workspace_after,
                             **({"shared_deadline": deadline} if clock_id else {}),
                         }), run_id=run_id)
        if (successor and clock_id and current.assignee == 'coding' and task.id != 't_bb192d1a'
                and not current.provider_override and not current.model_override
                and rate_limit_decision(adapter=route['adapter'], outcome=status,
                    terminal=True, reconciled=reconciled, pinned=False, staging=False,
                    retried=False, retry_after=None, remaining=deadline - monotonic())[:2] == ('advance', successor['adapter'])):
            kb._append_event(conn, task.id, 'native_fallback_ready', {
                'deadline': deadline, 'clock_id': clock_id, 'successor_digest': route_digest(successor),
                'primary_digest': route.get('chain_digest') or route_digest(route),
                'source_adapter': route['adapter'], 'workspace_digest': workspace_digest(worktree),
                'snapshot': snapshot,
            }, run_id=run_id)
            conn.execute("UPDATE tasks SET status=?, claim_lock=NULL, claim_expires=NULL, "
                         "worker_pid=NULL, worker_started_at=NULL WHERE id=?",
                         (kb._landing_status_after_parents(conn, task.id), task.id))
            kb._end_run(conn, task.id, outcome='native_fallback_ready', status='rate_limited')
            return code or 1
    # A successful terminal result is eligible for review, not acceptance.
    if status == "completed":
        return 0 if kb.request_review(
            conn, task.id, expected_run_id=run_id,
            summary="Native worker finished; independently verify effective model, diff and tests",
        ) else 1
    kb.block_task(conn, task.id, reason=f"Native worker {status}; inspect workspace before retry",
                  kind="needs_input", expected_run_id=run_id)
    return code or 1


def kill_native_tree(proc) -> None:
    """Do not leave local model clients running after a supervisor timeout."""
    import psutil

    try:
        processes = psutil.Process(proc.pid).children(recursive=True)
    except psutil.NoSuchProcess:
        processes = []
    for child in reversed(processes):
        try:
            child.kill()
        except psutil.NoSuchProcess:
            continue
    if proc.poll() is None:
        proc.kill()
    proc.wait()


def _interrupt(_signum, _frame):
    raise KeyboardInterrupt


def main() -> int:
    parser = argparse.ArgumentParser()
    for key in ("db", "task", "run", "route", "workspace"):
        parser.add_argument(f"--{key}", required=True)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, _interrupt)
    os.environ["HERMES_KANBAN_DB"] = args.db
    from hermes_cli import kanban_db_connect as kbc
    with closing(kbc.connect()) as conn:
        task = kb.get_task(conn, args.task)
        route = json.loads(args.route)
        if "remote_wsl" in route:
            from hermes_cli.kanban_native_wsl import execute_remote

            return execute_remote(conn, task, route, args.workspace, int(args.run))
        if route.get("adapter") == "opencode":
            import asyncio
            from hermes_cli.config_effective import load_user_config_effective
            from hermes_cli.kanban_pool_worker import execute_managed_pool

            profile = load_user_config_effective(fail_closed=True)
            return asyncio.run(execute_managed_pool(conn, task, route, args.workspace, int(args.run), profile))
        return execute_run(conn, task, route, args.workspace, run_id=int(args.run))


if __name__ == "__main__":
    raise SystemExit(main())

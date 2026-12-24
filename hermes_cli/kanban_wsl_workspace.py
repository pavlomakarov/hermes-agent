"""Explicit, dashboard-admin-bound WSL workspaces for ordinary coding workers.

The board workspace remains Gateway scratch (including worker cwd and cleanup).
Only the coding profile's existing pinned transport can materialize the separate
executor worktree. Bindings and per-run receipts are auditable board events.
"""
from __future__ import annotations

import inspect
import json
from pathlib import PurePosixPath
import re
import shlex
import subprocess
from time import time

_BIND = 'wsl_workspace_bound'
_PLACED = 'wsl_workspace_placed'
_WRAPPER = '/opt/data/shared-skills/wsl-ssh-access/scripts/wsl-ssh.sh'
_HOST = '100.66.66.97'
_PROFILE = 'coding'
_ROOT = '/home/pavlo/workspaces'


def _spec(repo, origin, head):
    if not isinstance(repo, str) or not re.fullmatch(
        re.escape(_ROOT) + r'/[A-Za-z0-9][A-Za-z0-9._-]{0,99}', repo
    ):
        raise ValueError('WSL repo must be an explicit absolute checkout beneath /home/pavlo/workspaces')
    if not isinstance(origin, str) or not re.fullmatch(
        r'(?:https://github\.com/|git@github\.com:)[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+', origin
    ):
        raise ValueError('WSL workspace requires the exact GitHub origin URL, without credentials')
    if not isinstance(head, str) or not re.fullmatch(r'[0-9a-f]{40}|[0-9a-f]{64}', head):
        raise ValueError('WSL workspace requires a full lowercase Git commit ID')
    return {'repo': repo, 'origin': origin, 'head': head}


def _event(conn, task_id, kind, run_id=None):
    if kind == _PLACED and run_id is None:
        return None
    row = conn.execute(
        'SELECT payload FROM task_events WHERE task_id=? AND kind=? AND run_id IS ? ORDER BY id DESC LIMIT 1',
        (task_id, kind, run_id),
    ).fetchone()
    return json.loads(row[0]) if row else None


def binding(conn, task_id):
    return _event(conn, task_id, _BIND)


def placement(conn, task):
    return _event(conn, task.id, _PLACED, task.current_run_id)


def bind(conn, task_id, *, repo, origin, head):
    """Dashboard control plane only. Never unblock, relink, reassign or reclaim."""
    from hermes_cli import kanban_db as kb

    spec = _spec(repo, origin, head)
    with kb.write_txn(conn):
        task = kb.get_task(conn, task_id)
        if (not task or task.assignee != _PROFILE or task.current_run_id is not None
                or task.status not in {'blocked', 'triage', 'todo'}
                or conn.execute('SELECT 1 FROM task_runs WHERE task_id=? AND ended_at IS NULL',
                                (task_id,)).fetchone()):
            raise RuntimeError('WSL workspace binding requires an inactive, non-dispatchable coding task')
        old = binding(conn, task_id)
        if old == spec:
            return spec
        if old is not None or task.workspace_path or task.branch_name or task.workspace_kind not in {'scratch', 'worktree'}:
            raise RuntimeError('will not replace an existing workspace or change its approved binding')
        conn.execute("UPDATE tasks SET workspace_kind='scratch' WHERE id=?", (task_id,))
        kb._append_event(conn, task_id, _BIND, spec)
    return spec


def apply_terminal_workspace(terminal, placed):
    """Keep the SSH route and its trust settings; change only the remote cwd."""
    if (terminal.get('TERMINAL_ENV') != 'ssh' or terminal.get('TERMINAL_SSH_HOST') != _HOST
            or terminal.get('TERMINAL_SSH_USER') != 'pavlo'
            or str(terminal.get('TERMINAL_SSH_PORT', 22)) != '22'
            or terminal.get('TERMINAL_SSH_KEY') != '/opt/data/profiles/coding/ssh/id_ed25519'):
        raise ValueError('coding terminal does not match the enrolled WSL route')
    raw_pin = terminal.get('TERMINAL_SSH_HOST_KEY_PIN') or '{}'
    if json.loads(raw_pin) != {'known_hosts': '/opt/data/profiles/coding/ssh/known_hosts',
                               'alias': '192.168.1.190'}:
        raise ValueError('coding terminal does not match the enrolled WSL host pin')
    return {**terminal, 'TERMINAL_CWD': placed['worktree']}


def _on_wsl(repo_s, origin, head, leaf):
    # Also sent verbatim to the pinned WSL host; keep all dependencies stdlib.
    import json
    import os
    from pathlib import Path
    import socket
    import subprocess

    def git(path, *args):
        result = subprocess.run(['git', '-c', 'core.hooksPath=/dev/null', '-C', str(path), *args],
                                check=True, text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, timeout=20)
        return result.stdout.rstrip('\n')

    repo = Path(repo_s)
    if (repo.resolve(strict=True) != repo or git(repo, 'rev-parse', '--show-toplevel') != str(repo)
            or git(repo, 'remote', 'get-url', 'origin') != origin
            or git(repo, 'rev-parse', '--verify', f'{head}^{{commit}}') != head):
        raise ValueError('repo identity or commit does not match the exact binding')
    staging = repo / '.worktrees'
    staging.mkdir(mode=0o700, exist_ok=True)
    if staging.resolve(strict=True) != staging or staging.stat().st_uid != os.getuid():
        raise ValueError('workspace parent is not owned and canonical')
    tree = staging / leaf
    marker = staging / f'.{leaf}.json'
    expected = {'repo': repo_s, 'origin': origin, 'head': head, 'worktree': str(tree)}
    if os.path.lexists(tree) or os.path.lexists(marker):
        # Never adopt a pre-existing tree from another task or overwrite owner edits.
        if (marker.is_symlink() or not marker.is_file() or marker.stat().st_uid != os.getuid()
                or marker.stat().st_size > 4096 or json.loads(marker.read_text()) != expected):
            raise ValueError('workspace exists without its exact placement marker')
    else:
        # Do not force/reset anything. An interrupted placement needs explicit operator inspection.
        git(repo, 'worktree', 'add', '--detach', str(tree), head)
        with marker.open('x') as out:
            json.dump(expected, out)
    if (tree.resolve(strict=True) != tree or not (tree / '.git').is_file()
            or git(tree, 'rev-parse', '--show-toplevel') != str(tree)
            or git(tree, 'rev-parse', '--path-format=absolute', '--git-common-dir')
            != git(repo, 'rev-parse', '--path-format=absolute', '--git-common-dir')
            or git(tree, 'rev-parse', 'HEAD') != head
            or git(tree, 'rev-parse', '--abbrev-ref', 'HEAD') != 'HEAD'
            or git(tree, 'status', '--porcelain', '--untracked-files=all')):
        raise ValueError('task worktree is not the clean, detached pinned checkout')
    print(json.dumps({**expected, 'hostname': socket.gethostname()}))


def _command(spec, leaf):
    script = inspect.getsource(_on_wsl) + '\nimport sys\n_on_wsl(*sys.argv[1:])\n'
    return shlex.join(['/usr/bin/env', '-i', 'PATH=/usr/bin:/bin', '/usr/bin/python3', '-I',
                       '-c', script, spec['repo'], spec['origin'], spec['head'], leaf])


def _exchange(command):
    proc = subprocess.run([_WRAPPER, _PROFILE, '--', command], check=True,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          stdin=subprocess.DEVNULL, text=True, timeout=60)
    return proc.stdout


def _require_live_claim(conn, task, spec):
    row = conn.execute('''SELECT t.claim_expires AS task_expiry, r.claim_expires AS run_expiry
        FROM tasks t JOIN task_runs r ON r.id=t.current_run_id AND r.task_id=t.id
        WHERE t.id=? AND r.id=? AND t.claim_lock=? AND r.claim_lock=t.claim_lock
        AND t.assignee=? AND r.profile=t.assignee AND t.status='running'
        AND t.workspace_kind='scratch' AND r.status='running' AND r.ended_at IS NULL''',
        (task.id, task.current_run_id, task.claim_lock, _PROFILE)).fetchone()
    now = time()
    if (not row or any(type(expiry) is not int or expiry <= now for expiry in row)
            or binding(conn, task.id) != spec):
        raise ValueError('WSL placement no longer owns the claim')


def resolve(conn, task, spec, *, board):
    """Provision using the existing coding transport; persist an exact-run receipt."""
    from hermes_cli import kanban_db as kb
    from hermes_cli.profiles import resolve_profile_env
    from terminal_backends.terminal_scope import build_profile_terminal_scope

    if (task.assignee != _PROFILE or task.workspace_kind != 'scratch' or not task.current_run_id
            or not task.claim_lock or not re.fullmatch(r't_[0-9a-f]{8}', task.id)):
        raise ValueError('WSL workspace binding no longer matches the claimed coding task')
    spec = _spec(**spec)
    slug = kb._normalize_board_slug(board) or kb.get_current_board()
    if not re.fullmatch(r'[a-z0-9][a-z0-9_-]{0,63}', slug):
        raise ValueError('unsupported board slug for WSL workspace')
    leaf = f'kanban-{slug}-{task.id}'
    tree = str(PurePosixPath(spec['repo']) / '.worktrees' / leaf)
    apply_terminal_workspace(build_profile_terminal_scope(resolve_profile_env(_PROFILE)), {'worktree': tree})
    _require_live_claim(conn, task, spec)
    try:
        raw = _exchange(_command(spec, leaf))
        placed = json.loads(raw) if len(raw) <= 4096 else None
    except (ValueError, OSError, subprocess.SubprocessError):
        raise ValueError('WSL worktree placement failed through the pinned coding transport') from None
    if (not isinstance(placed, dict) or set(placed) != {*spec, 'hostname', 'worktree'}
            or any(placed[k] != v for k, v in {**spec, 'worktree': tree}.items())
            or not isinstance(placed['hostname'], str)
            or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9.-]{0,252}', placed['hostname'])):
        raise ValueError('invalid WSL worktree placement receipt')
    with kb.write_txn(conn):
        _require_live_claim(conn, task, spec)
        kb._append_event(conn, task.id, _PLACED, placed, run_id=task.current_run_id)
    return placed

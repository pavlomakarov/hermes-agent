"""Local scratch placement only; remote executor/SSH placement is never rewritten."""
import os
from dataclasses import replace
from pathlib import Path

from hermes_cli import kanban_db as kb
from hermes_cli.kanban_db_workspace import resolve_workspace
from persistence.core.errors import AuthorityRefusal


def preflight(task, board, *, allocate):
    root = kb.workspaces_root(board=board)
    destination = root / task.id
    # The allocator must not follow a pre-existing symlink out of managed storage.
    for part in (destination, *destination.parents):
        if part.is_symlink():
            raise AuthorityRefusal("workspace_preflight_failed")
        if part.exists() and not part.is_dir():
            raise AuthorityRefusal("workspace_preflight_failed")
    parent = next(p for p in (destination, *destination.parents) if p.exists())
    if not os.access(parent, os.W_OK | os.X_OK):
        raise AuthorityRefusal("workspace_preflight_failed")
    if allocate:
        try:
            placed = resolve_workspace(replace(task, workspace_kind="scratch", workspace_path=None), board=board)
            # Exercise the actual local allocator and writability, without touching the stale dir.
            probe = placed / (".recovery-preflight-" + os.urandom(12).hex())
            with probe.open("xb"):
                pass
            probe.unlink()
        except (OSError, ValueError) as exc:
            raise AuthorityRefusal("workspace_preflight_failed") from exc
    return destination

"""Owner-only same-card recovery. No generic card edit or executor selection."""
from typing import Literal

from pydantic import StrictBool, StrictInt, StrictStr

from .base import Params, Result
from .registry import canonical_method


class KanbanRecoveryParams(Params):
    board: StrictStr
    tenant: StrictStr | None
    task_id: StrictStr
    request_id: StrictStr
    reason: StrictStr
    expected_run_id: StrictInt | None
    dry_run: StrictBool
    expected_state: StrictStr | None = None


class KanbanWorkspaceRetryParams(KanbanRecoveryParams):
    workspace_kind: Literal["scratch"]


class KanbanRecoveryResult(Result):
    task_id: str
    action: Literal["reopen", "workspace_retry"]
    status: Literal["ready"]
    expected_state: str
    applied: bool


canonical_method("kanban.reopen", params=KanbanRecoveryParams, result=KanbanRecoveryResult,
                 doc="Owner-admitted leaf done-card recovery; preview then exact-state confirmation.")
canonical_method("kanban.workspace_retry", params=KanbanWorkspaceRetryParams, result=KanbanRecoveryResult,
                 doc="Owner-admitted allocator failure recovery from local dir to dispatcher scratch.")

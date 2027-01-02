import importlib.util
from pathlib import Path

from hermes_cli import kanban_native_wsl, kanban_native_worker


def test_packaged_native_worker_satisfies_gateway_import_contract():
    spec = importlib.util.find_spec("hermes_cli.kanban_native_worker")
    assert spec is not None
    assert Path(spec.origin).resolve() == Path(kanban_native_worker.__file__).resolve()
    assert callable(kanban_native_worker.start_receipt)
    assert callable(kanban_native_worker._unique_json_fields)
    assert callable(kanban_native_worker.fallback_worktree_snapshot)
    assert kanban_native_wsl.start_receipt is kanban_native_worker.start_receipt

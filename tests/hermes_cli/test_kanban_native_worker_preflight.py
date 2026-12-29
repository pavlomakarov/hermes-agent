import importlib.util
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from hermes_cli import kanban_native


class _Connection:
    def execute(self, *_args):
        return SimpleNamespace(fetchone=lambda: None)

    def close(self):
        pass


class NativeWorkerPreflightTests(unittest.TestCase):
    def _invoke(self, find_spec_result=None, find_spec_error=None):
        task = SimpleNamespace(id="task-1", current_run_id=7, claim_lock="lock")
        route = {"adapter": "codex"}
        conn = _Connection()
        with patch.object(importlib.util, "find_spec") as find_spec, \
                patch.object(kanban_native, "reserve_receipt") as reserve_receipt, \
                patch.object(kanban_native.subprocess, "Popen", return_value=SimpleNamespace(pid=123)) as spawn:
            if find_spec_error is not None:
                find_spec.side_effect = find_spec_error
            else:
                find_spec.return_value = find_spec_result
            with patch("hermes_cli.kanban_db_connect.connect", return_value=conn), \
                    patch("hermes_cli.kanban_db.kanban_db_path", return_value="/fake/db"), \
                    patch.object(kanban_native, "load_selection", return_value=(route, "/fake/home")), \
                    patch("hermes_cli.kanban_db._retry_status_for_run", return_value=None), \
                    patch("hermes_cli.kanban_db_dispatch._restart_safe_worker_argv", side_effect=lambda _task, cmd: cmd):
                result = None
                error = None
                try:
                    result = kanban_native.spawn_native(task, "/fake/workspace")
                except Exception as exc:  # Assert exact policy without swallowing test failures.
                    error = exc
            return result, error, reserve_receipt, spawn, find_spec

    def test_missing_worker_fails_closed_before_receipt_or_spawn(self):
        _result, error, reserve, spawn, _lookup = self._invoke(find_spec_result=None)
        self.assertIsInstance(error, kanban_native.RouteRejected)
        self.assertEqual(str(error), "native worker module is unavailable")
        reserve.assert_not_called()
        spawn.assert_not_called()

    def test_present_worker_preserves_normal_spawn_path(self):
        spec = SimpleNamespace(loader=object())
        result, error, reserve, spawn, lookup = self._invoke(find_spec_result=spec)
        self.assertIsNone(error)
        self.assertEqual(result, (True, 123))
        lookup.assert_called_once_with("hermes_cli.kanban_native_worker")
        reserve.assert_called_once()
        spawn.assert_called_once()

    def test_unexpected_lookup_error_propagates_without_reserving_or_spawning(self):
        failure = RuntimeError("lookup infrastructure failed")
        _result, error, reserve, spawn, _lookup = self._invoke(find_spec_error=failure)
        self.assertIs(error, failure)
        reserve.assert_not_called()
        spawn.assert_not_called()


if __name__ == "__main__":
    unittest.main()

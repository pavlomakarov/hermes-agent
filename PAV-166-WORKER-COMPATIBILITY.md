# PAV-166 native worker compatibility proposal

Status: proposed compatibility baseline for review; not original source provenance, approval to adopt, or live-route acceptance.

## Exact source and mapping

- Destination: `hermes_cli/kanban_native_worker.py` (currently absent from the pinned source base).
- Source object: commit `295b7805a8d90051465f6727e6803b39582480a1`, path `hermes_cli/kanban_native_worker.py`.
- Git blob: `323bbc94548cbb3dd8aa66e1b819ee62980761c4`.
- SHA-256: `38d6c12dfbaca9b571986919cd64542769e13587b6612a7408b57255a4b6aab7`; this matches `PAV-166-release-candidate-v2/BASELINE-SHA256SUMS`.
- Exact pinned base: `origin/mono-main` at `7890be4cc86f18f41908cadb5bcf1fa226b31213`. The base already tracks `hermes_cli/kanban_native.py` and `hermes_cli/kanban_native_wsl.py`, but not the worker. Its WSL module is byte-identical to the release-v2 file (SHA-256 `63711cc7de894af7e8f9320563ef1352d0a231f154c4d518fb6c94c49e6694f8`). The current base's `kanban_native.py` differs from release-v2 (`ea6059e95ee590136e67978f38bf9e7ae53a1905143c510d4bf89a8016c37471` vs `b95c3322576d22017ba713c668630675d03abd8d179fe85d1dfcad93a9119c4b`), so no unrelated overlay version is included.
- Required current Gateway imports/entry points from this worker: WSL `start_receipt` and `_unique_json_fields`; native admission `fallback_worktree_snapshot` and module execution via `python -m hermes_cli.kanban_native_worker`.

## Verification recipe

From the source worktree at the exact base above, with the proposed worker and this regression present:

```sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python3 -m pytest -q \
  tests/hermes_cli/test_kanban_native_worker_source.py \
  tests/hermes_cli/test_kanban_native_worker_preflight.py
```

The test is local/import-only: it uses no live transport, provider, production DB, or policy. The earlier composed WSL pytest result (`1 passed in 3.36s`) was run against the separate PAV-166 release-v2 scratch overlay at candidate `6e54ab9b52ba6819b8d6687c5ef9891c3b238b40`; it is not a test result for this source head. This proposal does not alter admission defaults or enable a route.

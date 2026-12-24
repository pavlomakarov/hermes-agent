import importlib.util
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from gateway import session_kanban
from hermes_cli import kanban_db as kb, kanban_db_connect as kbc, kanban_db_dispatch as dispatch
from hermes_cli import kanban_native, kanban_wsl_workspace as wsl, profiles
from terminal_backends import terminal_scope


@pytest.fixture
def fixture_home(tmp_path, monkeypatch):
    home = tmp_path / 'hermes'
    home.mkdir()
    monkeypatch.setenv('HERMES_HOME', str(home))
    monkeypatch.setattr(Path, 'home', lambda: tmp_path)
    kb.init_db()
    return home


@pytest.fixture
def client(fixture_home):
    path = Path(__file__).resolve().parents[2] / 'plugins/kanban/dashboard/plugin_api.py'
    spec = importlib.util.spec_from_file_location('wsl_workspace_test_router', path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    app = FastAPI()
    app.include_router(module.router, prefix='/api/plugins/kanban')
    return TestClient(app)


def _git(repo, *args):
    return subprocess.check_output(['git', '-C', str(repo), *args], text=True).strip()


def _repo(repo):
    repo.mkdir()
    _git(repo, 'init', '-q')
    _git(repo, '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
         'commit', '--allow-empty', '-qm', 'canary')
    _git(repo, 'remote', 'add', 'origin', 'git@github.com:pavlomakarov/workspace-canary.git')
    return dict(repo=str(repo), origin=_git(repo, 'remote', 'get-url', 'origin'), head=_git(repo, 'rev-parse', 'HEAD'))


def _terminal():
    return dict(TERMINAL_ENV='ssh', TERMINAL_CWD='/first', TERMINAL_SSH_HOST=wsl._HOST,
                TERMINAL_SSH_USER='pavlo', TERMINAL_SSH_PORT='22',
                TERMINAL_SSH_KEY='/opt/data/profiles/coding/ssh/id_ed25519',
                TERMINAL_SSH_HOST_KEY_PIN=json.dumps({'known_hosts': '/opt/data/profiles/coding/ssh/known_hosts',
                                                     'alias': '192.168.1.190'}))


def test_dashboard_binding_preserves_id_status_and_parent(client):
    spec = dict(repo='/home/pavlo/workspaces/vids', origin='git@github.com:pavlomakarov/vids.git', head='a' * 40)
    with kbc.connect() as conn:
        parent = kb.create_task(conn, title='parent')
        tid = kb.create_task(conn, title='same card', assignee='coding', workspace_kind='worktree', parents=[parent])
        other = kb.create_task(conn, title='other profile', assignee='other', parents=[parent])
    url = '/api/plugins/kanban/tasks/' + tid
    end = '/executor-workspace/wsl'
    assert client.put(url + end, json={**spec, 'repo': '/home/pavlo/workspaces/../private'}).status_code == 400
    assert client.put(url + end, json={**spec, 'status': 'ready'}).status_code == 422
    assert client.put('/api/plugins/kanban/tasks/' + other + end, json=spec).status_code == 409
    assert client.put(url + end, json=spec).status_code == 200
    assert client.put(url + end, json={**spec, 'head': 'b' * 40}).status_code == 409
    detail = client.get(url).json()
    task = detail['task']
    assert (task['id'], task['assignee'], task['status'], task['workspace_kind'], task['workspace_path']) == (
        tid, 'coding', 'todo', 'scratch', None)
    assert task['executor_workspace'] == {'host': 'wsl', **spec}
    assert detail['links']['parents'] == [parent]


def test_starts_worker_in_exact_bound_worktree(fixture_home, all_assignees_spawnable, tmp_path, monkeypatch):
    remote_repo = os.getenv('HERMES_WSL_CANARY_REPO')
    if remote_repo:
        assert not Path(remote_repo).exists(), 'a Gateway-local repo would invalidate the test'
        host_wrapper = os.environ['HERMES_WSL_CANARY_WRAPPER']
        spec = dict(repo=remote_repo, origin='git@github.com:pavlomakarov/workspace-canary.git',
                    head=os.environ['HERMES_WSL_CANARY_HEAD'])

        def host(command):
            return subprocess.check_output([host_wrapper, 'operator', '--', command], text=True, timeout=45)
    else:
        spec = _repo(tmp_path / 'repo')
        monkeypatch.setattr(wsl, '_ROOT', str(tmp_path))

        def host(command):
            return subprocess.check_output(['/bin/bash', '-c', command], text=True, timeout=30)
    monkeypatch.setattr(wsl, '_exchange', host)
    monkeypatch.setattr(kanban_native, 'load_selection', lambda task: (None, None))
    monkeypatch.setattr(terminal_scope, 'build_profile_terminal_scope', lambda home: _terminal())
    monkeypatch.setattr(profiles, 'resolve_profile_env', lambda profile: str(fixture_home))
    from gateway.session_policy import LocalSessionPolicy
    monkeypatch.setattr(session_kanban, 'kanban_launch_policy', lambda *args: LocalSessionPolicy(
        'cli', 'cli', args[1], None, (), '{}', '{}', json.dumps(_terminal())))
    with kbc.connect() as conn:
        parent = kb.create_task(conn, title='gate')
        tid = kb.create_task(conn, title='bounded fixture', assignee='coding', workspace_kind='worktree', parents=[parent])
        wsl.bind(conn, tid, **spec)
        assert kb.get_task(conn, tid).status == 'todo'
        assert not dispatch.dispatch_once(conn, spawn_fn=lambda *args, **kwargs: pytest.fail('parent still open')).spawned
        assert kb.complete_task(conn, parent, summary='fixture gate satisfied')
        assert kb.get_task(conn, tid).status == 'ready'

        def spawn(task, scratch, *, board=None):
            assert Path(scratch).is_dir()
            profile = SimpleNamespace(profile_id=str(fixture_home), capabilities={'session:create'})
            policy, _ = session_kanban.build_kanban_policy(
                SimpleNamespace(native_owner=True, authority=profile, actor=profile),
                dict(task_id=task.id, run_id=task.current_run_id, claim_lock=task.claim_lock,
                     db=conn.execute('PRAGMA database_list').fetchone()[2], board='default'), {})
            tree = json.loads(policy.terminal_json)['TERMINAL_CWD']
            assert policy.cwd == scratch and tree != scratch
            output = host('cd ' + shlex.quote(tree) + ' && pwd && hostname && git rev-parse HEAD')
            path, hostname, head = output.splitlines()
            assert (path, head) == (tree, spec['head'])
            print(f'CANARY {task.id} run={task.current_run_id} worker_exit=0 {hostname}:{path} {head}')

        result = dispatch.dispatch_once(conn, spawn_fn=spawn)
        assert len(result.spawned) == 1 and result.spawned[0][:2] == (tid, 'coding'), kb.get_task(conn, tid).last_failure_error
        running = kb.get_task(conn, tid)
        assert running.status == 'running' and running.current_run_id is not None
        placed = wsl.placement(conn, running)
        assert placed['head'] == spec['head'] and placed['worktree'].endswith('/kanban-default-' + tid)
        assert not kb.unsatisfied_parents(conn, tid)


def test_wsl_refuses_wrong_origin_and_preserves_dirty_worktree(tmp_path, capsys):
    spec = _repo(tmp_path / 'repo')
    args = spec['repo'], spec['origin'], spec['head'], 'canary'
    with pytest.raises(ValueError, match='repo identity'):
        wsl._on_wsl(args[0], 'git@github.com:pavlomakarov/not-the-repo.git', *args[2:])
    assert not (Path(args[0]) / '.worktrees').exists()
    wsl._on_wsl(*args)
    tree = Path(json.loads(capsys.readouterr().out)['worktree'])
    wsl._on_wsl(*args)  # clean retry reuses its own tree
    (tree / 'untracked-owner-work').write_text('preserve')
    with pytest.raises(ValueError, match='not the clean'):
        wsl._on_wsl(*args)
    assert (tree / 'untracked-owner-work').read_text() == 'preserve'


def test_terminal_posture_preserves_pinned_route():
    placed = {'worktree': '/assigned/tree'}
    terminal = _terminal()
    assert wsl.apply_terminal_workspace(terminal, placed) == {**terminal, 'TERMINAL_CWD': '/assigned/tree'}
    with pytest.raises(ValueError, match='enrolled WSL route'):
        wsl.apply_terminal_workspace({**terminal, 'TERMINAL_ENV': 'local'}, placed)

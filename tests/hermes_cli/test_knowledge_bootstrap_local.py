"""Knowledge bootstrap contracts through the real profile staging transaction."""
import hashlib
import io
import json
from pathlib import Path

import pytest

from hermes_cli import knowledge_bootstrap_local as bootstrap
from hermes_cli import default_plugins, profiles, profiles_initialization
from hermes_cli.config_backend import read_config_doc
from hermes_cli.profile_env import load_env_file
from hermes_cli.profile_provision import ProfileCreateRequest, provision_profile


@pytest.fixture
def bootstrap_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(home))
    (home / "config.yaml").write_text(
        "model:\n  default: private-model\n  provider: lab\n"
        "  api_key: inline-model-secret\n"
        "providers:\n  lab:\n    api_key: inline-provider-secret\n"
    )
    (home / ".env").write_text("OPENAI_API_KEY=launch-api-secret\n")
    (home / "auth.json").write_text('{"token": "launch-login-secret"}')
    skill = tmp_path / "knowledge-write.md"
    skill.write_text("fixture required skill\n")
    monkeypatch.setattr(bootstrap, "policy", lambda: {
        "broker": "http://hermes-knowledge-bootstrap:8770",
        "skill_file": str(skill),
        "skill_sha256": hashlib.sha256(skill.read_bytes()).hexdigest(),
    })
    monkeypatch.setattr(profiles, "seed_profile_skills", lambda *a, **kw: {"copied": []})
    monkeypatch.setattr(default_plugins, "ensure_defaults", lambda **kw: (0, {}))
    monkeypatch.setattr(profiles, "_maybe_register_gateway_service", lambda *a: None)
    monkeypatch.setattr(profiles, "_notify_multiplexer", lambda *a: None)
    return home


def broker_reply(req):
    body = json.loads(req.data)
    return io.BytesIO(json.dumps({
        "profile": body["profile"], "ready": True,
        "endpoint": "http://hermes-knowledge-bootstrap:8770/mcp/" + body["profile"],
        "capability": "A" * 43,
    }).encode())


def test_fresh_no_credentials_bootstraps_in_real_staging(bootstrap_home, monkeypatch):
    seen = []

    def provision(req):
        body = json.loads(req.data)
        stage = bootstrap_home / "profiles" / body["stage"]
        assert stage.name.startswith(".fresh.staging-")
        assert not (stage.parent / "fresh").exists()
        cfg = read_config_doc(stage / "config.yaml")
        assert cfg["mcp_servers"]["knowledge"]["url"].endswith("/mcp/fresh")
        assert (stage / "skills/knowledge-write/SKILL.md").is_file()
        seen.append(body)
        return broker_reply(req)

    monkeypatch.setattr(bootstrap, "_open_provision", provision)
    result = provision_profile(ProfileCreateRequest(
        name="fresh", mirror_credentials=False, alias=False, no_skills=True,
    ))
    assert len(seen) == 1
    cfg = read_config_doc(result.path / "config.yaml")
    assert cfg["mcp_servers"]["knowledge"] == {
        "url": "http://hermes-knowledge-bootstrap:8770/mcp/fresh",
        "headers": {"Authorization": "Bearer ${env:HK_KNOWLEDGE_CAP}"},
        "tools": {"include": ["knowledge_search", "knowledge_status", "knowledge_write"]},
    }
    assert "model" not in cfg and "providers" not in cfg
    assert "knowledge-write" not in cfg["skills"]["disabled"]
    assert load_env_file(result.path / ".env") == {"HK_KNOWLEDGE_CAP": "A" * 43}
    assert not (result.path / "auth.json").exists()
    assert (result.path / "skills/knowledge-write/SKILL.md").read_text() == "fixture required skill\n"
    assert result.mirrored["env"] is False
    assert result.mirrored["model_inherited"] is False
    marker = json.loads((result.path / ".knowledge-bootstrap.json").read_text())
    receipt = result.path.parent / ".knowledge-bootstrap-receipts" / marker["attempt_receipt"]
    assert json.loads(receipt.read_text())["nonce"] == seen[0]["nonce"]
    assert seen[0]["nonce"] not in receipt.name


@pytest.mark.parametrize("failure", ["publish", "response", "interrupt", "marker"])
def test_post_provision_failure_retains_attempt_audit(bootstrap_home, monkeypatch, failure):
    granted = []

    def provision(req):
        body = json.loads(req.data)
        receipts = list((bootstrap_home / "profiles" / ".knowledge-bootstrap-receipts").glob("*.json"))
        assert len(receipts) == 1
        assert json.loads(receipts[0].read_text())["nonce"] == body["nonce"]
        granted.append(body)
        if failure == "response":
            raise OSError("response lost after grant")
        if failure == "interrupt":
            raise KeyboardInterrupt()
        return broker_reply(req)

    def refuse_publish(*args):
        raise OSError("fixture publication failure")

    monkeypatch.setattr(bootstrap, "_open_provision", provision)
    if failure == "publish":
        monkeypatch.setattr(profiles_initialization, "publish_staging", refuse_publish)
    if failure == "marker":
        write_json = bootstrap._write_private_json

        def fail_marker(path, value):
            if path.name == ".knowledge-bootstrap.json":
                raise OSError("fixture marker write failed")
            write_json(path, value)

        monkeypatch.setattr(bootstrap, "_write_private_json", fail_marker)
    with pytest.raises((ValueError, OSError, KeyboardInterrupt)):
        provision_profile(ProfileCreateRequest(name="fresh", mirror_credentials=False, alias=False))
    assert len(granted) == 1
    root = bootstrap_home / "profiles"
    assert not (root / "fresh").exists()
    assert not list(root.glob(".fresh.staging-*"))
    receipts = list((root / ".knowledge-bootstrap-receipts").glob("*.json"))
    assert len(receipts) == 1
    receipt = json.loads(receipts[0].read_text())
    assert receipt["profile"] == "fresh"
    assert receipt["nonce"] == granted[0]["nonce"]
    assert receipt["stage"] == granted[0]["stage"]
    assert receipt["outcome"] == "unknown"
    assert "capability" not in receipt
    assert receipts[0].stat().st_mode & 0o777 == 0o600
    assert receipts[0].parent.stat().st_mode & 0o777 == 0o700
    assert not list(root.rglob(".env"))
    assert profiles.profiles_to_serve(multiplex=True) == [("default", bootstrap_home)]


@pytest.mark.parametrize("config", [
    "skills:\n  disabled: not-a-list\n",
    "skills: []\n",
    "mcp_servers: []\n",
    "- not-a-mapping\n",
    "broken: [\n",
])
def test_invalid_local_config_never_provisions(bootstrap_home, monkeypatch, config):
    calls = []
    finish = profiles_initialization.finish_profile_layout

    def invalid_layout(stage, **kwargs):
        finish(stage, **kwargs)
        (stage / "config.yaml").write_text(config)

    monkeypatch.setattr(profiles_initialization, "finish_profile_layout", invalid_layout)
    monkeypatch.setattr(bootstrap, "_open_provision", lambda req: calls.append(req))
    with pytest.raises(ValueError):
        provision_profile(ProfileCreateRequest(name="fresh", mirror_credentials=False, alias=False))
    assert calls == []
    assert not (bootstrap_home / "profiles/fresh").exists()


def test_unprotected_receipt_directory_never_provisions(bootstrap_home, monkeypatch):
    root = bootstrap_home / "profiles"
    root.mkdir()
    receipts = root / ".knowledge-bootstrap-receipts"
    receipts.mkdir(mode=0o755)
    receipts.chmod(0o755)
    calls = []
    monkeypatch.setattr(bootstrap, "_open_provision", lambda req: calls.append(req))
    with pytest.raises(ValueError, match="no provisioning request sent"):
        provision_profile(ProfileCreateRequest(name="fresh", mirror_credentials=False, alias=False))
    assert calls == []
    assert list(receipts.iterdir()) == []
    assert not (root / "fresh").exists()


def test_dangling_policy_symlink_fails_closed(tmp_path, monkeypatch):
    policy = tmp_path / "policy.json"
    policy.symlink_to(tmp_path / "missing")
    monkeypatch.setattr(bootstrap, "POLICY", policy)
    with pytest.raises(ValueError, match="symlink"):
        bootstrap.policy()

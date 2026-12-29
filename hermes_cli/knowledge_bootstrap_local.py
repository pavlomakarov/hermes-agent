"""Unprivileged pre-publication client for the separated Knowledge broker.

Only /provision is defined by the available broker contract. Attempt receipts
survive staging rollback; they do not claim that a remote grant was revoked.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import urllib.request

from hermes_cli.config import atomic_config_replace
from hermes_cli.config_backend import read_config_doc, supports_file_tooling

POLICY = Path("/etc/hermes/knowledge-bootstrap-local.json")


def policy():
    if POLICY.is_symlink():
        raise ValueError("Knowledge policy must not be a symlink")
    if not POLICY.exists():
        return None
    stat = POLICY.stat()
    if stat.st_uid != 0 or stat.st_mode & 0o022:
        raise ValueError("Knowledge policy is not protected")
    value = json.loads(POLICY.read_text(encoding="utf-8"))
    if value.get("enabled") is not True or value.get("version") != 1:
        raise ValueError("Knowledge bootstrap policy invalid")
    if value.get("broker") != "http://hermes-knowledge-bootstrap:8770":
        raise ValueError("Knowledge broker route invalid")
    return value


def deny_alternate_ingress():
    if policy() is not None:
        raise ValueError(
            "Knowledge bootstrap requires profile create/clone; import or distribution "
            "install is not supported while this policy is enabled"
        )


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _open_provision(req):
    # The nonce is identity-scoped; never send it through environment proxies or redirects.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    return opener.open(req, timeout=180)


def _write_private_json(path: Path, value: dict) -> None:
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(value, stream)
        stream.flush()
        os.fsync(stream.fileno())


def _attempt_receipt(stage: Path, payload: dict, broker: str) -> Path:
    # Outside the disposable staging tree, and hidden from profile enumeration.
    directory = stage.parent / ".knowledge-bootstrap-receipts"
    directory.mkdir(mode=0o700, exist_ok=True)
    stat = directory.lstat()
    if directory.is_symlink() or stat.st_uid != os.getuid() or stat.st_mode & 0o077:
        raise ValueError("Knowledge receipt directory is not protected")
    receipt = directory / f"{payload['profile']}-{secrets.token_hex(16)}.json"
    _write_private_json(receipt, {
        "version": 1, **payload, "broker": broker, "outcome": "unknown",
        "recovery": "Reconcile this profile/stage/nonce with the broker operator before "
                    "retrying. No revocation API is defined by this client contract.",
    })
    # Persist both the receipt entry and a newly created receipt directory before HTTP.
    for parent in (directory, directory.parent):
        fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return receipt


def _prepare_local(stage: Path, expected: str, data: bytes) -> None:
    path = stage / "config.yaml"
    try:
        cfg = read_config_doc(path)
    except FileNotFoundError:
        cfg = {}
    if cfg is None:
        cfg = {}
    if not isinstance(cfg, dict):
        raise ValueError("Knowledge config must be a mapping")
    mcp = cfg.setdefault("mcp_servers", {})
    skills = cfg.setdefault("skills", {})
    if not isinstance(mcp, dict) or not isinstance(skills, dict):
        raise ValueError("Knowledge MCP and skills config must be mappings")
    disabled = skills.get("disabled", [])
    if not isinstance(disabled, list) or any(not isinstance(v, str) for v in disabled):
        raise ValueError("Knowledge disabled skills must be a list of names")
    mcp["knowledge"] = {
        "url": expected,
        "headers": {"Authorization": "Bearer ${env:HK_KNOWLEDGE_CAP}"},
        "tools": {"include": ["knowledge_search", "knowledge_status", "knowledge_write"]},
    }
    skills["disabled"] = [v for v in disabled if v != "knowledge-write"]
    # Deliberate replacement of any cloned Knowledge binding; never seed launch credentials.
    atomic_config_replace(path, cfg)
    os.chmod(path, 0o600)
    target = stage / "skills/knowledge-write"
    target.mkdir(parents=True, exist_ok=True)
    (target / "SKILL.md").write_bytes(data)
    # Exercise the remaining secret write destination before minting a remote grant.
    fd = os.open(stage / ".env", os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)


def prepare(name, stage):
    value = policy()
    if value is None:
        return
    if not supports_file_tooling():
        raise ValueError("Knowledge bootstrap requires a local file config backend")
    if not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", name):
        raise ValueError("Knowledge profile invalid")
    stage = Path(stage)
    for path in (
        stage, stage / "config.yaml", stage / ".env", stage / "skills",
        stage / "skills/knowledge-write", stage / "skills/knowledge-write/SKILL.md",
        stage / ".knowledge-bootstrap.json",
    ):
        if path.is_symlink():
            raise ValueError("Knowledge stage contains unsafe symlink")
    data = Path(value["skill_file"]).read_bytes()
    if hashlib.sha256(data).hexdigest() != value["skill_sha256"]:
        raise ValueError("Knowledge skill integrity failed")
    expected = value["broker"] + "/mcp/" + name
    request = stage / ".knowledge-provision-request.json"
    if request.exists() or request.is_symlink():
        raise ValueError("Knowledge stage already has a request")
    receipt = None
    try:
        _prepare_local(stage, expected, data)
        nonce = secrets.token_hex(32)
        _write_private_json(request, {"profile": name, "nonce": nonce})
        payload = {"profile": name, "stage": stage.name, "nonce": nonce}
        receipt = _attempt_receipt(stage, payload, value["broker"])
        req = urllib.request.Request(
            value["broker"] + "/provision", data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
        )
        with _open_provision(req) as response:
            reply = json.load(response)
        if (not isinstance(reply, dict) or reply.get("profile") != name
                or reply.get("ready") is not True or reply.get("endpoint") != expected):
            raise ValueError("Knowledge provisioning readiness failed")
        cap = reply.get("capability", "")
        if not isinstance(cap, str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}", cap):
            raise ValueError("Knowledge capability invalid")
        # Capability is newly derived per identity; no existing bearer is copied.
        fd = os.open(stage / ".env", os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
        with os.fdopen(fd, "a", encoding="utf-8") as stream:
            stream.write("\nHK_KNOWLEDGE_CAP=" + cap + "\n")
        # A clone's previous marker must not identify this new attempt.
        marker = stage / ".knowledge-bootstrap.json"
        marker.unlink(missing_ok=True)
        _write_private_json(marker, {
            "version": 1, "profile": name, "ready": True, "broker": value["broker"],
            "skill_sha256": value["skill_sha256"], "attempt_receipt": receipt.name,
        })
    except Exception:
        recovery = (
            f"; broker outcome unknown, reconcile receipt {receipt} before retrying"
            if receipt is not None else "; local preparation failed, no provisioning request sent"
        )
        raise ValueError("Knowledge bootstrap failed before publication" + recovery) from None
    finally:
        request.unlink(missing_ok=True)

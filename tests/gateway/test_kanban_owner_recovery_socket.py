"""Real native control tickets + GatewayClient; never manufacture AuthorityConnection grants."""
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from websockets.asyncio.client import connect

from hermes_cli import kanban_db_connect as kbc
from hermes_cli.gateway_client import GatewayClient, GatewayRPCError, connect_gateway, gateway_ws_target
from hermes_cli.gateway_runtime import GatewayEndpoint
from tests.gateway.test_kanban_owner_recovery import dump, legacy_ancestor, seed
from tests.gateway.test_native_http_auth import daemon, ticket


async def exercise(home, endpoint, board, action, params):
    before = dump(board.conn)
    async with connect_gateway(endpoint=endpoint) as client:
        preview = await client.rpc(f"kanban.{action}", **params)
    assert preview["applied"] is False
    assert dump(board.conn) == before
    confirmed = {**params, "dry_run": False, "expected_state": preview["expected_state"]}
    # Supported same-user forwarded principal, not an owner grant fabricated in Python.
    async with connect_gateway(endpoint=endpoint, subject='auth:v1:["fixture","local","nonowner"]') as client:
        for request in (params, confirmed):
            with pytest.raises(GatewayRPCError, match="permission_denied"):
                await client.rpc(f"kanban.{action}", **request)
    assert dump(board.conn) == before

    descriptor = {"instance_id": endpoint.instance_id}
    token = await asyncio.to_thread(ticket, home, descriptor, "worker-adoption")
    url, protocols = gateway_ws_target(endpoint, token)
    async with connect(url, subprotocols=protocols, proxy=None) as ws, GatewayClient(ws) as client:
        for request in (params, confirmed):
            with pytest.raises(GatewayRPCError, match="permission_denied"):
                await client.rpc(f"kanban.{action}", **request)
    assert dump(board.conn) == before

    async with connect_gateway(endpoint=endpoint) as client:
        receipt = await client.rpc(f"kanban.{action}", **confirmed)
        assert receipt["applied"] is True
    # A fresh native ticket/socket must return the exact receipt without another audit/wake.
    after = dump(board.conn)
    async with connect_gateway(endpoint=endpoint) as client:
        assert await client.rpc(f"kanban.{action}", **confirmed) == receipt
    assert dump(board.conn) == after
    assert board.conn.execute("SELECT count(*) FROM kanban_recovery_requests").fetchone()[0] == 1
    assert board.conn.execute("SELECT wake_consumed FROM kanban_recovery_requests").fetchone()[0] == 0
    assert not board.conn.execute("SELECT 1 FROM task_events WHERE kind='recovery_wake'").fetchone()
    return {"action": action, "preview": "applied=false", "confirm": "applied=true",
            "reconnect_replay": "identical", "nonowner": "permission_denied",
            "worker_adoption": "permission_denied", "task_id": params["task_id"],
            "run_id": params["expected_run_id"], "instance_id": endpoint.instance_id}


@pytest.mark.platforms("linux")
@pytest.mark.parametrize("action", ["reopen", "workspace_retry"])
def test_native_owner_preview_confirm_and_transport_denials(tmp_path, monkeypatch, action):
    # Same documented normal-runtime fixture as native HTTP auth. No production env is
    # cleared: hermes_child_env builds a new allowlisted environment for this synthetic child.
    with daemon(tmp_path, config_overrides={"kanban": {
            "dispatch_in_gateway": False, "notify_in_gateway": False}}) as (home, descriptor):
        monkeypatch.setenv("HERMES_HOME", str(home))
        monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
        monkeypatch.setattr(Path, "home", lambda: tmp_path / "user")
        endpoint = GatewayEndpoint(
            profile_id=str(home), instance_id=descriptor["instance_id"],
            authority_epoch=descriptor["authority_epoch"], runtime_protocol=descriptor["runtime_protocol"],
            api_origin=descriptor["api_origin"], supervisor=descriptor["supervisor"],
            capabilities=frozenset(descriptor["capabilities"]), control_home=str(home))
        with kbc.connect_closing(board="default") as conn:
            board = SimpleNamespace(conn=conn, home=home)
            params = (legacy_ancestor(board, monkeypatch)[0] if action == "workspace_retry"
                      else seed(board, action))
            proof = asyncio.run(exercise(home, endpoint, board, action, params))
            (tmp_path / "recovery-proof.json").write_text(json.dumps(proof, indent=2), encoding="utf-8")

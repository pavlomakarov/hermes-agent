"""Fixture-only PAV-171 composition at run_task's successful tracked admission boundary."""
import asyncio
from hashlib import sha256
from dataclasses import replace
import pytest
from gateway.session_kanban_claim_bridge import Enrollment, ContractDenied
from persistence.core.errors import AuthorityRefusal
from tests.gateway.test_kanban_finite_admission import kanban_owner, _CONFIG

def _enrollment(claim):
    payload = b"fixture-only-immutable-enrollment"
    return Enrollment(claim.worker_id, claim.board, claim.task_id, claim.run_id, "fixture-tenant", sha256(payload).hexdigest(), payload)
class FakeBridge:
    def __init__(self): self.calls = []
    def build_enrolled_private_context(self, *, claim, enrollment):
        self.calls.append((claim, enrollment)); return {"fixture": True}

def test_scoped_preflight_without_injected_resolver_refuses(kanban_owner):
    owner = kanban_owner(_CONFIG); owner.connection.kanban_private_context_required = True
    async def run():
        try:
            from gateway.session_kanban import run_task
            with pytest.raises(AuthorityRefusal) as exc: await run_task(owner.connection, owner.params)
            assert exc.value.reason == "kanban_private_context_unavailable"
        finally: await owner.close()
    asyncio.run(run())

def test_typed_enrollment_and_fake_bridge_are_called_only_after_admission(kanban_owner):
    owner = kanban_owner(_CONFIG); owner.connection.kanban_private_context_required = True
    bridge = FakeBridge(); captured = []
    def resolver(claim): captured.append(claim); return _enrollment(claim), bridge
    owner.connection.kanban_enrollment_resolver = resolver
    async def run():
        try:
            from gateway.session_kanban import run_task
            return await run_task(owner.connection, owner.params)
        finally: await owner.close()
    result = asyncio.run(run())
    assert result["session_id"]
    assert len(captured) == len(bridge.calls) == 1 and bridge.calls[0][0] is captured[0]
    assert (captured[0].task_id, captured[0].run_id, captured[0].claim_lock) == (owner.params["task_id"], owner.params["run_id"], owner.params["claim_lock"])

def test_enrollment_mismatch_fails_closed_before_resume_or_submit(kanban_owner):
    owner = kanban_owner(_CONFIG); owner.connection.kanban_private_context_required = True; bridge = FakeBridge()
    def resolver(claim): return replace(_enrollment(claim), run_id=claim.run_id + 1), bridge
    owner.connection.kanban_enrollment_resolver = resolver
    async def run():
        try:
            from gateway.session_kanban import run_task
            with pytest.raises(ContractDenied): await run_task(owner.connection, owner.params)
            assert bridge.calls == []
            assert not owner.authority.persistence.admissions.list(session_id="owner-session", pending_only=False)
        finally: await owner.close()
    asyncio.run(run())

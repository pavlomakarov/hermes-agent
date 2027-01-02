"""PAV-171 offline dispatcher preflight contract at the trusted post-admit boundary."""
import asyncio
from hashlib import sha256

from typing import cast

import pytest

from gateway.session_kanban_claim_bridge import (
    CapabilityBlocker,
    DeploymentEnrollmentRegistry,
    Enrollment,
    ServerValidatedClaim,
    preflight_and_build,
)
from tests.gateway.test_kanban_finite_admission import kanban_owner, _CONFIG


class FakeRawRoute:
    def __init__(self, payload):
        self.payload = payload
        self.gets = []
        self.builds = []

    def list_objects(self, **_kwargs):
        raise PermissionError("LIST denied by design")

    def get_object_exact(self, *, object_key):
        self.gets.append(object_key)
        return self.payload

    def raw_tar_body(self, *, object_bytes):
        return b"raw-tar:" + object_bytes

    def build_raw(self, *, endpoint_id, body):
        self.builds.append((endpoint_id, body))
        return {"accepted": True}


class UrlOnlyRoute:
    def __init__(self, payload):
        self.payload = payload
        self.gets = []
        self.builds = []

    def list_objects(self, **_kwargs):
        raise PermissionError("LIST denied by design")

    def get_object_exact(self, *, object_key):
        self.gets.append(object_key)
        return self.payload

    def build_from_url(self, *, endpoint_id, url):
        self.builds.append((endpoint_id, url))
        return {"accepted": True}


def _enrollment(claim, payload=b"pinned context bytes", **overrides):
    values = dict(
        worker_id=claim.worker_id,
        board=claim.board,
        task_id=claim.task_id,
        run_id=claim.run_id,
        tenant="",
        pin_sha256=sha256(payload).hexdigest(),
        payload=payload,
        claim_lock=claim.claim_lock,
        object_key="private/build-context.tar",
        service_identity="svc-omv",
        endpoint_id=2,
    )
    values.update(overrides)
    return Enrollment(**values)


def test_dispatcher_preflight_builds_on_same_worker_route_and_persists_sanitized_receipt(kanban_owner):
    route = FakeRawRoute(b"pinned context bytes")
    captured = []

    class Registry:
        def resolve(self, claim):
            captured.append(claim)
            return _enrollment(claim), route

    owner = kanban_owner(_CONFIG, DeploymentEnrollmentRegistry(Registry().resolve))
    assert owner.connection.kanban_private_context_required is True

    async def run():
        try:
            from gateway.session_kanban import run_task
            return await run_task(owner.connection, owner.params)
        finally:
            await owner.close()

    result = asyncio.run(run())
    assert result["session_id"]
    assert len(captured) == 1
    assert route.gets == ["private/build-context.tar"]
    assert route.builds == [(2, b"raw-tar:pinned context bytes")]
    from contextlib import closing
    from hermes_cli.kanban_db_connect import connect
    with closing(connect(board='owned')) as conn:
        event = conn.execute(
            "SELECT payload FROM task_events WHERE task_id=? AND run_id=? AND kind='private_context_preflight'",
            (owner.params["task_id"], owner.params["run_id"]),
        ).fetchone()
    assert event is not None
    receipt = __import__("json").loads(event[0])
    assert receipt == {
        "run_id": owner.params["run_id"],
        "object_sha256": sha256(b"pinned context bytes").hexdigest(),
        "service_identity": "svc-omv",
        "endpoint_id": 2,
        "get_verified": True,
        "raw_body_supported": True,
        "build_submitted": True,
    }
    assert "payload" not in receipt and "object_key" not in receipt


def test_typed_registry_rejects_enrollment_for_different_claim_before_transport():
    claim = ServerValidatedClaim("worker", "board", "task", 7, "lock")
    route = FakeRawRoute(b"pinned context bytes")
    enrollment = _enrollment(claim, claim_lock="different-lock")
    registry = DeploymentEnrollmentRegistry(lambda _claim: (enrollment, route))

    with pytest.raises(CapabilityBlocker) as exc:
        registry.resolve(claim)

    assert exc.value.capability == "run_binding_mismatch"
    assert route.gets == route.builds == []
    field_name = "run_id"
    with pytest.raises((AttributeError, TypeError)):
        setattr(claim, field_name, 8)


def test_tenant_scoped_enrollment_fails_closed_without_tenant_on_claim():
    claim = ServerValidatedClaim("worker", "board", "task", 7, "lock")
    route = FakeRawRoute(b"pinned context bytes")
    enrollment = _enrollment(claim, tenant="tenant-a")
    registry = DeploymentEnrollmentRegistry(lambda _claim: (enrollment, route))

    with pytest.raises(CapabilityBlocker) as exc:
        registry.resolve(claim)
    assert exc.value.capability == "tenant_binding_unsupported"
    assert route.gets == route.builds == []

    with pytest.raises(CapabilityBlocker) as exc:
        preflight_and_build(claim=claim, enrollment=enrollment, route=route)
    assert exc.value.capability == "tenant_binding_unsupported"
    assert route.gets == route.builds == []


def test_typed_registry_rejects_non_claim_input_without_calling_provider():
    def never_resolve(_claim: ServerValidatedClaim) -> tuple[Enrollment, FakeRawRoute]:
        raise AssertionError("untrusted input reached deployment provider")

    registry = DeploymentEnrollmentRegistry(never_resolve)

    with pytest.raises(CapabilityBlocker) as exc:
        registry.resolve(cast(ServerValidatedClaim, {"run_id": 7}))

    assert exc.value.capability == "untrusted_claim"


def test_preflight_is_default_disabled(kanban_owner):
    owner = kanban_owner(_CONFIG)
    assert owner.connection.kanban_private_context_required is False
    assert owner.connection.kanban_enrollment_resolver is None

    async def run():
        try:
            from gateway.session_kanban import run_task
            return await run_task(owner.connection, owner.params)
        finally:
            await owner.close()

    assert asyncio.run(run())["session_id"]


def test_enabled_preflight_without_server_enrollment_source_blocks(kanban_owner):
    owner = kanban_owner(_CONFIG)
    owner.connection.kanban_private_context_required = True

    async def run():
        try:
            from gateway.session_kanban import run_task
            with pytest.raises(CapabilityBlocker) as exc:
                await run_task(owner.connection, owner.params)
            assert exc.value.capability == "enrollment_unavailable"
        finally:
            await owner.close()

    asyncio.run(run())


def test_exact_get_allows_get_when_list_is_denied_and_build_uses_raw_body():
    claim = ServerValidatedClaim(
        "worker", "board", "task", 7, "lock"
    )
    route = FakeRawRoute(b"pinned context bytes")
    with pytest.raises(PermissionError):
        route.list_objects()
    result, receipt = preflight_and_build(claim=claim, enrollment=_enrollment(claim), route=route)
    assert result["accepted"] is True
    assert route.gets == ["private/build-context.tar"]
    assert route.builds == [(2, b"raw-tar:pinned context bytes")]
    assert receipt.get_verified and receipt.build_submitted


@pytest.mark.parametrize(
    ("changes", "capability"),
    [
        ({"service_identity": "other"}, "service_identity"),
        ({"endpoint_id": 3}, "endpoint"),
    ],
)
def test_wrong_identity_or_endpoint_blocks_before_get_or_build(changes, capability):
    claim = ServerValidatedClaim(
        "worker", "board", "task", 7, "lock"
    )
    route = FakeRawRoute(b"pinned context bytes")
    with pytest.raises(CapabilityBlocker) as exc:
        preflight_and_build(claim=claim, enrollment=_enrollment(claim, **changes), route=route)
    assert exc.value.capability == capability
    assert route.gets == route.builds == []


def test_wrong_exact_get_hash_blocks_without_build():
    claim = ServerValidatedClaim(
        "worker", "board", "task", 7, "lock"
    )
    route = FakeRawRoute(b"changed bytes")
    with pytest.raises(CapabilityBlocker) as exc:
        preflight_and_build(claim=claim, enrollment=_enrollment(claim), route=route)
    assert exc.value.capability == "object_hash_mismatch"
    assert route.builds == []


def test_url_only_route_and_missing_raw_helper_block_before_build():
    claim = ServerValidatedClaim(
        "worker", "board", "task", 7, "lock"
    )
    route = UrlOnlyRoute(b"pinned context bytes")
    with pytest.raises(CapabilityBlocker) as exc:
        preflight_and_build(claim=claim, enrollment=_enrollment(claim), route=route)
    assert exc.value.capability == "raw_body_route_unavailable"
    assert route.gets == route.builds == []


def test_denial_is_not_retried_unchanged_but_updated_pin_can_proceed():
    claim = ServerValidatedClaim(
        "worker", "board", "task", 7, "lock"
    )
    route = FakeRawRoute(b"updated context bytes")
    old = _enrollment(claim)
    with pytest.raises(CapabilityBlocker):
        preflight_and_build(claim=claim, enrollment=old, route=route)
    assert route.gets == [old.object_key] and route.builds == []
    updated = _enrollment(claim, payload=b"updated context bytes")
    _, receipt = preflight_and_build(claim=claim, enrollment=updated, route=route)
    assert route.gets == [old.object_key, updated.object_key]
    assert len(route.builds) == 1 and receipt.object_sha256 == updated.pin_sha256

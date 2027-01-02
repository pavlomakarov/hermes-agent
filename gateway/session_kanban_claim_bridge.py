"""PAV-171 run-scoped private OMV build contract; no live adapter is registered here."""
from dataclasses import dataclass
from hashlib import sha256
from typing import Protocol, Mapping, Any, Callable


class ContractDenied(RuntimeError):
    pass


class CapabilityBlocker(ContractDenied):
    """A typed, fail-closed blocker that must not be retried unchanged."""

    def __init__(self, capability: str):
        self.capability = capability
        super().__init__(f"private_build_capability:{capability}")


@dataclass(frozen=True)
class ServerValidatedClaim:
    worker_id: str
    board: str
    task_id: str
    run_id: int
    claim_lock: str


@dataclass(frozen=True)
class Enrollment:
    worker_id: str
    board: str
    task_id: str
    run_id: int
    # The admitted claim currently has no tenant field; only the tenantless contract is supported.
    tenant: str
    pin_sha256: str
    payload: bytes
    claim_lock: str = ""
    object_key: str = ""
    service_identity: str = ""
    endpoint_id: int = 0


@dataclass(frozen=True)
class PreflightReceipt:
    """Sanitized evidence; never contains object bytes, credentials, or endpoint URLs."""

    run_id: int
    object_sha256: str
    service_identity: str
    endpoint_id: int
    get_verified: bool
    raw_body_supported: bool
    build_submitted: bool


class PrivateBuildRoute(Protocol):
    """Injected per-run route. GET is exact-object; build accepts raw request bytes only."""

    def get_object_exact(self, *, object_key: str) -> bytes: ...
    def raw_tar_body(self, *, object_bytes: bytes) -> bytes: ...
    def build_raw(self, *, endpoint_id: int, body: bytes) -> Mapping[str, Any]: ...


@dataclass(frozen=True)
class DeploymentEnrollmentRegistry:
    """Typed, immutable injection point for a deployment-owned enrollment resolver.

    The registry itself performs no I/O. The trusted callback is given only the immutable,
    database-validated claim produced after admission; its result must bind to that exact run.
    """

    resolver: Callable[[ServerValidatedClaim], tuple[Enrollment, PrivateBuildRoute]]

    def resolve(self, claim: ServerValidatedClaim) -> tuple[Enrollment, PrivateBuildRoute]:
        if (
            type(claim) is not ServerValidatedClaim
            or type(claim.run_id) is not int
            or claim.run_id <= 0
            or any(
                type(value) is not str or not value
                for value in (
                    claim.worker_id, claim.board, claim.task_id, claim.claim_lock
                )
            )
        ):
            raise CapabilityBlocker("untrusted_claim")
        try:
            enrollment, route = self.resolver(claim)
        except CapabilityBlocker:
            raise
        except Exception as exc:
            raise CapabilityBlocker("enrollment_unavailable") from exc
        if type(enrollment) is not Enrollment:
            raise CapabilityBlocker("untrusted_enrollment")
        if (
            enrollment.worker_id != claim.worker_id
            or enrollment.board != claim.board
            or enrollment.task_id != claim.task_id
            or type(enrollment.run_id) is not int
            or enrollment.run_id != claim.run_id
            or enrollment.claim_lock != claim.claim_lock
        ):
            raise CapabilityBlocker("run_binding_mismatch")
        if type(enrollment.tenant) is not str or enrollment.tenant != "":
            raise CapabilityBlocker("tenant_binding_unsupported")
        if not all(callable(getattr(route, name, None)) for name in (
            "get_object_exact", "raw_tar_body", "build_raw"
        )):
            raise CapabilityBlocker("route_unavailable")
        return enrollment, route


def preflight_and_build(
    *, claim: ServerValidatedClaim, enrollment: Enrollment, route: PrivateBuildRoute
) -> tuple[Mapping[str, Any], PreflightReceipt]:
    """Verify the exact pinned object and supported raw-body route, then use that route.

    Capability denials occur before a build. This function never retries. A fresh attempt must
    be supplied with updated pins or route capabilities by its own trusted resolver.
    """
    if type(claim) is not ServerValidatedClaim or type(enrollment) is not Enrollment:
        raise CapabilityBlocker("untrusted_enrollment")
    if (
        not claim.worker_id
        or not claim.claim_lock
        or claim.worker_id != enrollment.worker_id
        or claim.board != enrollment.board
        or claim.task_id != enrollment.task_id
        or type(claim.run_id) is not int
        or claim.run_id != enrollment.run_id
        or not enrollment.claim_lock
        or claim.claim_lock != enrollment.claim_lock
    ):
        raise CapabilityBlocker("run_binding_mismatch")
    if type(enrollment.tenant) is not str or enrollment.tenant != "":
        raise CapabilityBlocker("tenant_binding_unsupported")
    if enrollment.service_identity != "svc-omv":
        raise CapabilityBlocker("service_identity")
    if type(enrollment.endpoint_id) is not int or enrollment.endpoint_id != 2:
        raise CapabilityBlocker("endpoint")
    if not enrollment.object_key or type(enrollment.payload) is not bytes:
        raise CapabilityBlocker("object_pin_missing")
    if len(enrollment.pin_sha256) != 64 or any(c not in "0123456789abcdef" for c in enrollment.pin_sha256):
        raise CapabilityBlocker("sha256_pin_invalid")

    get = getattr(route, "get_object_exact", None)
    raw_helper = getattr(route, "raw_tar_body", None)
    build = getattr(route, "build_raw", None)
    if not callable(get):
        raise CapabilityBlocker("exact_get_unavailable")
    if not callable(raw_helper) or not callable(build):
        raise CapabilityBlocker("raw_body_route_unavailable")
    try:
        fetched = get(object_key=enrollment.object_key)
    except Exception as exc:
        raise CapabilityBlocker("exact_get_failed") from exc
    if (
        type(fetched) is not bytes
        or sha256(fetched).hexdigest() != enrollment.pin_sha256
        or fetched != enrollment.payload
    ):
        raise CapabilityBlocker("object_hash_mismatch")
    try:
        body = raw_helper(object_bytes=fetched)
    except Exception as exc:
        raise CapabilityBlocker("raw_body_route_unavailable") from exc
    if type(body) is not bytes or not body:
        raise CapabilityBlocker("raw_body_route_unavailable")
    result = build(endpoint_id=2, body=body)
    if not isinstance(result, Mapping):
        raise CapabilityBlocker("build_response_invalid")
    receipt = PreflightReceipt(
        claim.run_id, enrollment.pin_sha256, "svc-omv", 2, True, True, True
    )
    return result, receipt

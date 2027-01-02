"""PAV-171 compositional seam. No provider, enrollment source, or grant is registered here."""
from dataclasses import dataclass
from hashlib import sha256
from typing import Protocol, Mapping, Any

class ContractDenied(RuntimeError):
    pass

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
    tenant: str
    pin_sha256: str
    payload: bytes

class ApprovedBridge(Protocol):
    def build_enrolled_private_context(self, *, claim: ServerValidatedClaim, enrollment: Enrollment) -> Mapping[str, Any]: ...

def invoke_after_admit(*, admitted_claim: ServerValidatedClaim, enrollment: Enrollment, bridge: ApprovedBridge) -> Mapping[str, Any]:
    if type(admitted_claim) is not ServerValidatedClaim or type(enrollment) is not Enrollment:
        raise ContractDenied("trusted admitted claim and enrollment required")
    if (not admitted_claim.worker_id or not admitted_claim.claim_lock or
        admitted_claim.worker_id != enrollment.worker_id or admitted_claim.board != enrollment.board or
        admitted_claim.task_id != enrollment.task_id or type(admitted_claim.run_id) is not int or
        admitted_claim.run_id != enrollment.run_id):
        raise ContractDenied("claim does not match enrolled worker/run")
    if type(enrollment.payload) is not bytes or not enrollment.payload or sha256(enrollment.payload).hexdigest() != enrollment.pin_sha256:
        raise ContractDenied("immutable enrollment pin mismatch")
    method = getattr(bridge, "build_enrolled_private_context", None)
    if not callable(method):
        raise ContractDenied("approved bridge unavailable")
    result = method(claim=admitted_claim, enrollment=enrollment)
    if not isinstance(result, Mapping):
        raise ContractDenied("bridge returned invalid result")
    return result

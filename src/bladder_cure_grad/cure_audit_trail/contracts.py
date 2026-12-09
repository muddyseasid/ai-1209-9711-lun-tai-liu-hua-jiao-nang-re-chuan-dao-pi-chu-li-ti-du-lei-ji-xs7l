"""Data contracts for pre/post reconciliation and audit trail reports."""

from dataclasses import dataclass

from bladder_cure_grad.cavity_zero_mask.contracts import MaskedBatchResult
from bladder_cure_grad.cure_eta_accum.contracts import GradAccumResult
from bladder_cure_grad.press_cycle_in.contracts import CycleWindowConfig, IngestBatchPlan
from bladder_cure_grad.thermal_exact_red.contracts import ExactReductionOutput
from bladder_cure_grad.undercure_arbiter.contracts import ArbiterDecision
from bladder_cure_grad.vulcan_ledger_wal.contracts import CheckpointState, PolicySnapshot


@dataclass(frozen=True, slots=True)
class BatchPipelineConfig:
    """Default batch pipeline window and chunking behavior."""

    window_allow_late_ms: int = 15000
    micro_batch_size: int = 8
    pad_to_multiple: bool = True


@dataclass(frozen=True, slots=True)
class BatchPipelineEvaluation:
    """All deterministic artifacts of one full batch pipeline evaluation.

    The same evaluation drives a one-shot whole-mold commit and the resumable
    stream path, guaranteeing identical cure degree for identical sample sets.
    """

    batch_id: str
    press_id: str
    expected_revision: int
    chunk_sz: int
    active_policy: PolicySnapshot
    checkpoint: CheckpointState
    window_config: CycleWindowConfig
    plan: IngestBatchPlan
    masked: MaskedBatchResult
    reduction: ExactReductionOutput
    grad_micro: GradAccumResult
    grad_single: GradAccumResult
    decision: ArbiterDecision
    payload_digest: str


@dataclass(frozen=True, slots=True)
class ReconciliationRecord:
    """End-to-end pre/post reconciliation summary for a committed curing batch."""

    batch_id: str
    press_id: str
    policy_version: str
    revision: int
    commit_status: str
    verdict: str
    accepted: bool
    raw_count: int
    valid_count: int
    rejected_count: int
    padding_count: int
    sentinel_count: int
    non_finite_count: int
    pre_cure_eq: float
    post_cure_eq: float
    parity_delta: float
    quarantined_cavities: tuple[str, ...]
    downweighted_cavities: tuple[str, ...]
    checkpoint_id: str
    reduction_digest: str
    frozen_flag: bool


@dataclass(frozen=True, slots=True)
class AuditTrailReport:
    """Consolidated ledger state, reconciliation summaries, and WAL audit events."""

    state_summary: dict
    records: tuple[ReconciliationRecord, ...]
    events: tuple[dict, ...]
    frozen_count: int
    retracted_count: int

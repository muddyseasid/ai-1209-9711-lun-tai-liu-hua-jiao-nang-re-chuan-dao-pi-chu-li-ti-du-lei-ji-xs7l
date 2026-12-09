"""Data contracts for break-stream resumption (断流续传).

A whole-mold (整模) capsule heat-conduction reading stream is split into
resumable segments at the batch entry. Segments may arrive out of order,
be retried after network recovery, or end with a short tail segment. The
assembler deduplicates retries, gates ahead-of-window readings, detects
completion, and tracks provisional/final under-cure alarms.
"""

from dataclasses import dataclass, field
from typing import Any

from bladder_cure_grad.press_cycle_in.contracts import CuringProbeSample


# Session lifecycle states.
SESSION_OPEN = "open"
SESSION_COMPLETE = "complete"
SESSION_SETTLED = "settled"
SESSION_VOIDED = "voided"

# Segment ingestion outcomes.
OUTCOME_APPLIED = "applied"
OUTCOME_DUPLICATE = "duplicate"
OUTCOME_VOIDED = "voided"
OUTCOME_CONFLICT = "conflict"

# Completion reasons.
COMPLETION_MANIFEST = "manifest_complete"
COMPLETION_SHORT_TAIL = "short_tail"
COMPLETION_EXPLICIT = "explicit"

# Alarm kinds and lifecycle statuses.
ALARM_PROVISIONAL = "undercure_provisional"
ALARM_CONFIRMED = "undercure_confirmed"
ALARM_CLEARED = "alarm_cleared"
ALARM_STATUS_ACTIVE = "active"
ALARM_STATUS_CONFIRMED = "confirmed"
ALARM_STATUS_CLEARED = "cleared"

ALARM_LEVEL_WARNING = "warning"
ALARM_LEVEL_CRITICAL = "critical"


class StreamResumeError(RuntimeError):
    """Base class for break-stream resumption failures."""


class StreamSessionVoidedError(StreamResumeError):
    """Raised when a voided (e.g. post-rollback) session receives data or finalizes."""

    def __init__(self, batch_id: str, reason: str = "session_voided") -> None:
        self.batch_id = batch_id
        self.reason = reason
        super().__init__(f"stream session {batch_id} is voided: {reason}")


class StreamSessionSettledError(StreamResumeError):
    """Raised when new data arrives after the session has been settled."""

    def __init__(self, batch_id: str) -> None:
        self.batch_id = batch_id
        super().__init__(f"stream session {batch_id} already settled")


class StreamIncompleteError(StreamResumeError):
    """Raised when finalization is requested before all segments have arrived."""

    def __init__(self, batch_id: str, missing_indices: tuple[int, ...]) -> None:
        self.batch_id = batch_id
        self.missing_indices = tuple(missing_indices)
        super().__init__(f"stream session {batch_id} incomplete; missing segments {self.missing_indices}")


class StreamSegmentConflictError(StreamResumeError):
    """Raised when a retried segment reuses an id/index with different content."""

    def __init__(self, batch_id: str, segment_key: str, detail: str) -> None:
        self.batch_id = batch_id
        self.segment_key = segment_key
        super().__init__(f"stream segment conflict for {segment_key} in {batch_id}: {detail}")


@dataclass(frozen=True, slots=True)
class StreamResumeConfig:
    """Tunables for segment assembly, completion detection, and early alarms."""

    #: Nominal sample capacity of a full segment; enables short-tail heuristic.
    segment_capacity: int | None = None
    #: Settle (commit + authoritative alarm update) as soon as completion is detected.
    auto_finalize_on_complete: bool = True
    #: Evaluate a provisional under-cure alarm while the stream is still incomplete.
    auto_early_alarm: bool = True
    #: Evaluate an early alarm only every N ingested segments (1 = every segment).
    alarm_eval_stride: int = 1
    #: Ignore duplicate sample ids inside the union of segments.
    dedupe_samples: bool = True


@dataclass(frozen=True, slots=True)
class StreamSegment:
    """One resumable upload segment belonging to a whole-mold telemetry stream."""

    segment_id: str
    batch_id: str
    segment_index: int
    samples: tuple[CuringProbeSample, ...] = ()
    #: Total number of segments in the stream when the manifest is known.
    total_segments: int | None = None
    #: Marks the final (tail) segment explicitly.
    is_tail: bool = False
    #: Retry attempt counter reported by the ingress; idempotency is content based.
    attempt: int = 1
    #: Optional caller-provided content digest; computed deterministically if absent.
    segment_digest: str | None = None

    def non_padding_samples(self) -> tuple[CuringProbeSample, ...]:
        return tuple(s for s in self.samples if not s.is_padding)

    def content_digest(self) -> str:
        """Stable digest over segment identity and canonical sample keys."""
        if self.segment_digest is not None:
            return self.segment_digest
        import hashlib
        import json

        payload = {
            "segment_id": self.segment_id,
            "batch_id": self.batch_id,
            "segment_index": self.segment_index,
            "total_segments": self.total_segments,
            "is_tail": self.is_tail,
            "keys": [list(s.canonical_key()) for s in self.non_padding_samples()],
        }
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:24]


@dataclass(frozen=True, slots=True)
class CompletionStatus:
    """Coverage and completion verdict for a stream session."""

    complete: bool
    reason: str | None
    received_indices: tuple[int, ...]
    missing_indices: tuple[int, ...]
    expected_total: int | None
    tail_index: int | None
    received_sample_count: int
    coverage_ratio: float


@dataclass(frozen=True, slots=True)
class StreamSegmentReceipt:
    """Idempotent outcome of submitting one segment."""

    segment_id: str
    batch_id: str
    segment_index: int
    outcome: str
    #: True only when this call actually merged the segment content once.
    retry_effective: bool
    merged_sample_count: int
    duplicate_sample_count: int
    future_rejected_count: int
    expired_rejected_count: int
    padding_ignored_count: int
    segment_count: int
    completion: CompletionStatus
    session_status: str
    alarm: "StreamAlarm | None" = None


@dataclass(frozen=True, slots=True)
class StreamAlarm:
    """An under-cure alarm record whose lifecycle updates as stream data completes."""

    alarm_id: str
    batch_id: str
    sequence: int
    kind: str
    level: str
    status: str
    cure_eq: float
    threshold: float
    coverage_ratio: float
    valid_count: int
    segment_count: int
    message: str


@dataclass(frozen=True, slots=True)
class StreamSubmissionOutcome:
    """Result of ``StreamResumeManager.submit_segment``."""

    receipt: StreamSegmentReceipt
    alarm: StreamAlarm | None = None
    final_result: "StreamFinalResult | None" = None


@dataclass(frozen=True, slots=True)
class StreamFinalResult:
    """Authoritative whole-mold cure settlement assembled from the resumed stream."""

    batch_id: str
    press_id: str
    session_status: str
    commit_status: str
    revision: int
    verdict: str
    accepted: bool
    cure_eq: float
    batch_cure_eq: float
    parity_delta: float
    valid_count: int
    assembled_sample_count: int
    rejected_count: int
    future_rejected_count: int
    expired_rejected_count: int
    duplicate_segment_count: int
    duplicate_sample_count: int
    segment_count: int
    completion_reason: str | None
    missing_segment_indices: tuple[int, ...]
    reduction_digest: str
    checkpoint_id: str
    alarms: tuple[StreamAlarm, ...]
    latest_alarm: StreamAlarm | None
    record: Any = None

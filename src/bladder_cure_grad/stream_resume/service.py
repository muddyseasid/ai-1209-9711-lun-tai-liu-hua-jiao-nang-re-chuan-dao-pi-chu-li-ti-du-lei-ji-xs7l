"""Break-stream resumption service: segment assembly, once-only retries, completion, and alarm updates.

The numerical core is reused verbatim from :class:`CureAuditCoordinator`, so a
stream assembled from out-of-order segments and a short tail yields the exact
same whole-mold cure degree and reduction digest as a single one-shot report.
"""

from __future__ import annotations

import random
import threading
from dataclasses import asdict, replace
from typing import Any, Iterable

from bladder_cure_grad.cure_audit_trail.service import CureAuditCoordinator
from bladder_cure_grad.press_cycle_in.contracts import (
    CuringProbeSample,
    CycleWindowConfig,
    WindowRejectRecord,
)
from bladder_cure_grad.press_cycle_in.service import PressCycleIngestor
from bladder_cure_grad.vulcan_ledger_wal.service import VulcanLedgerStore

from .contracts import (
    ALARM_CLEARED,
    ALARM_CONFIRMED,
    ALARM_LEVEL_CRITICAL,
    ALARM_LEVEL_WARNING,
    ALARM_PROVISIONAL,
    ALARM_STATUS_ACTIVE,
    ALARM_STATUS_CLEARED,
    ALARM_STATUS_CONFIRMED,
    COMPLETION_EXPLICIT,
    COMPLETION_MANIFEST,
    COMPLETION_SHORT_TAIL,
    OUTCOME_APPLIED,
    OUTCOME_DUPLICATE,
    SESSION_COMPLETE,
    SESSION_OPEN,
    SESSION_SETTLED,
    SESSION_VOIDED,
    CompletionStatus,
    StreamAlarm,
    StreamFinalResult,
    StreamIncompleteError,
    StreamResumeConfig,
    StreamSegment,
    StreamSegmentConflictError,
    StreamSegmentReceipt,
    StreamSessionVoidedError,
    StreamSubmissionOutcome,
)


def build_segments(
    samples: Iterable[CuringProbeSample],
    segment_size: int,
    *,
    batch_id: str = "stream-mold",
    segment_id_prefix: str = "seg",
    total_segments: int | None = None,
    tail_flag: bool = True,
    declare_manifest: bool = True,
) -> list[StreamSegment]:
    """Split a complete whole-mold sample list into fixed-size upload segments.

    The final segment is marked as the tail (and is naturally shorter when the
    sample count is not a multiple of ``segment_size``). When
    ``declare_manifest`` is False no ``total_segments`` is attached, so the
    session must detect completion from the short/explicit tail.
    """
    if segment_size <= 0:
        raise ValueError("segment_size must be > 0")
    all_samples = list(samples)
    chunks = [all_samples[i : i + segment_size] for i in range(0, len(all_samples), segment_size)]
    declared_total = total_segments if total_segments is not None else len(chunks)
    segments: list[StreamSegment] = []
    for idx, chunk in enumerate(chunks):
        is_last = idx == len(chunks) - 1
        segments.append(
            StreamSegment(
                segment_id=f"{segment_id_prefix}-{idx:03d}",
                batch_id=batch_id,
                segment_index=idx,
                samples=tuple(chunk),
                total_segments=declared_total if declare_manifest else None,
                is_tail=(tail_flag and is_last),
            )
        )
    return segments


def shuffle_segments(segments: Iterable[StreamSegment], seed: int = 7) -> list[StreamSegment]:
    """Return segments in a deterministic out-of-order delivery sequence."""
    ordered = list(segments)
    random.Random(seed).shuffle(ordered)
    return ordered


class StreamResumeSession:
    """Per-whole-mold state machine that assembles deduplicated segments."""

    def __init__(
        self,
        *,
        batch_id: str,
        press_id: str,
        window_start_ms: int,
        window_end_ms: int,
        config: StreamResumeConfig | None = None,
        expected_total_segments: int | None = None,
        policy_version: str | None = None,
        window_allow_late_ms: int = 15000,
    ) -> None:
        self.batch_id = batch_id
        self.press_id = press_id
        self.window_start_ms = window_start_ms
        self.window_end_ms = window_end_ms
        self.window_allow_late_ms = window_allow_late_ms
        self.config = config or StreamResumeConfig()
        self.expected_total_segments = expected_total_segments
        self.policy_version = policy_version

        self._lock = threading.RLock()
        #: segment_id -> canonical stored segment (retries alias the original object)
        self._segments_by_id: dict[str, StreamSegment] = {}
        #: segment_index -> segment_id of the unique segment occupying that index
        self._index_to_id: dict[int, str] = {}
        #: sample_id -> gate-passed sample (union, first copy wins)
        self._samples: dict[str, CuringProbeSample] = {}
        self._rejected: list[WindowRejectRecord] = []
        self._alarms: list[StreamAlarm] = []
        self._alarm_seq = 0
        #: Current alarm state machine position: none/provisional/cleared/confirmed.
        self._alarm_state = "none"
        self._duplicate_segment_count = 0
        self._duplicate_sample_count = 0
        self._padding_ignored = 0
        self._status = SESSION_OPEN
        self._void_reason: str | None = None
        self._completion_reason: str | None = None
        self._final: StreamFinalResult | None = None
        self._alarm_eval_calls = 0

    # -- basic state -------------------------------------------------------

    @property
    def status(self) -> str:
        return self._status

    @property
    def void_reason(self) -> str | None:
        return self._void_reason

    @property
    def completion_reason(self) -> str | None:
        return self._completion_reason

    @property
    def duplicate_segment_count(self) -> int:
        return self._duplicate_segment_count

    @property
    def duplicate_sample_count(self) -> int:
        return self._duplicate_sample_count

    @property
    def rejected_records(self) -> tuple[WindowRejectRecord, ...]:
        return tuple(self._rejected)

    @property
    def alarms(self) -> tuple[StreamAlarm, ...]:
        return tuple(self._alarms)

    @property
    def latest_alarm(self) -> StreamAlarm | None:
        return self._alarms[-1] if self._alarms else None

    @property
    def final_result(self) -> StreamFinalResult | None:
        return self._final

    def segment_count(self) -> int:
        return len(self._index_to_id)

    def assembled_samples(self) -> tuple[CuringProbeSample, ...]:
        """Canonically ordered union of all gate-passed samples."""
        with self._lock:
            return tuple(sorted(self._samples.values(), key=lambda s: s.canonical_key()))

    def snapshot(self) -> dict[str, Any]:
        comp = self.completion()
        with self._lock:
            return {
                "batch_id": self.batch_id,
                "press_id": self.press_id,
                "status": self._status,
                "void_reason": self._void_reason,
                "window_start_ms": self.window_start_ms,
                "window_end_ms": self.window_end_ms,
                "policy_version": self.policy_version,
                "expected_total_segments": self.expected_total_segments,
                "segment_count": self.segment_count(),
                "received_indices": list(comp.received_indices),
                "missing_indices": list(comp.missing_indices),
                "tail_index": comp.tail_index,
                "complete": comp.complete,
                "completion_reason": comp.reason,
                "assembled_sample_count": len(self._samples),
                "future_rejected_count": sum(1 for r in self._rejected if r.reason == "future_window_leak"),
                "expired_rejected_count": sum(1 for r in self._rejected if r.reason == "expired_late_sample"),
                "duplicate_segment_count": self._duplicate_segment_count,
                "duplicate_sample_count": self._duplicate_sample_count,
                "padding_ignored_count": self._padding_ignored,
                "alarms": [asdict(a) for a in self._alarms],
                "final_result": asdict(self._final) if self._final is not None else None,
            }

    # -- completion --------------------------------------------------------

    def _segment_is_short_tail(self, segment: StreamSegment) -> bool:
        capacity = self.config.segment_capacity
        if capacity is None or capacity <= 0:
            return False
        return len(segment.non_padding_samples()) < capacity

    def _tail_index(self) -> int | None:
        tail_idx: int | None = None
        for idx, seg_id in self._index_to_id.items():
            seg = self._segments_by_id.get(seg_id)
            if seg is None:
                continue
            if seg.is_tail or self._segment_is_short_tail(seg):
                if tail_idx is None or idx > tail_idx:
                    tail_idx = idx
        return tail_idx

    def completion(self) -> CompletionStatus:
        """Compute coverage using the manifest rule or the short-tail rule."""
        with self._lock:
            indices = tuple(sorted(self._index_to_id))
            received = set(indices)
            sample_count = len(self._samples)
            expected = self.expected_total_segments
            tail_idx = self._tail_index()

            if expected is not None:
                missing = tuple(i for i in range(expected) if i not in received)
                complete = not missing and all(i >= 0 for i in indices)
                coverage = (len([i for i in range(expected) if i in received]) / expected) if expected > 0 else 1.0
                return CompletionStatus(
                    complete=complete,
                    reason=COMPLETION_MANIFEST if complete else None,
                    received_indices=indices,
                    missing_indices=missing,
                    expected_total=expected,
                    tail_index=tail_idx,
                    received_sample_count=sample_count,
                    coverage_ratio=round(min(1.0, coverage), 6),
                )

            if tail_idx is not None:
                missing = tuple(i for i in range(tail_idx + 1) if i not in received)
                complete = not missing
                coverage = (tail_idx + 1 - len(missing)) / (tail_idx + 1)
                return CompletionStatus(
                    complete=complete,
                    reason=COMPLETION_SHORT_TAIL if complete else None,
                    received_indices=indices,
                    missing_indices=missing,
                    expected_total=None,
                    tail_index=tail_idx,
                    received_sample_count=sample_count,
                    coverage_ratio=round(min(1.0, coverage), 6),
                )

            return CompletionStatus(
                complete=False, reason=None, received_indices=indices, missing_indices=(),
                expected_total=None, tail_index=None, received_sample_count=sample_count,
                coverage_ratio=0.0,
            )

    def mark_explicit_complete(self, reason: str = COMPLETION_EXPLICIT) -> CompletionStatus:
        """Force-completion for operators/replay that know the stream ended."""
        with self._lock:
            self._completion_reason = reason
            if self._status == SESSION_OPEN:
                self._status = SESSION_COMPLETE
            return self.completion()

    # -- ingestion and idempotent retry ------------------------------------

    def _gate_segment(self, segment: StreamSegment) -> tuple[list[CuringProbeSample], list[WindowRejectRecord], int]:
        win_cfg = CycleWindowConfig(
            window_start_ms=self.window_start_ms,
            window_end_ms=self.window_end_ms,
            allow_late_ms=self.window_allow_late_ms,
            micro_batch_size=max(1, len(segment.samples) or 1),
            pad_to_multiple=False,
        )
        plan = PressCycleIngestor(win_cfg).ingest_batch(
            batch_id=self.batch_id,
            press_id=self.press_id,
            policy_version=self.policy_version or "active",
            raw_samples=list(segment.samples),
        )
        padding_ignored = sum(1 for s in segment.samples if s.is_padding)
        return list(plan.valid_samples), list(plan.rejected), padding_ignored

    def _receipt(
        self,
        segment: StreamSegment,
        outcome: str,
        *,
        retry_effective: bool,
        merged: int,
        dup_samples: int,
        future_rejected: int,
        expired_rejected: int,
        padding_ignored: int,
        alarm: StreamAlarm | None = None,
    ) -> StreamSegmentReceipt:
        return StreamSegmentReceipt(
            segment_id=segment.segment_id,
            batch_id=self.batch_id,
            segment_index=segment.segment_index,
            outcome=outcome,
            retry_effective=retry_effective,
            merged_sample_count=merged,
            duplicate_sample_count=dup_samples,
            future_rejected_count=future_rejected,
            expired_rejected_count=expired_rejected,
            padding_ignored_count=padding_ignored,
            segment_count=self.segment_count(),
            completion=self.completion(),
            session_status=self._status,
            alarm=alarm,
        )

    def ingest_segment(self, segment: StreamSegment) -> StreamSegmentReceipt:
        """Merge a segment once; repeated identical retries are deduplicated."""
        with self._lock:
            if segment.batch_id != self.batch_id:
                raise ValueError(
                    f"segment batch {segment.batch_id!r} does not match session {self.batch_id!r}"
                )
            if self._status == SESSION_VOIDED:
                raise StreamSessionVoidedError(self.batch_id, self._void_reason or "policy_rollback")
            if self._status == SESSION_SETTLED:
                known = self._segments_by_id.get(segment.segment_id)
                if known is not None and known.content_digest() == segment.content_digest():
                    self._duplicate_segment_count += 1
                    return self._receipt(
                        segment, OUTCOME_DUPLICATE, retry_effective=False, merged=0,
                        dup_samples=len(segment.non_padding_samples()), future_rejected=0,
                        expired_rejected=0, padding_ignored=sum(1 for s in segment.samples if s.is_padding),
                    )
                raise StreamSessionSettledError(self.batch_id)

            digest = segment.content_digest()

            # Same segment_id retry: content must match and must not re-merge.
            existing = self._segments_by_id.get(segment.segment_id)
            if existing is not None:
                if existing.content_digest() != digest:
                    raise StreamSegmentConflictError(
                        self.batch_id, segment.segment_id, "same segment_id with different payload digest"
                    )
                self._duplicate_segment_count += 1
                return self._receipt(
                    segment, OUTCOME_DUPLICATE, retry_effective=False, merged=0,
                    dup_samples=len(segment.non_padding_samples()), future_rejected=0,
                    expired_rejected=0, padding_ignored=sum(1 for s in segment.samples if s.is_padding),
                )

            # Same index retransmission under a fresh id: idempotent by position+content.
            indexed_id = self._index_to_id.get(segment.segment_index)
            if indexed_id is not None:
                old = self._segments_by_id.get(indexed_id)
                if old is not None and old.content_digest() == digest:
                    self._duplicate_segment_count += 1
                    self._segments_by_id[segment.segment_id] = old
                    return self._receipt(
                        segment, OUTCOME_DUPLICATE, retry_effective=False, merged=0,
                        dup_samples=len(segment.non_padding_samples()), future_rejected=0,
                        expired_rejected=0, padding_ignored=sum(1 for s in segment.samples if s.is_padding),
                    )
                raise StreamSegmentConflictError(
                    self.batch_id, f"index:{segment.segment_index}", "same segment_index with different payload digest"
                )

            # Adopt manifest total announced by the first segment that carries one.
            if self.expected_total_segments is None and segment.total_segments is not None:
                self.expected_total_segments = segment.total_segments

            gated, rejected, padding_ignored = self._gate_segment(segment)
            future_cnt = sum(1 for r in rejected if r.reason == "future_window_leak")
            expired_cnt = sum(1 for r in rejected if r.reason == "expired_late_sample")

            merged = 0
            dup_samples = 0
            for sample in gated:
                if self.config.dedupe_samples and sample.sample_id in self._samples:
                    dup_samples += 1
                    self._duplicate_sample_count += 1
                    continue
                self._samples[sample.sample_id] = sample
                merged += 1

            self._rejected.extend(rejected)
            self._padding_ignored += padding_ignored
            self._segments_by_id[segment.segment_id] = segment
            self._index_to_id[segment.segment_index] = segment.segment_id

            comp = self.completion()
            if comp.complete:
                self._status = SESSION_COMPLETE
                self._completion_reason = comp.reason

            return self._receipt(
                segment, OUTCOME_APPLIED, retry_effective=True, merged=merged,
                dup_samples=dup_samples, future_rejected=future_cnt, expired_rejected=expired_cnt,
                padding_ignored=padding_ignored,
            )

    # -- alarm bookkeeping -------------------------------------------------

    def _append_alarm(
        self, *, kind: str, level: str, status: str, cure_eq: float, threshold: float,
        coverage_ratio: float, valid_count: int, message: str,
    ) -> StreamAlarm:
        with self._lock:
            self._alarm_seq += 1
            alarm = StreamAlarm(
                alarm_id=f"alarm-{self.batch_id}-{self._alarm_seq:04d}",
                batch_id=self.batch_id, sequence=self._alarm_seq, kind=kind, level=level,
                status=status, cure_eq=round(float(cure_eq), 10), threshold=float(threshold),
                coverage_ratio=float(coverage_ratio), valid_count=int(valid_count),
                segment_count=self.segment_count(), message=message,
            )
            self._alarms.append(alarm)
            return alarm

    def active_provisional_alarm(self) -> StreamAlarm | None:
        if self._alarm_state != "provisional":
            return None
        for alarm in reversed(self._alarms):
            if alarm.kind == ALARM_PROVISIONAL:
                return alarm
        return None

    def transition_provisional(
        self, *, under_cure: bool, cure_eq: float, threshold: float,
        coverage_ratio: float, valid_count: int, evaluation_complete: bool,
    ) -> StreamAlarm | None:
        """Advance the alarm lifecycle on evaluation edges.

        Events are immutable records; the small state machine guarantees the
        early warning is emitted once, updated/cleared as data arrives, and
        finally confirmed or cleared by the authoritative whole-mold verdict.
        """
        if not evaluation_complete:
            if under_cure and self._alarm_state != "provisional":
                self._alarm_state = "provisional"
                return self._append_alarm(
                    kind=ALARM_PROVISIONAL, level=ALARM_LEVEL_WARNING, status=ALARM_STATUS_ACTIVE,
                    cure_eq=cure_eq, threshold=threshold, coverage_ratio=coverage_ratio,
                    valid_count=valid_count,
                    message=f"provisional under-cure on incomplete stream: cure_eq={cure_eq:.4f} < {threshold:.4f}; early stop advised",
                )
            if not under_cure and self._alarm_state == "provisional":
                self._alarm_state = "cleared"
                return self._append_alarm(
                    kind=ALARM_CLEARED, level=ALARM_LEVEL_WARNING, status=ALARM_STATUS_CLEARED,
                    cure_eq=cure_eq, threshold=threshold, coverage_ratio=coverage_ratio,
                    valid_count=valid_count,
                    message=f"partial readings recovered above threshold: cure_eq={cure_eq:.4f} >= {threshold:.4f}",
                )
            return None

        # Authoritative final transition driven by the committed whole-mold verdict.
        if under_cure:
            self._alarm_state = "confirmed"
            return self._append_alarm(
                kind=ALARM_CONFIRMED, level=ALARM_LEVEL_CRITICAL, status=ALARM_STATUS_CONFIRMED,
                cure_eq=cure_eq, threshold=threshold, coverage_ratio=1.0, valid_count=valid_count,
                message=f"final whole-mold under-cure confirmed: cure_eq={cure_eq:.4f} < {threshold:.4f}; tire intercepted",
            )
        if self._alarm_state in ("provisional", "cleared"):
            self._alarm_state = "cleared"
            return self._append_alarm(
                kind=ALARM_CLEARED, level=ALARM_LEVEL_WARNING, status=ALARM_STATUS_CLEARED,
                cure_eq=cure_eq, threshold=threshold, coverage_ratio=1.0, valid_count=valid_count,
                message=f"complete stream verifies qualified mold: cure_eq={cure_eq:.4f} >= {threshold:.4f}; early alarm updated to cleared",
            )
        return None

    # -- lifecycle ---------------------------------------------------------

    def void(self, reason: str = "policy_rollback") -> None:
        with self._lock:
            if self._status == SESSION_SETTLED:
                return
            self._status = SESSION_VOIDED
            self._void_reason = reason

    def mark_settled(self, result: StreamFinalResult) -> None:
        with self._lock:
            self._status = SESSION_SETTLED
            self._final = result


class StreamResumeManager:
    """Registry and orchestrator for resumable whole-mold streams."""

    def __init__(
        self,
        coordinator: Any | None = None,
        *,
        ledger: VulcanLedgerStore | None = None,
        config: StreamResumeConfig | None = None,
    ) -> None:
        self._config = config or StreamResumeConfig()
        self._owns_coordinator = False
        if coordinator is None:
            self._ledger = ledger or VulcanLedgerStore(":memory:")
            coordinator = CureAuditCoordinator(self._ledger)
            self._owns_coordinator = True
        elif ledger is not None:
            self._ledger = ledger
        else:
            self._ledger = getattr(coordinator, "ledger", None)
        self._coordinator = coordinator
        self._sessions: dict[str, StreamResumeSession] = {}
        self._lock = threading.RLock()
        coordinator.add_rollback_listener(self._on_coordinator_rollback)

    @property
    def coordinator(self) -> Any:
        return self._coordinator

    @property
    def config(self) -> StreamResumeConfig:
        return self._config

    def close(self) -> None:
        if self._owns_coordinator and self._ledger is not None:
            self._ledger.close()

    def _on_coordinator_rollback(self, target_version: str, result: dict) -> None:
        self.void_open(reason=f"policy_rollback:{target_version}")

    # -- sessions ----------------------------------------------------------

    def open_session(
        self,
        *,
        batch_id: str,
        press_id: str = "press-01",
        window_start_ms: int,
        window_end_ms: int,
        expected_total_segments: int | None = None,
        segment_capacity: int | None = None,
        policy_version: str | None = None,
        window_allow_late_ms: int = 15000,
        config: StreamResumeConfig | None = None,
    ) -> StreamResumeSession:
        with self._lock:
            existing = self._sessions.get(batch_id)
            if existing is not None:
                return existing
            cfg = config or self._config
            if segment_capacity is not None:
                cfg = replace(cfg, segment_capacity=segment_capacity)
            session = StreamResumeSession(
                batch_id=batch_id, press_id=press_id,
                window_start_ms=window_start_ms, window_end_ms=window_end_ms,
                config=cfg, expected_total_segments=expected_total_segments,
                policy_version=policy_version, window_allow_late_ms=window_allow_late_ms,
            )
            self._sessions[batch_id] = session
            return session

    def get_session(self, batch_id: str) -> StreamResumeSession:
        with self._lock:
            session = self._sessions.get(batch_id)
        if session is None:
            raise KeyError(f"unknown stream session: {batch_id}")
        return session

    def list_sessions(self) -> tuple[dict[str, Any], ...]:
        with self._lock:
            sessions = list(self._sessions.values())
        return tuple(s.snapshot() for s in sessions)

    def alarms(self, batch_id: str) -> tuple[StreamAlarm, ...]:
        return self.get_session(batch_id).alarms

    def void_session(self, batch_id: str, reason: str = "operator_void") -> bool:
        session = self.get_session(batch_id)
        if session.status == SESSION_SETTLED:
            return False
        session.void(reason)
        return True

    def void_open(self, reason: str = "policy_rollback") -> list[str]:
        with self._lock:
            targets = [
                sid for sid, session in self._sessions.items()
                if session.status in (SESSION_OPEN, SESSION_COMPLETE)
            ]
        for sid in targets:
            self._sessions[sid].void(reason)
        return targets

    # -- segment submission ------------------------------------------------

    def submit_segment(
        self,
        segment: StreamSegment,
        *,
        window_start_ms: int | None = None,
        window_end_ms: int | None = None,
        press_id: str | None = None,
        expected_total_segments: int | None = None,
        segment_capacity: int | None = None,
        auto_finalize: bool | None = None,
        auto_alarm: bool | None = None,
    ) -> StreamSubmissionOutcome:
        """Submit a segment, applying retry dedup, then evaluate alarms/finalize."""
        with self._lock:
            session = self._sessions.get(segment.batch_id)
            if session is None:
                if window_start_ms is None or window_end_ms is None:
                    raise ValueError(
                        f"cannot auto-open stream {segment.batch_id}: window_start_ms/window_end_ms required"
                    )
                session = self.open_session(
                    batch_id=segment.batch_id,
                    press_id=press_id or "press-01",
                    window_start_ms=window_start_ms, window_end_ms=window_end_ms,
                    expected_total_segments=expected_total_segments,
                    segment_capacity=segment_capacity,
                )

        receipt = session.ingest_segment(segment)

        cfg = session.config
        do_auto_finalize = cfg.auto_finalize_on_complete if auto_finalize is None else auto_finalize
        do_auto_alarm = cfg.auto_early_alarm if auto_alarm is None else auto_alarm

        alarm = receipt.alarm
        final_result: StreamFinalResult | None = None

        if receipt.completion.complete and session.status == SESSION_COMPLETE and do_auto_finalize:
            final_result = self.finalize(segment.batch_id)
            alarm = final_result.latest_alarm
            receipt = replace(receipt, session_status=session.status)
            return StreamSubmissionOutcome(receipt=receipt, alarm=alarm, final_result=final_result)

        if do_auto_alarm and session.status in (SESSION_OPEN, SESSION_COMPLETE):
            session._alarm_eval_calls += 1
            stride = max(1, cfg.alarm_eval_stride)
            if session._alarm_eval_calls == 1 or session._alarm_eval_calls % stride == 0:
                alarm = self.evaluate_alarm(segment.batch_id)
        receipt = replace(receipt, alarm=alarm, session_status=session.status)
        return StreamSubmissionOutcome(receipt=receipt, alarm=alarm, final_result=None)

    # -- alarm evaluation ---------------------------------------------------

    def _evaluate(self, session: StreamResumeSession):
        samples = session.assembled_samples()
        ev = self._coordinator.evaluate_batch(
            batch_id=session.batch_id,
            press_id=session.press_id,
            samples=samples,
            window_start_ms=session.window_start_ms,
            window_end_ms=session.window_end_ms,
            policy_version=session.policy_version,
        )
        return ev, samples

    def evaluate_alarm(self, batch_id: str) -> StreamAlarm | None:
        """Run the current assembled set through the pipeline and update alarm state."""
        session = self.get_session(batch_id)
        if session.status == SESSION_VOIDED:
            raise StreamSessionVoidedError(batch_id, session.void_reason or "voided")
        if session.status == SESSION_SETTLED:
            return session.latest_alarm
        ev, _ = self._evaluate(session)
        decision = ev.decision
        policy = ev.active_policy
        if ev.masked.valid_count == 0:
            return session.latest_alarm

        comp = session.completion()
        under_cure = decision.verdict == "undercure_blocked" or decision.effective_cure_eq < policy.undercure_min_eq
        return session.transition_provisional(
            under_cure=under_cure,
            cure_eq=decision.effective_cure_eq,
            threshold=policy.undercure_min_eq,
            coverage_ratio=comp.coverage_ratio,
            valid_count=ev.masked.valid_count,
            evaluation_complete=comp.complete,
        )

    # -- final settlement ---------------------------------------------------

    def finalize(
        self,
        batch_id: str,
        *,
        expected_revision: int | None = None,
        force: bool = False,
    ) -> StreamFinalResult:
        """Assemble the complete stream and commit the whole-mold cure exactly once."""
        session = self.get_session(batch_id)
        with session._lock:
            if session.status == SESSION_SETTLED and session._final is not None:
                return session._final
            if session.status == SESSION_VOIDED:
                raise StreamSessionVoidedError(batch_id, session.void_reason or "policy_rollback")

            comp = session.completion()
            if not comp.complete:
                if not force:
                    raise StreamIncompleteError(batch_id, comp.missing_indices)
                comp = session.mark_explicit_complete()

            samples = session.assembled_samples()
            rec = self._coordinator.process_and_commit(
                batch_id=batch_id,
                press_id=session.press_id,
                samples=samples,
                window_start_ms=session.window_start_ms,
                window_end_ms=session.window_end_ms,
                expected_revision=expected_revision,
                policy_version=session.policy_version,
            )

            policy = self._coordinator.ledger.active_policy()
            under_cure = (not rec.accepted) and rec.verdict == "undercure_blocked"
            session.transition_provisional(
                under_cure=under_cure,
                cure_eq=rec.post_cure_eq,
                threshold=policy.undercure_min_eq,
                coverage_ratio=1.0,
                valid_count=rec.valid_count,
                evaluation_complete=True,
            )

            future_cnt = sum(1 for r in session.rejected_records if r.reason == "future_window_leak")
            expired_cnt = sum(1 for r in session.rejected_records if r.reason == "expired_late_sample")
            result = StreamFinalResult(
                batch_id=batch_id,
                press_id=session.press_id,
                session_status=SESSION_SETTLED,
                commit_status=rec.commit_status,
                revision=rec.revision,
                verdict=rec.verdict,
                accepted=rec.accepted,
                cure_eq=rec.post_cure_eq,
                batch_cure_eq=rec.pre_cure_eq,
                parity_delta=rec.parity_delta,
                valid_count=rec.valid_count,
                assembled_sample_count=len(samples),
                rejected_count=len(session.rejected_records),
                future_rejected_count=future_cnt,
                expired_rejected_count=expired_cnt,
                duplicate_segment_count=session.duplicate_segment_count,
                duplicate_sample_count=session.duplicate_sample_count,
                segment_count=session.segment_count(),
                completion_reason=comp.reason,
                missing_segment_indices=comp.missing_indices,
                reduction_digest=rec.reduction_digest,
                checkpoint_id=rec.checkpoint_id,
                alarms=session.alarms,
                latest_alarm=session.latest_alarm,
                record=rec,
            )
            session.mark_settled(result)
            return result


class StreamResumeReplayRunner:
    """Deterministic end-to-end fault replay for断流续传 guarantees."""

    def run(self) -> list[dict[str, Any]]:
        from bladder_cure_grad.cavity_fuzz_bench.service import CavityFuzzBenchRunner

        cases: list[dict[str, Any]] = []
        base_ts = 1_700_000_000_000
        runner = CavityFuzzBenchRunner()

        ledger = VulcanLedgerStore(":memory:")
        coordinator = CureAuditCoordinator(ledger)
        manager = StreamResumeManager(coordinator)
        try:
            nominal = runner.generate_synthetic_samples(40, seed=11, base_ts_ms=base_ts)

            # 1) Out-of-order complete delivery + retry + future reading -> parity with one-shot.
            one_shot = manager.coordinator.process_and_commit(
                batch_id="replay-oneshot", press_id="press-replay", samples=nominal,
                window_start_ms=base_ts, window_end_ms=base_ts + 50000,
            )
            segments = build_segments(nominal, 7, batch_id="replay-shuffled")
            segments = shuffle_segments(segments, seed=3)
            # Inject a ahead-of-window reading into the first delivered segment copy.
            future = CuringProbeSample(
                "replay-future", "cav-A", "steam", base_ts + 999_999, 170.0, 2.0, 42.0, 0.92, 10.5
            )
            segments[0] = replace(segments[0], samples=segments[0].samples + (future,))
            outcome = None
            for seg in segments:
                outcome = manager.submit_segment(
                    seg, window_start_ms=base_ts, window_end_ms=base_ts + 50000, press_id="press-replay"
                )
            # Retry the very first segment twice; it must apply once.
            retry_seg = segments[0]
            r1 = manager.submit_segment(
                retry_seg, window_start_ms=base_ts, window_end_ms=base_ts + 50000, press_id="press-replay"
            )
            r2 = manager.submit_segment(
                retry_seg, window_start_ms=base_ts, window_end_ms=base_ts + 50000, press_id="press-replay"
            )
            final = outcome.final_result if outcome is not None else None
            shuffled_session = manager.get_session("replay-shuffled")
            shuffled_rows = [
                b for b in manager.coordinator.ledger.list_batches(limit=200)
                if b.batch_id == "replay-shuffled"
            ]
            # A second explicit finalize must return the cached settlement and never re-commit.
            final_retry = manager.finalize("replay-shuffled")
            revision_after = manager.coordinator.ledger.current_revision()
            parity_ok = (
                final is not None
                and final.commit_status == "committed"
                and final.reduction_digest == one_shot.reduction_digest
                and abs(final.cure_eq - one_shot.post_cure_eq) <= 1e-10
                and final.future_rejected_count >= 1
                and r1.receipt.outcome == OUTCOME_DUPLICATE
                and r2.receipt.outcome == OUTCOME_DUPLICATE
                and shuffled_session.duplicate_segment_count >= 2
                and len(shuffled_rows) == 1
                and shuffled_rows[0].status == "committed"
                and final_retry.revision == final.revision
                and manager.coordinator.ledger.current_revision() == revision_after
            )
            cases.append({
                "case_name": "shuffled_complete_parity_retry_once",
                "passed": bool(parity_ok),
                "detail": (
                    f"digest_match={final.reduction_digest == one_shot.reduction_digest if final else False}, "
                    f"cure_diff={abs(final.cure_eq - one_shot.post_cure_eq):.2e}, "
                    f"future_rejected={final.future_rejected_count if final else 0}, "
                    f"dup_segments={shuffled_session.duplicate_segment_count}, "
                    f"commit_rows={len(shuffled_rows)}, rev={final.revision if final else None}"
                ),
            })

            # 2) Short tail without manifest completes and matches one-shot.
            tail_samples = runner.generate_synthetic_samples(25, seed=23, base_ts_ms=base_ts)
            tail_ref = manager.coordinator.process_and_commit(
                batch_id="replay-tail-ref", press_id="press-replay", samples=tail_samples,
                window_start_ms=base_ts, window_end_ms=base_ts + 50000,
            )
            tail_segments = build_segments(
                tail_samples, 8, batch_id="replay-short-tail", tail_flag=True, declare_manifest=False
            )
            tail_order = shuffle_segments(tail_segments, seed=5)
            tail_outcome = None
            for seg in tail_order:
                tail_outcome = manager.submit_segment(
                    seg, window_start_ms=base_ts, window_end_ms=base_ts + 50000,
                    press_id="press-replay", segment_capacity=8,
                )
            tail_final = tail_outcome.final_result if tail_outcome else None
            tail_ok = (
                tail_final is not None
                and tail_final.completion_reason == COMPLETION_SHORT_TAIL
                and tail_final.reduction_digest == tail_ref.reduction_digest
                and abs(tail_final.cure_eq - tail_ref.post_cure_eq) <= 1e-10
            )
            cases.append({
                "case_name": "short_tail_completion_parity",
                "passed": bool(tail_ok),
                "detail": (
                    f"reason={tail_final.completion_reason if tail_final else None}, "
                    f"segments={len(tail_segments)}, last_len={len(tail_segments[-1].samples)}, "
                    f"cure_diff={abs(tail_final.cure_eq - tail_ref.post_cure_eq):.2e}" if tail_final else "missing final"
                ),
            })

            # 3) Early provisional alarm on cold prefix, cleared after full qualified mold.
            cold_prefix = [
                CuringProbeSample(
                    f"early-cold-{i}", f"cav-{i % 2}", "steam", base_ts + i * 50,
                    140.0, 1.4, 20.0, 0.9, duration_s=8.0,
                )
                for i in range(4)
            ]
            hot_tail = [
                CuringProbeSample(
                    f"late-hot-{i}", s.cavity_id, s.channel, base_ts + 200 + i * 50,
                    168.0, 2.0, 42.0, 0.92, duration_s=10.5,
                )
                for i, s in enumerate(runner.generate_synthetic_samples(20, seed=5))
            ]
            mixed = cold_prefix + hot_tail
            alarm_segments = build_segments(mixed, 4, batch_id="replay-alarm")
            # Deliver only the cold first segment first.
            first = alarm_segments[0]
            early_out = manager.submit_segment(
                first, window_start_ms=base_ts, window_end_ms=base_ts + 50000, press_id="press-replay"
            )
            early_alarm = early_out.alarm
            for seg in alarm_segments[1:]:
                alarm_out = manager.submit_segment(
                    seg, window_start_ms=base_ts, window_end_ms=base_ts + 50000, press_id="press-replay"
                )
            alarm_final = alarm_out.final_result
            kinds = [a.kind for a in alarm_final.alarms] if alarm_final else []
            alarm_ok = (
                early_alarm is not None
                and early_alarm.kind == ALARM_PROVISIONAL
                and early_alarm.status == ALARM_STATUS_ACTIVE
                and alarm_final is not None
                and alarm_final.accepted
                and ALARM_CLEARED in kinds
                and alarm_final.latest_alarm is not None
                and alarm_final.latest_alarm.kind == ALARM_CLEARED
            )
            cases.append({
                "case_name": "provisional_alarm_updates_to_cleared",
                "passed": bool(alarm_ok),
                "detail": (
                    f"early={early_alarm.kind if early_alarm else None}@{early_alarm.cure_eq if early_alarm else 0:.3f}, "
                    f"final_verdict={alarm_final.verdict if alarm_final else None}, kinds={kinds}"
                ),
            })

            # 4) Rollback voids an unsettled session and prevents settlement.
            void_segments = build_segments(nominal[:16], 4, batch_id="replay-void")
            manager.open_session(
                batch_id="replay-void", press_id="press-replay",
                window_start_ms=base_ts, window_end_ms=base_ts + 50000,
            )
            manager.submit_segment(void_segments[0])
            rb = manager.coordinator.rollback_policy("vulcan-2026.1")
            voided = manager.get_session("replay-void").status == SESSION_VOIDED
            void_blocked = False
            try:
                manager.finalize("replay-void")
            except StreamSessionVoidedError:
                void_blocked = True
            batch_ids = {b.batch_id for b in manager.coordinator.ledger.list_batches(limit=200)}
            void_ok = voided and void_blocked and "replay-void" not in batch_ids
            cases.append({
                "case_name": "rollback_voids_unsettled_stream",
                "passed": bool(void_ok),
                "detail": f"voided={voided}, finalize_blocked={void_blocked}, rollback_rev={rb['revision']}, committed={sorted(batch_ids)}",
            })

            # 5) Gap waits then completes.
            gap_segments = build_segments(nominal[:24], 6, batch_id="replay-gap")
            gap_order = shuffle_segments(gap_segments, seed=9)
            # Deliver all except index 2 first.
            for seg in gap_order:
                if seg.segment_index == 2:
                    continue
                manager.submit_segment(
                    seg, window_start_ms=base_ts, window_end_ms=base_ts + 50000, press_id="press-replay"
                )
            gap_session = manager.get_session("replay-gap")
            gap_comp = gap_session.completion()
            gap_raised = False
            try:
                manager.finalize("replay-gap")
            except StreamIncompleteError as exc:
                gap_raised = (2 in exc.missing_indices)
            gap_final = manager.submit_segment(
                next(s for s in gap_segments if s.segment_index == 2),
                window_start_ms=base_ts, window_end_ms=base_ts + 50000, press_id="press-replay",
            ).final_result
            gap_ok = gap_raised and gap_comp.complete is False and gap_final is not None and gap_final.accepted
            cases.append({
                "case_name": "missing_gap_waits_then_settles",
                "passed": bool(gap_ok),
                "detail": f"missing_before={gap_comp.missing_indices}, final_verdict={gap_final.verdict if gap_final else None}",
            })
        finally:
            manager.close()
            ledger.close()

        return cases


def run_stream_resume_replay() -> list[dict[str, Any]]:
    """Run all deterministic stream-resume replay cases."""
    return StreamResumeReplayRunner().run()

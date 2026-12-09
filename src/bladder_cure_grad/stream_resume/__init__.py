"""Break-stream resumption (断流续传) for whole-mold capsule cure telemetry.

Assembles resumable, possibly out-of-order segments after network recovery,
deduplicates retries (each retry takes effect once), excludes ahead-of-window
readings, detects completion via full manifest or short tail, settles the
whole-mold cure through the canonical pipeline exactly once, and updates
provisional under-cure alarms as data arrives.
"""

from .contracts import (
    ALARM_CLEARED,
    ALARM_CONFIRMED,
    ALARM_PROVISIONAL,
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
    StreamResumeError,
    StreamSegment,
    StreamSegmentConflictError,
    StreamSegmentReceipt,
    StreamSessionSettledError,
    StreamSessionVoidedError,
    StreamSubmissionOutcome,
)
from .service import (
    StreamResumeManager,
    StreamResumeReplayRunner,
    StreamResumeSession,
    build_segments,
    run_stream_resume_replay,
    shuffle_segments,
)

# Descriptive aliases for callers that prefer the "assembler/coordinator" naming.
CureStreamSession = StreamResumeSession
BatchStreamAssembler = StreamResumeSession
StreamAssembler = StreamResumeSession
StreamResumeCoordinator = StreamResumeManager
CureStreamResumeManager = StreamResumeManager
ResumeSegment = StreamSegment
StreamChunk = StreamSegment

__all__ = [
    # constants
    "SESSION_OPEN",
    "SESSION_COMPLETE",
    "SESSION_SETTLED",
    "SESSION_VOIDED",
    "OUTCOME_APPLIED",
    "OUTCOME_DUPLICATE",
    "COMPLETION_MANIFEST",
    "COMPLETION_SHORT_TAIL",
    "COMPLETION_EXPLICIT",
    "ALARM_PROVISIONAL",
    "ALARM_CONFIRMED",
    "ALARM_CLEARED",
    # contracts
    "StreamResumeConfig",
    "StreamSegment",
    "StreamSegmentReceipt",
    "CompletionStatus",
    "StreamAlarm",
    "StreamSubmissionOutcome",
    "StreamFinalResult",
    "StreamResumeError",
    "StreamSessionVoidedError",
    "StreamSessionSettledError",
    "StreamIncompleteError",
    "StreamSegmentConflictError",
    # services
    "StreamResumeSession",
    "StreamResumeManager",
    "StreamResumeReplayRunner",
    "build_segments",
    "shuffle_segments",
    "run_stream_resume_replay",
    # aliases
    "CureStreamSession",
    "BatchStreamAssembler",
    "StreamAssembler",
    "StreamResumeCoordinator",
    "CureStreamResumeManager",
    "ResumeSegment",
    "StreamChunk",
]

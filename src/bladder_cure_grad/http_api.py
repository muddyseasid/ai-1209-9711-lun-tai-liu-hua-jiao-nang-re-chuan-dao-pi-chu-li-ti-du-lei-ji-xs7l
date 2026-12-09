"""Standard-library ThreadingHTTPServer API for bladder_cure_grad."""

from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from typing import Any
from urllib.parse import parse_qs, urlparse

from .cure_audit_trail.service import CureAuditCoordinator
from .press_cycle_in.service import PressCycleIngestor
from .stream_resume.contracts import (
    StreamIncompleteError,
    StreamSegment,
    StreamSegmentConflictError,
    StreamSessionVoidedError,
)
from .vulcan_ledger_wal.contracts import FrozenPolicyError, OptimisticLockError, PolicySnapshot
from .vulcan_ledger_wal.service import VulcanLedgerStore

REGISTERED_ROUTES = (
    {"method": "GET", "path": "/healthz", "summary": "Service and ledger liveness"},
    {"method": "GET", "path": "/routes", "summary": "Registered HTTP API catalog"},
    {"method": "GET", "path": "/api/v1/vulcan/state", "summary": "Active policy and checkpoint state"},
    {"method": "POST", "path": "/api/v1/vulcan/batches", "summary": "Ingest and commit curing press batch"},
    {"method": "POST", "path": "/api/v1/vulcan/policies/rollback", "summary": "Rollback policy or retract batch"},
    {"method": "GET", "path": "/api/v1/vulcan/audit", "summary": "Reconciliation records and WAL audit trail"},
    {"method": "POST", "path": "/api/v1/vulcan/stream/sessions", "summary": "Open a break-stream resumption session"},
    {"method": "POST", "path": "/api/v1/vulcan/stream/segments", "summary": "Submit one resumable segment (retries idempotent)"},
    {"method": "POST", "path": "/api/v1/vulcan/stream/finalize", "summary": "Assemble complete stream and settle whole-mold cure once"},
    {"method": "POST", "path": "/api/v1/vulcan/stream/void", "summary": "Void an unsettled stream session"},
    {"method": "GET", "path": "/api/v1/vulcan/stream/state", "summary": "Stream coverage, alarms, and final settlement state"},
)


class VulcanServiceApp:
    """In-process HTTP dispatcher wrapping the WAL ledger and audit coordinator."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._ledger = VulcanLedgerStore(db_path=db_path)
        self._coordinator = CureAuditCoordinator(self._ledger)

    @property
    def ledger(self) -> VulcanLedgerStore:
        return self._ledger

    @property
    def coordinator(self) -> CureAuditCoordinator:
        return self._coordinator

    def close(self) -> None:
        self._ledger.close()

    def dispatch(self, method: str, path: str, payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        """Route a parsed HTTP request to the matching handler and return (status, json_dict)."""
        clean_path = urlparse(path).path
        verb = method.upper()
        body = payload if isinstance(payload, dict) else {}

        if verb == "GET" and clean_path == "/healthz":
            state = self._ledger.get_state_summary()
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "bladder_cure_grad",
                "policy_version": state["policy_version"],
                "revision": state["revision"],
            }

        if verb == "GET" and clean_path == "/routes":
            return HTTPStatus.OK, {"routes": list(REGISTERED_ROUTES)}

        if verb == "GET" and clean_path == "/api/v1/vulcan/state":
            return HTTPStatus.OK, self._ledger.get_state_summary()

        if verb == "GET" and clean_path == "/api/v1/vulcan/audit":
            report = self._coordinator.audit_report()
            return HTTPStatus.OK, {
                "state_summary": report.state_summary,
                "frozen_count": report.frozen_count,
                "retracted_count": report.retracted_count,
                "records": [asdict(r) for r in report.records],
                "events": list(report.events),
            }

        if verb == "POST" and clean_path == "/api/v1/vulcan/batches":
            return self._handle_post_batch(body)

        if verb == "POST" and clean_path == "/api/v1/vulcan/policies/rollback":
            return self._handle_rollback(body)

        if verb == "POST" and clean_path == "/api/v1/vulcan/stream/sessions":
            return self._handle_stream_open(body)

        if verb == "POST" and clean_path == "/api/v1/vulcan/stream/segments":
            return self._handle_stream_segment(body)

        if verb == "POST" and clean_path == "/api/v1/vulcan/stream/finalize":
            return self._handle_stream_finalize(body)

        if verb == "POST" and clean_path == "/api/v1/vulcan/stream/void":
            return self._handle_stream_void(body)

        if verb == "GET" and clean_path == "/api/v1/vulcan/stream/state":
            return self._handle_stream_state(path)

        return HTTPStatus.NOT_FOUND, {"error": "not_found", "path": clean_path, "method": verb}

    def _handle_post_batch(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        try:
            batch_id = str(body["batch_id"])
            press_id = str(body.get("press_id") or "press-01")
            window_start_ms = int(body["window_start_ms"])
            window_end_ms = int(body["window_end_ms"])
            raw_samples = body.get("samples")
            if not isinstance(raw_samples, list):
                raise ValueError("samples must be a JSON list")
            samples = PressCycleIngestor.build_sample_dicts(raw_samples)
            exp_rev = body.get("expected_revision")
            rec = self._coordinator.process_and_commit(
                batch_id=batch_id,
                press_id=press_id,
                samples=samples,
                window_start_ms=window_start_ms,
                window_end_ms=window_end_ms,
                expected_revision=int(exp_rev) if exp_rev is not None else None,
                policy_version=body.get("policy_version"),
                micro_batch_size=int(body["micro_batch_size"]) if body.get("micro_batch_size") is not None else None,
            )
            return HTTPStatus.OK, asdict(rec)
        except (OptimisticLockError, FrozenPolicyError) as err:
            return HTTPStatus.CONFLICT, {"error": "conflict", "detail": str(err)}
        except (KeyError, TypeError, ValueError) as err:
            return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(err)}

    def _handle_rollback(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        try:
            exp_rev = body.get("expected_revision")
            rev_val = int(exp_rev) if exp_rev is not None else None
            reason = str(body.get("reason") or "api_request")

            if body.get("action") == "publish":
                pol_data = body.get("policy") or {}
                snap = PolicySnapshot(
                    policy_version=str(pol_data["policy_version"]),
                    revision=rev_val or self._ledger.current_revision(),
                    temp_scale=float(pol_data.get("temp_scale", 1.0)),
                    pressure_scale=float(pol_data.get("pressure_scale", 1.0)),
                    flux_scale=float(pol_data.get("flux_scale", 1.0)),
                    undercure_min_eq=float(pol_data.get("undercure_min_eq", 0.82)),
                )
                activated = self._coordinator.publish_policy(snap, expected_revision=rev_val)
                return HTTPStatus.OK, asdict(activated)

            if body.get("retract_batch_id"):
                res = self._coordinator.retract_batch(
                    batch_id=str(body["retract_batch_id"]),
                    expected_revision=rev_val,
                    reason=reason,
                )
                return HTTPStatus.OK, res

            target_version = str(body["target_version"])
            res = self._coordinator.rollback_policy(
                target_version=target_version,
                expected_revision=rev_val,
                reason=reason,
            )
            return HTTPStatus.OK, res
        except (OptimisticLockError, FrozenPolicyError) as err:
            return HTTPStatus.CONFLICT, {"error": "conflict", "detail": str(err)}
        except (KeyError, TypeError, ValueError) as err:
            return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(err)}

    # -- Break-stream resumption endpoints ---------------------------------

    @staticmethod
    def _parse_stream_segment(body: dict[str, Any]) -> StreamSegment:
        """Parse a segment payload (nested under ``segment`` or flat)."""
        seg_data = body.get("segment") if isinstance(body.get("segment"), dict) else body
        sample_rows = seg_data.get("samples")
        if not isinstance(sample_rows, list):
            raise ValueError("segment.samples must be a JSON list")
        samples = PressCycleIngestor.build_sample_dicts(sample_rows)
        total = seg_data.get("total_segments")
        return StreamSegment(
            segment_id=str(seg_data["segment_id"]),
            batch_id=str(seg_data.get("batch_id") or body.get("batch_id")),
            segment_index=int(seg_data["segment_index"]),
            samples=tuple(samples),
            total_segments=int(total) if total is not None else None,
            is_tail=bool(seg_data.get("is_tail", False)),
            attempt=int(seg_data.get("attempt", 1) or 1),
            segment_digest=seg_data.get("segment_digest"),
        )

    def _stream_error(self, err: Exception) -> tuple[int, dict[str, Any]]:
        if isinstance(err, StreamSessionVoidedError):
            return HTTPStatus.CONFLICT, {"error": "stream_session_voided", "detail": str(err), "batch_id": err.batch_id}
        if isinstance(err, StreamIncompleteError):
            return HTTPStatus.CONFLICT, {
                "error": "stream_incomplete", "detail": str(err),
                "batch_id": err.batch_id, "missing_indices": list(err.missing_indices),
            }
        if isinstance(err, StreamSegmentConflictError):
            return HTTPStatus.CONFLICT, {"error": "stream_segment_conflict", "detail": str(err)}
        if isinstance(err, (OptimisticLockError, FrozenPolicyError)):
            return HTTPStatus.CONFLICT, {"error": "conflict", "detail": str(err)}
        if isinstance(err, KeyError):
            return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": f"missing field {err}"}
        if isinstance(err, (TypeError, ValueError)):
            return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(err)}
        raise err

    def _handle_stream_open(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        try:
            session = self._coordinator.stream_manager.open_session(
                batch_id=str(body["batch_id"]),
                press_id=str(body.get("press_id") or "press-01"),
                window_start_ms=int(body["window_start_ms"]),
                window_end_ms=int(body["window_end_ms"]),
                expected_total_segments=(
                    int(body["expected_total_segments"]) if body.get("expected_total_segments") is not None else None
                ),
                segment_capacity=int(body["segment_capacity"]) if body.get("segment_capacity") is not None else None,
                policy_version=body.get("policy_version"),
            )
            return HTTPStatus.OK, {"session": session.snapshot()}
        except Exception as err:  # noqa: BLE001 - mapped to HTTP status below
            return self._stream_error(err)

    def _handle_stream_segment(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        try:
            segment = self._parse_stream_segment(body)
            exp_rev = body.get("expected_revision")
            outcome = self._coordinator.stream_manager.submit_segment(
                segment,
                window_start_ms=int(body["window_start_ms"]) if body.get("window_start_ms") is not None else None,
                window_end_ms=int(body["window_end_ms"]) if body.get("window_end_ms") is not None else None,
                press_id=body.get("press_id"),
                expected_total_segments=(
                    int(body["expected_total_segments"]) if body.get("expected_total_segments") is not None else None
                ),
                segment_capacity=int(body["segment_capacity"]) if body.get("segment_capacity") is not None else None,
                auto_finalize=bool(body["auto_finalize"]) if "auto_finalize" in body else None,
                auto_alarm=bool(body["auto_alarm"]) if "auto_alarm" in body else None,
            )
            payload: dict[str, Any] = {
                "receipt": asdict(outcome.receipt),
                "alarm": asdict(outcome.alarm) if outcome.alarm is not None else None,
                "final_result": asdict(outcome.final_result) if outcome.final_result is not None else None,
            }
            return HTTPStatus.OK, payload
        except Exception as err:  # noqa: BLE001 - mapped to HTTP status below
            return self._stream_error(err)

    def _handle_stream_finalize(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        try:
            exp_rev = body.get("expected_revision")
            result = self._coordinator.stream_manager.finalize(
                batch_id=str(body["batch_id"]),
                expected_revision=int(exp_rev) if exp_rev is not None else None,
                force=bool(body.get("force", False)),
            )
            return HTTPStatus.OK, asdict(result)
        except Exception as err:  # noqa: BLE001 - mapped to HTTP status below
            return self._stream_error(err)

    def _handle_stream_void(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        try:
            batch_id = str(body["batch_id"])
            voided = self._coordinator.stream_manager.void_session(
                batch_id, reason=str(body.get("reason") or "api_void")
            )
            return HTTPStatus.OK, {"batch_id": batch_id, "voided": voided}
        except Exception as err:  # noqa: BLE001 - mapped to HTTP status below
            return self._stream_error(err)

    def _handle_stream_state(self, path: str) -> tuple[int, dict[str, Any]]:
        try:
            query = parse_qs(urlparse(path).query)
            batch_id = str((query.get("batch_id") or [""])[0])
            if not batch_id:
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": "batch_id query parameter required"}
            session = self._coordinator.stream_manager.get_session(batch_id)
            return HTTPStatus.OK, {"session": session.snapshot()}
        except Exception as err:  # noqa: BLE001 - mapped to HTTP status below
            return self._stream_error(err)


def create_http_server(host: str = "0.0.0.0", port: int = 8000, db_path: str | None = None) -> ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer bound to VulcanServiceApp."""
    resolved_db = db_path or os.environ.get("BLADDER_DB_PATH") or ":memory:"
    app = VulcanServiceApp(db_path=resolved_db)

    class VulcanRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:
            return

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            status, body = app.dispatch("GET", self.path)
            self._send_json(status, body)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as err:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json", "detail": str(err)})
                return
            status, body = app.dispatch("POST", self.path, parsed)
            self._send_json(status, body)

    server = ThreadingHTTPServer((host, port), VulcanRequestHandler)
    setattr(server, "vulcan_app", app)
    return server

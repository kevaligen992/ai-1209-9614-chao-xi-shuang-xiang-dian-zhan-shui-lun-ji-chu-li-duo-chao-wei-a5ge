from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from tidal_turbine_revert.coordinator import TidalStationCoordinator
from tidal_turbine_revert.sluice_head_feed.contracts import FeedValidationError
from tidal_turbine_revert.tidal_wal_ledger.contracts import (
    IdempotencyMismatchError,
    LedgerNotFoundError,
    OptimisticLockConflict,
    StaleVersionRejectedError,
)

ROUTE_TABLE: tuple[tuple[str, str, str], ...] = (
    ("GET", "/healthz", "Service liveness and active tide-table version"),
    ("GET", "/routes", "Registered HTTP endpoint directory"),
    ("GET", "/api/v1/tidal/state", "Active calibration snapshot, fence, and recent audit trail"),
    ("POST", "/api/v1/tidal/rules", "Publish a new tide-table rule calibration version"),
    ("POST", "/api/v1/tidal/ingest", "Ingest telemetry shard, admission-triage, reduce power features, and step model"),
    ("GET", "/api/v1/tidal/candidates", "List parked unexplainable-jump candidates (候补队列)"),
    ("POST", "/api/v1/tidal/candidates/review", "Promote or discard parked admission candidates"),
    ("POST", "/api/v1/tidal/candidates/ingest", "Re-submit reviewed candidates through the ingest entry"),
    ("POST", "/api/v1/tidal/retract", "Retract a committed shard and recompute active summary"),
    ("POST", "/api/v1/tidal/rollback", "Roll back tide-table rule version and isolate stale state"),
)


class TidalRouter:
    """In-process JSON router backing ThreadingHTTPServer endpoints."""

    def __init__(self, coordinator: TidalStationCoordinator) -> None:
        self._coordinator = coordinator

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        path = urlparse(raw_path).path
        verb = method.upper()

        if verb == "GET" and path == "/healthz":
            state = self._coordinator.get_state()
            snap = state["snapshot"]
            return HTTPStatus.OK, {
                "status": "ok",
                "active_rule_version": snap["active_rule"]["rule_version"],
                "lock_rev": snap["lock_rev"],
                "journal_mode": snap["journal_mode"],
            }

        if verb == "GET" and path == "/routes":
            return HTTPStatus.OK, {
                "routes": [
                    {"method": m, "path": p, "description": desc}
                    for m, p, desc in ROUTE_TABLE
                ]
            }

        if verb == "GET" and path == "/api/v1/tidal/state":
            return HTTPStatus.OK, self._coordinator.get_state()

        if verb == "GET" and path == "/api/v1/tidal/candidates":
            query = parse_qs(urlparse(raw_path).query)
            try:
                limit = int(query.get("limit", ["100"])[0])
            except (TypeError, ValueError):
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": "limit must be an integer"}
            status = query.get("status", ["pending"])[0]
            if status in {"", "all"}:
                status = None
            return HTTPStatus.OK, self._coordinator.list_candidates(limit=limit, status=status)

        if verb == "POST" and path in {
            "/api/v1/tidal/rules",
            "/api/v1/tidal/ingest",
            "/api/v1/tidal/candidates/review",
            "/api/v1/tidal/candidates/ingest",
            "/api/v1/tidal/retract",
            "/api/v1/tidal/rollback",
        }:
            try:
                payload = json.loads(body.decode("utf-8") if body else "{}")
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "invalid_json", "detail": str(exc)}
            if not isinstance(payload, dict):
                return HTTPStatus.BAD_REQUEST, {"error": "invalid_payload", "detail": "JSON object required"}

            try:
                if path == "/api/v1/tidal/rules":
                    return HTTPStatus.OK, self._handle_publish_rule(payload)
                if path == "/api/v1/tidal/ingest":
                    return HTTPStatus.OK, self._handle_ingest(payload)
                if path == "/api/v1/tidal/candidates/review":
                    return HTTPStatus.OK, self._handle_candidate_review(payload)
                if path == "/api/v1/tidal/candidates/ingest":
                    return HTTPStatus.OK, self._handle_candidate_ingest(payload)
                if path == "/api/v1/tidal/retract":
                    return HTTPStatus.OK, self._handle_retract(payload)
                return HTTPStatus.OK, self._handle_rollback(payload)
            except (OptimisticLockConflict, IdempotencyMismatchError) as exc:
                return HTTPStatus.CONFLICT, {"error": "conflict", "detail": str(exc)}
            except StaleVersionRejectedError as exc:
                return HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "stale_version", "detail": str(exc)}
            except LedgerNotFoundError as exc:
                return HTTPStatus.NOT_FOUND, {"error": "not_found", "detail": str(exc)}
            except (FeedValidationError, KeyError, TypeError, ValueError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)}

        return HTTPStatus.NOT_FOUND, {"error": "not_found", "method": verb, "path": path}

    def _handle_publish_rule(self, payload: dict[str, Any]) -> dict[str, Any]:
        rule_version = str(payload["rule_version"]).strip()
        if not rule_version:
            raise ValueError("rule_version must be non-empty")
        return self._coordinator.publish_rule(
            rule_version=rule_version,
            ebb_head_scale=float(payload.get("ebb_head_scale", 1.0)),
            flood_head_scale=float(payload.get("flood_head_scale", 0.94)),
            min_active_head_m=float(payload.get("min_active_head_m", 1.15)),
            min_gate_opening_pct=float(payload.get("min_gate_opening_pct", 8.0)),
            cavitation_limit=float(payload.get("cavitation_limit", 0.72)),
            expected_lock_rev=payload.get("expected_lock_rev"),
        )

    def _handle_ingest(self, payload: dict[str, Any]) -> dict[str, Any]:
        records = payload.get("records")
        if not isinstance(records, list):
            raise ValueError("records must be a list")
        shard_id = str(payload["shard_id"]).strip()
        idempotency_key = str(payload["idempotency_key"]).strip()
        if not shard_id or not idempotency_key:
            raise ValueError("shard_id and idempotency_key must be non-empty")
        cutoff = payload.get("cutoff_ts_ms")
        return self._coordinator.ingest_and_step(
            records,
            shard_id=shard_id,
            idempotency_key=idempotency_key,
            expected_lock_rev=payload.get("expected_lock_rev"),
            cutoff_ts_ms=int(cutoff) if cutoff is not None else None,
            auto_rollback_on_drift=bool(payload.get("auto_rollback_on_drift", False)),
            fallback_rule_version=payload.get("fallback_rule_version"),
            force_admit=bool(payload.get("force_admit", False)),
        )

    def _handle_candidate_review(self, payload: dict[str, Any]) -> dict[str, Any]:
        action = str(payload.get("action", "")).strip().lower()
        if action not in {"promote", "discard"}:
            raise ValueError("action must be 'promote' or 'discard'")
        raw_ids = payload.get("candidate_ids")
        candidate_ids = None
        if raw_ids is not None:
            if not isinstance(raw_ids, list) or not all(isinstance(cid, str) for cid in raw_ids):
                raise ValueError("candidate_ids must be a list of strings")
            candidate_ids = raw_ids
        return self._coordinator.review_candidates(action, candidate_ids)

    def _handle_candidate_ingest(self, payload: dict[str, Any]) -> dict[str, Any]:
        raw_ids = payload.get("candidate_ids")
        if not isinstance(raw_ids, list) or not raw_ids:
            raise ValueError("candidate_ids must be a non-empty list")
        candidate_ids = [str(cid) for cid in raw_ids]
        shard_id = str(payload["shard_id"]).strip()
        idempotency_key = str(payload["idempotency_key"]).strip()
        if not shard_id or not idempotency_key:
            raise ValueError("shard_id and idempotency_key must be non-empty")
        cutoff = payload.get("cutoff_ts_ms")
        return self._coordinator.ingest_candidates(
            candidate_ids,
            shard_id=shard_id,
            idempotency_key=idempotency_key,
            expected_lock_rev=payload.get("expected_lock_rev"),
            cutoff_ts_ms=int(cutoff) if cutoff is not None else None,
        )

    def _handle_retract(self, payload: dict[str, Any]) -> dict[str, Any]:
        shard_id = str(payload["shard_id"]).strip()
        return self._coordinator.retract_shard(
            shard_id,
            expected_lock_rev=payload.get("expected_lock_rev"),
            reason=str(payload.get("reason", "late_retraction")),
        )

    def _handle_rollback(self, payload: dict[str, Any]) -> dict[str, Any]:
        target_version = str(payload["target_rule_version"]).strip()
        return self._coordinator.rollback_version(
            target_version,
            expected_lock_rev=payload.get("expected_lock_rev"),
            reason=str(payload.get("reason", "api_rollback")),
        )


def create_http_server(
    host: str,
    port: int,
    coordinator: TidalStationCoordinator,
) -> ThreadingHTTPServer:
    """Construct a ThreadingHTTPServer wired to TidalRouter."""
    router = TidalRouter(coordinator)

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _write_json(self, status_code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status_code, payload = router.dispatch("GET", self.path)
            self._write_json(status_code, payload)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else b""
            status_code, payload = router.dispatch("POST", self.path, body)
            self._write_json(status_code, payload)

    return ThreadingHTTPServer((host, port), _Handler)

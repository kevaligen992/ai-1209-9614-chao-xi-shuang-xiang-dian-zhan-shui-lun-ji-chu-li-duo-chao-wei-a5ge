"""Batch admission contracts: triage decisions, policies, and candidate entries.

The admission layer sits at the existing telemetry entry point and decides the
*accepted scope* of one incoming batch.  A batch is split along same-phase
operating tracks (``ebb`` / ``flood``) and per-unit continuity:

* ``empty``    - no effective generating record (whole flat-tide slack batch,
                 all empty-tank sentinels, or every row below the operating
                 thresholds).  Such a batch must never drive output, the model,
                 or the rule version.
* ``admitted`` - every effective reading forms a coherent continuous track and
                 enters the current rule version pipeline.
* ``partial``  - a coherent core is admitted while unexplainable jump records are
                 parked in the candidate queue.
* ``deferred`` - no coherent core exists; every effective record is an
                 unexplainable jump and the whole effective scope goes to the
                 candidate queue.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord

DETECTOR_ID = "batch_admission.v1"

DECISION_ADMITTED = "admitted"
DECISION_PARTIAL = "partial"
DECISION_DEFERRED = "deferred"
DECISION_EMPTY = "empty"

ADMISSION_DECISIONS = frozenset(
    {DECISION_ADMITTED, DECISION_PARTIAL, DECISION_DEFERRED, DECISION_EMPTY}
)

EMPTY_KIND_NO_RECORDS = "no_records"
EMPTY_KIND_FLAT_TIDE = "flat_tide"
EMPTY_KIND_EMPTY_TANK = "empty_tank"
EMPTY_KIND_BELOW_THRESHOLD = "below_operating_threshold"

CANDIDATE_STATUS_PENDING = "pending"
CANDIDATE_STATUS_PROMOTED = "promoted"
CANDIDATE_STATUS_DISCARDED = "discarded"


@dataclass(frozen=True, slots=True)
class AdmissionPolicy:
    """Tunable continuity / jump thresholds for batch admission.

    Thresholds are deliberately permissive for large but *continuous* spring-tide
    swings: a real tide ramp moves the operating point through many small,
    mutually consistent steps, whereas an unexplainable jump is an isolated
    local discontinuity or a power/head-relation break.
    """

    enabled: bool = True
    # Sequential local head discontinuity against the coherent trajectory.
    head_spike_abs_m: float = 3.5
    head_spike_rel: float = 0.65
    # Power-vs-head*gate relation residual against the local track reference.
    # Thresholds sit well above the observed normal-stream margin (rel <= ~0.22).
    power_residual_abs_mw: float = 4.0
    power_residual_rel: float = 0.40
    # Direct isolated power deviation from the recent coherent power anchor.
    power_spike_abs_mw: float = 5.0
    power_spike_rel: float = 0.45
    # Number of recent coherent track records used for the robust load reference.
    reference_window: int = 5
    # A jump co-located with cavitation over the rule limit is treated as
    # cavitation-explained: it stays admitted and is down-weighted downstream.
    cavitation_relieves_jump: bool = True
    # Candidate queue hard cap (peak memory guard); oldest entries are evicted.
    max_candidate_items: int = 100_000
    # Maximum candidates serialized inside a single admission/HTTP response.
    report_candidate_limit: int = 100

    @classmethod
    def from_defaults(cls, defaults: dict[str, Any] | None) -> "AdmissionPolicy":
        """Build a policy from station ``defaults.json`` keys with safe fallbacks."""
        data = defaults or {}
        base = cls()

        def _float(key: str, fallback: float) -> float:
            try:
                return float(data.get(key, fallback))
            except (TypeError, ValueError):
                return fallback

        def _int(key: str, fallback: int) -> int:
            try:
                return int(data.get(key, fallback))
            except (TypeError, ValueError):
                return fallback

        def _bool(key: str, fallback: bool) -> bool:
            raw = data.get(key, fallback)
            if isinstance(raw, bool):
                return raw
            if isinstance(raw, str):
                return raw.strip().lower() in {"1", "true", "yes", "on"}
            return bool(raw)

        return cls(
            enabled=_bool("admission_enabled", base.enabled),
            head_spike_abs_m=_float("admission_head_spike_abs_m", base.head_spike_abs_m),
            head_spike_rel=_float("admission_head_spike_rel", base.head_spike_rel),
            power_residual_abs_mw=_float(
                "admission_power_residual_abs_mw", base.power_residual_abs_mw
            ),
            power_residual_rel=_float(
                "admission_power_residual_rel", base.power_residual_rel
            ),
            power_spike_abs_mw=_float("admission_power_spike_abs_mw", base.power_spike_abs_mw),
            power_spike_rel=_float("admission_power_spike_rel", base.power_spike_rel),
            reference_window=max(1, _int("admission_reference_window", base.reference_window)),
            cavitation_relieves_jump=_bool(
                "admission_cavitation_relieves_jump", base.cavitation_relieves_jump
            ),
            max_candidate_items=max(
                1, _int("admission_max_candidate_items", base.max_candidate_items)
            ),
            report_candidate_limit=max(
                0, _int("admission_report_candidate_limit", base.report_candidate_limit)
            ),
        )


# Descriptive alias for callers that prefer "Config" terminology.
AdmissionConfig = AdmissionPolicy


@dataclass(frozen=True, slots=True)
class CandidateItem:
    """One unexplainable jump record parked in the candidate (候补) queue."""

    candidate_id: str
    shard_id: str
    idempotency_key: str
    unit_id: str
    ts_ms: int
    record_seq: int
    tidal_phase: str
    reasons: tuple[str, ...]
    anomaly_score: float
    cavitation_index: float
    record: TurbineTelemetryRecord
    created_at_ms: int
    detector: str = DETECTOR_ID

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidate_id": self.candidate_id,
            "shard_id": self.shard_id,
            "idempotency_key": self.idempotency_key,
            "unit_id": self.unit_id,
            "ts_ms": self.ts_ms,
            "record_seq": self.record_seq,
            "tidal_phase": self.tidal_phase,
            "reasons": list(self.reasons),
            "anomaly_score": round(self.anomaly_score, 6),
            "cavitation_index": self.cavitation_index,
            "detector": self.detector,
            "created_at_ms": self.created_at_ms,
            "record": self.record.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class PhaseAdmissionScope:
    """Admission scope delimited for one same-phase operating group."""

    tidal_phase: str
    total_records: int
    masked_records: int
    active_records: int
    admitted_active_records: int
    candidate_records: int
    cavitation_explained_records: int
    track_count: int
    max_head_step_m: float
    max_power_step_mw: float
    max_cavitation_index: float
    decision: str
    reason_counts: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tidal_phase": self.tidal_phase,
            "total_records": self.total_records,
            "masked_records": self.masked_records,
            "active_records": self.active_records,
            "admitted_active_records": self.admitted_active_records,
            "candidate_records": self.candidate_records,
            "cavitation_explained_records": self.cavitation_explained_records,
            "track_count": self.track_count,
            "max_head_step_m": round(self.max_head_step_m, 6),
            "max_power_step_mw": round(self.max_power_step_mw, 6),
            "max_cavitation_index": round(self.max_cavitation_index, 6),
            "decision": self.decision,
            "reason_counts": dict(sorted(self.reason_counts.items())),
        }


@dataclass(frozen=True, slots=True)
class BatchAdmissionReport:
    """Result of triaging one telemetry batch at the admission entry."""

    decision: str
    rule_version: str
    total_records: int
    phase_counts: dict[str, int]
    masked_count: int
    active_count: int
    admitted_records: tuple[TurbineTelemetryRecord, ...]
    admitted_active_count: int
    candidate_items: tuple[CandidateItem, ...]
    phase_scopes: tuple[PhaseAdmissionScope, ...]
    empty_kind: str | None
    empty_reasons: dict[str, int]
    cavitation_explained_count: int
    scan_elapsed_ms: float
    detector: str = DETECTOR_ID

    @property
    def candidate_count(self) -> int:
        return len(self.candidate_items)

    @property
    def is_committable(self) -> bool:
        """True when at least one coherent effective reading may enter the version."""
        return self.decision in {DECISION_ADMITTED, DECISION_PARTIAL} and self.admitted_active_count > 0

    def candidate_keys(self) -> frozenset[tuple[str, int, int, str]]:
        return frozenset(item.record.canonical_key() for item in self.candidate_items)

    def to_dict(self, candidate_limit: int | None = None) -> dict[str, Any]:
        limit = len(self.candidate_items) if candidate_limit is None else max(0, int(candidate_limit))
        visible = self.candidate_items[:limit]
        return {
            "decision": self.decision,
            "detector": self.detector,
            "rule_version": self.rule_version,
            "total_records": self.total_records,
            "phase_counts": dict(sorted(self.phase_counts.items())),
            "masked_count": self.masked_count,
            "active_count": self.active_count,
            "admitted_count": len(self.admitted_records),
            "admitted_active_count": self.admitted_active_count,
            "candidate_count": self.candidate_count,
            "cavitation_explained_count": self.cavitation_explained_count,
            "empty_kind": self.empty_kind,
            "empty_reasons": dict(sorted(self.empty_reasons.items())),
            "phase_scopes": [scope.to_dict() for scope in self.phase_scopes],
            "candidates": [item.to_dict() for item in visible],
            "candidates_truncated": self.candidate_count > len(visible),
            "scan_elapsed_ms": round(self.scan_elapsed_ms, 4),
        }

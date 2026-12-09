"""Batch admission service: same-phase continuity triage and candidate queue.

The detector is intentionally single-pass / linear in the batch size and keeps
only per-track scalar neighbourhoods, so large spring-tide batches stay within
latency and peak-memory budgets.  It never mutates the incoming records: the
downstream reduction still owns masking, high-precision accumulation,
cavitation attenuation, drift assessment and the WAL commit.
"""

from __future__ import annotations

from collections import Counter, defaultdict, deque
import hashlib
import threading
import time
from typing import Any, Iterable, Mapping, Sequence

from tidal_turbine_revert.slack_tide_mask.contracts import TideTableRule
from tidal_turbine_revert.slack_tide_mask.service import evaluate_slack_mask
from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord
from tidal_turbine_revert.sluice_head_feed.service import canonicalize_records

from .contracts import (
    ADMISSION_DECISIONS,
    CANDIDATE_STATUS_DISCARDED,
    CANDIDATE_STATUS_PENDING,
    CANDIDATE_STATUS_PROMOTED,
    DECISION_ADMITTED,
    DECISION_DEFERRED,
    DECISION_EMPTY,
    DECISION_PARTIAL,
    EMPTY_KIND_BELOW_THRESHOLD,
    EMPTY_KIND_EMPTY_TANK,
    EMPTY_KIND_FLAT_TIDE,
    EMPTY_KIND_NO_RECORDS,
    DETECTOR_ID,
    AdmissionPolicy,
    BatchAdmissionReport,
    CandidateItem,
    PhaseAdmissionScope,
)

__all__ = [
    "AdmissionGate",
    "BatchAdmissionGate",
    "CandidateQueue",
    "admit_batch",
    "admit_telemetry_batch",
    "assess_batch_admission",
    "evaluate_batch_admission",
    "run_admission_perf_probe",
]


def _now_ms() -> int:
    return int(time.time() * 1000)


def _median(values: Sequence[float]) -> float:
    ordered = sorted(values)
    n = len(ordered)
    if n == 0:
        return 0.0
    mid = n // 2
    if n % 2:
        return ordered[mid]
    return 0.5 * (ordered[mid - 1] + ordered[mid])


def _candidate_id(
    *,
    shard_id: str,
    idempotency_key: str,
    record: TurbineTelemetryRecord,
) -> str:
    basis = f"{idempotency_key or shard_id or 'batch'}|{record.canonical_key()!r}"
    digest = hashlib.sha1(basis.encode("utf-8")).hexdigest()[:12]
    return f"CAND-{digest}"


def _empty_kind(records: Sequence[TurbineTelemetryRecord], active_count: int) -> str | None:
    if not records:
        return EMPTY_KIND_NO_RECORDS
    if active_count > 0:
        return None
    if all(rec.tidal_phase == "slack" for rec in records):
        return EMPTY_KIND_FLAT_TIDE
    if all(
        rec.status in {"padding", "maintenance", "offline"} or rec.unit_weight <= 0.0
        for rec in records
    ):
        return EMPTY_KIND_EMPTY_TANK
    return EMPTY_KIND_BELOW_THRESHOLD


def _detect_track_jumps(
    track: Sequence[TurbineTelemetryRecord],
    rule: TideTableRule,
    policy: AdmissionPolicy,
) -> tuple[set[tuple[str, int, int, str]], list[CandidateItem], dict[str, Any]]:
    """Flag unexplainable jumps inside one (phase, unit) temporal track.

    A sequential robust reference is maintained from the coherent trajectory.
    Tracks of at least three readings seed the anchor from the median of the
    first three samples (resists a single bad opening reading); short tracks
    trust their first reading as the baseline (the common two-row
    clean-then-spike shape).  Every later reading is tested against the most
    recent coherent head/power anchor and a rolling median of the coherent
    power/head/gate load factor.  Flagged jumps and cavitation-explained rows
    never advance the reference, so the clean neighbours of an anomaly are not
    collateralized and a coherent bad segment is flagged record by record.

    Returns the flagged canonical keys (kept for interface symmetry), an empty
    candidate list (items are assembled by the caller with batch context), and
    per-track telemetry stats including ``flagged_records``.
    """
    ordered = sorted(track, key=lambda rec: (rec.ts_ms, rec.record_seq, rec.canonical_key()))
    phase = ordered[0].tidal_phase
    unit_id = ordered[0].unit_id
    window = max(1, policy.reference_window)
    n = len(ordered)

    heads = [abs(rec.head_upstream_m - rec.head_downstream_m) * rule.phase_scale(phase) for rec in ordered]
    gates = [max(rec.gate_opening_pct, 0.0) / 100.0 for rec in ordered]
    powers = [rec.power_mw for rec in ordered]
    cavs = [rec.cavitation_index for rec in ordered]
    loads = [powers[i] / max(heads[i] * gates[i], 1e-6) for i in range(n)]

    reason_counts: Counter[str] = Counter()
    flagged_records: list[tuple[TurbineTelemetryRecord, tuple[str, ...], float]] = []
    cav_explained = 0
    max_head_step = 0.0
    max_power_step = 0.0
    max_cav = max(cavs) if cavs else 0.0

    coherent_loads: deque[float]
    if n >= 3:
        # Robust opening seed: one contaminated sample among the first three
        # cannot move the median anchor.
        seed_slice = slice(0, 3)
        last_coherent_head: float = _median(heads[seed_slice])
        last_coherent_power: float = _median(powers[seed_slice])
        coherent_loads = deque([_median(loads[seed_slice])], maxlen=window)
        scan_indices = range(0, n)
    else:
        # Short track: the first reading is the trusted baseline and the
        # second is tested against it (clean-then-jump two-row batches).
        last_coherent_head = heads[0]
        last_coherent_power = powers[0]
        coherent_loads = deque([loads[0]], maxlen=window)
        scan_indices = range(1, n)

    for i in scan_indices:
        rec = ordered[i]
        head = heads[i]
        gate_ratio = gates[i]
        power = powers[i]
        load = loads[i]

        if i > 0:
            max_head_step = max(max_head_step, abs(heads[i] - heads[i - 1]))
            max_power_step = max(max_power_step, abs(powers[i] - powers[i - 1]))

        head_step = abs(head - last_coherent_head)
        power_step = abs(power - last_coherent_power)

        reasons: list[str] = []
        severity = 0.0

        rel_head = head_step / max(abs(head), abs(last_coherent_head), 1.0)
        if head_step >= policy.head_spike_abs_m and rel_head >= policy.head_spike_rel:
            reasons.append(
                f"head_discontinuity:step={head_step:.3f}m,rel={rel_head:.2f}"
            )
            severity = max(severity, min(1.0, rel_head / policy.head_spike_rel))

        if coherent_loads:
            reference_load = _median(list(coherent_loads))
            expected_power = reference_load * head * gate_ratio
            residual = abs(power - expected_power)
            rel_residual = residual / max(abs(power), abs(expected_power), 2.0)
            if (
                residual >= policy.power_residual_abs_mw
                and rel_residual >= policy.power_residual_rel
            ):
                reasons.append(
                    "power_relation_break:"
                    f"resid={residual:.2f}mw,rel={rel_residual:.2f},q_ref={reference_load:.2f}"
                )
                severity = max(severity, min(1.0, rel_residual / policy.power_residual_rel))

        rel_power_step = power_step / max(abs(power), abs(last_coherent_power), 2.0)
        if (
            power_step >= policy.power_spike_abs_mw
            and rel_power_step >= policy.power_spike_rel
        ):
            reasons.append(
                f"power_spike:step={power_step:.2f}mw,rel={rel_power_step:.2f}"
            )
            severity = max(severity, min(1.0, rel_power_step / policy.power_spike_rel))

        if not reasons:
            # Coherent with the operating trajectory: advance the reference.
            coherent_loads.append(load)
            last_coherent_head = head
            last_coherent_power = power
            continue

        # Cavitation is a known physical explanation for head-coupled output
        # wobble during a big tide.  Such rows stay admitted and are down
        # weighted by the existing cavitation outlier policy; only jumps that
        # remain unexplained are parked as candidates.  They do not advance
        # the continuity reference because their operating point is distorted.
        if policy.cavitation_relieves_jump and rec.cavitation_index > rule.cavitation_limit:
            cav_explained += 1
            reason_counts["cavitation_explained"] += 1
            continue

        for reason in reasons:
            reason_counts[reason.split(":", 1)[0]] += 1
        flagged_records.append((rec, tuple(reasons), round(min(severity, 1.0), 6)))

    stats = {
        "phase": phase,
        "unit_id": unit_id,
        "track_count": 1,
        "max_head_step_m": max_head_step,
        "max_power_step_mw": max_power_step,
        "max_cavitation_index": max_cav,
        "cavitation_explained": cav_explained,
        "reason_counts": dict(reason_counts),
        "flagged_records": flagged_records,
    }
    return set(), [], stats


def admit_batch(
    records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]],
    rule: TideTableRule,
    policy: AdmissionPolicy | None = None,
    *,
    shard_id: str = "",
    idempotency_key: str = "",
    now_ms: int | None = None,
) -> BatchAdmissionReport:
    """Triage one parsed telemetry batch into admitted scope and candidates.

    ``records`` are expected to already have passed
    :func:`ingest_telemetry_batch` validation/cutoff; mappings are accepted as
    a convenience but the coordinator passes parsed records.
    """
    started = time.perf_counter()
    pol = policy or AdmissionPolicy()
    clock_ms = _now_ms() if now_ms is None else int(now_ms)

    # Normalize mapping inputs defensively without importing the parser layer
    # (the entry point always supplies TurbineTelemetryRecord instances).
    materialized: list[TurbineTelemetryRecord] = []
    for item in records:
        if isinstance(item, TurbineTelemetryRecord):
            materialized.append(item)
        else:
            from tidal_turbine_revert.sluice_head_feed.service import parse_telemetry_record

            materialized.append(parse_telemetry_record(item))

    ordered = canonicalize_records(materialized)
    total = len(ordered)
    phase_counts: dict[str, int] = {"ebb": 0, "flood": 0, "slack": 0}
    for rec in ordered:
        phase_counts[rec.tidal_phase] = phase_counts.get(rec.tidal_phase, 0) + 1

    empty_reasons: Counter[str] = Counter()
    active_records: list[TurbineTelemetryRecord] = []
    phase_total: Counter[str] = Counter()
    phase_masked: Counter[str] = Counter()
    phase_active: Counter[str] = Counter()
    phase_empty_reasons: dict[str, Counter[str]] = defaultdict(Counter)

    for rec in ordered:
        phase_total[rec.tidal_phase] += 1
        is_active, reason = evaluate_slack_mask(rec, rule)
        if is_active:
            active_records.append(rec)
            phase_active[rec.tidal_phase] += 1
        else:
            phase_masked[rec.tidal_phase] += 1
            empty_reasons[reason] += 1
            phase_empty_reasons[rec.tidal_phase][reason] += 1

    active_count = len(active_records)
    empty_kind = _empty_kind(ordered, active_count)

    if active_count == 0:
        scopes = tuple(
            PhaseAdmissionScope(
                tidal_phase=phase,
                total_records=phase_total[phase],
                masked_records=phase_masked[phase],
                active_records=0,
                admitted_active_records=0,
                candidate_records=0,
                cavitation_explained_records=0,
                track_count=0,
                max_head_step_m=0.0,
                max_power_step_mw=0.0,
                max_cavitation_index=0.0,
                decision=DECISION_EMPTY,
                reason_counts=dict(phase_empty_reasons.get(phase, Counter())),
            )
            for phase in ("ebb", "flood", "slack")
            if phase_total[phase] > 0
        )
        elapsed = (time.perf_counter() - started) * 1000.0
        return BatchAdmissionReport(
            decision=DECISION_EMPTY,
            rule_version=rule.rule_version,
            total_records=total,
            phase_counts=phase_counts,
            masked_count=total,
            active_count=0,
            admitted_records=ordered,
            admitted_active_count=0,
            candidate_items=(),
            phase_scopes=scopes,
            empty_kind=empty_kind,
            empty_reasons=dict(empty_reasons),
            cavitation_explained_count=0,
            scan_elapsed_ms=elapsed,
        )

    # Group effective generating rows by same phase and unit track.
    tracks: dict[tuple[str, str], list[TurbineTelemetryRecord]] = defaultdict(list)
    for rec in active_records:
        tracks[(rec.tidal_phase, rec.unit_id)].append(rec)

    flagged_keys: set[tuple[str, int, int, str]] = set()
    candidate_items: list[CandidateItem] = []
    scope_stats: dict[str, dict[str, Any]] = {}
    phase_candidates: Counter[str] = Counter()
    phase_cav_explained: Counter[str] = Counter()
    phase_tracks: Counter[str] = Counter()
    phase_max_dh: dict[str, float] = defaultdict(float)
    phase_max_dp: dict[str, float] = defaultdict(float)
    phase_max_cav: dict[str, float] = defaultdict(float)

    for (phase, unit_id), track in sorted(tracks.items()):
        keys, _unused, stats = _detect_track_jumps(track, rule, pol)
        flagged_keys.update(keys)
        phase_tracks[phase] += 1
        phase_cav_explained[phase] += int(stats["cavitation_explained"])
        phase_max_dh[phase] = max(phase_max_dh[phase], float(stats["max_head_step_m"]))
        phase_max_dp[phase] = max(phase_max_dp[phase], float(stats["max_power_step_mw"]))
        phase_max_cav[phase] = max(phase_max_cav[phase], float(stats["max_cavitation_index"]))
        for rec, reasons, score in stats["flagged_records"]:
            phase_candidates[phase] += 1
            candidate_items.append(
                CandidateItem(
                    candidate_id=_candidate_id(
                        shard_id=shard_id or rec.shard_id,
                        idempotency_key=idempotency_key,
                        record=rec,
                    ),
                    shard_id=shard_id or rec.shard_id,
                    idempotency_key=idempotency_key,
                    unit_id=rec.unit_id,
                    ts_ms=rec.ts_ms,
                    record_seq=rec.record_seq,
                    tidal_phase=rec.tidal_phase,
                    reasons=reasons,
                    anomaly_score=score,
                    cavitation_index=rec.cavitation_index,
                    record=rec,
                    created_at_ms=clock_ms,
                    detector=DETECTOR_ID,
                )
            )
        scope_stats[(phase, unit_id)] = stats

    candidate_key_set = {item.record.canonical_key() for item in candidate_items}
    admitted_records = tuple(rec for rec in ordered if rec.canonical_key() not in candidate_key_set)
    admitted_active_count = active_count - len(candidate_items)
    cav_explained_total = sum(phase_cav_explained.values())

    scopes: list[PhaseAdmissionScope] = []
    for phase in ("ebb", "flood", "slack"):
        if phase_total[phase] == 0:
            continue
        cand = phase_candidates[phase]
        adm_active = phase_active[phase] - cand
        if phase_active[phase] == 0:
            decision = DECISION_EMPTY
        elif cand == 0:
            decision = DECISION_ADMITTED
        elif adm_active <= 0:
            decision = DECISION_DEFERRED
        else:
            decision = DECISION_PARTIAL
        reason_counts: dict[str, int] = dict(phase_empty_reasons.get(phase, Counter()))
        for stats in scope_stats.values():
            if stats["phase"] == phase:
                for reason, count in stats["reason_counts"].items():
                    reason_counts[reason] = reason_counts.get(reason, 0) + count
        scopes.append(
            PhaseAdmissionScope(
                tidal_phase=phase,
                total_records=phase_total[phase],
                masked_records=phase_masked[phase],
                active_records=phase_active[phase],
                admitted_active_records=max(0, adm_active),
                candidate_records=cand,
                cavitation_explained_records=phase_cav_explained[phase],
                track_count=phase_tracks[phase],
                max_head_step_m=phase_max_dh.get(phase, 0.0),
                max_power_step_mw=phase_max_dp.get(phase, 0.0),
                max_cavitation_index=phase_max_cav.get(phase, 0.0),
                decision=decision,
                reason_counts=reason_counts,
            )
        )

    if not candidate_items:
        decision = DECISION_ADMITTED
    elif admitted_active_count <= 0:
        decision = DECISION_DEFERRED
    else:
        decision = DECISION_PARTIAL

    elapsed = (time.perf_counter() - started) * 1000.0
    return BatchAdmissionReport(
        decision=decision,
        rule_version=rule.rule_version,
        total_records=total,
        phase_counts=phase_counts,
        masked_count=total - active_count,
        active_count=active_count,
        admitted_records=admitted_records,
        admitted_active_count=admitted_active_count,
        candidate_items=tuple(candidate_items),
        phase_scopes=tuple(scopes),
        empty_kind=None,
        empty_reasons=dict(empty_reasons),
        cavitation_explained_count=cav_explained_total,
        scan_elapsed_ms=elapsed,
    )


# Descriptive aliases for callers that prefer an explicit verb.
evaluate_batch_admission = admit_batch
admit_telemetry_batch = admit_batch
assess_batch_admission = admit_batch


class BatchAdmissionGate:
    """Object-oriented wrapper pairing a policy with a candidate queue."""

    def __init__(
        self,
        policy: AdmissionPolicy | None = None,
        queue: "CandidateQueue | None" = None,
    ) -> None:
        self.policy = policy or AdmissionPolicy()
        self.queue = queue or CandidateQueue(max_items=self.policy.max_candidate_items)

    def admit(
        self,
        records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]],
        rule: TideTableRule,
        *,
        shard_id: str = "",
        idempotency_key: str = "",
    ) -> BatchAdmissionReport:
        report = admit_batch(
            records,
            rule,
            self.policy,
            shard_id=shard_id,
            idempotency_key=idempotency_key,
        )
        self.queue.add_many(report.candidate_items)
        return report


# Backwards-friendly alias name.
AdmissionGate = BatchAdmissionGate


class CandidateQueue:
    """Thread-safe bounded FIFO queue of parked jump candidates (候补队列)."""

    def __init__(self, max_items: int = 100_000) -> None:
        self._max_items = max(1, int(max_items))
        self._lock = threading.RLock()
        self._order: deque[str] = deque()
        self._items: dict[str, CandidateItem] = {}
        self._status: dict[str, str] = {}

    @property
    def max_items(self) -> int:
        return self._max_items

    def add(self, item: CandidateItem) -> bool:
        """Add one candidate; return False when its id already exists."""
        with self._lock:
            if item.candidate_id in self._items:
                return False
            self._items[item.candidate_id] = item
            self._status[item.candidate_id] = CANDIDATE_STATUS_PENDING
            self._order.append(item.candidate_id)
            self._evict_locked()
            return True

    def add_many(self, items: Iterable[CandidateItem]) -> int:
        added = 0
        for item in items:
            if self.add(item):
                added += 1
        return added

    def _evict_locked(self) -> None:
        while len(self._order) > self._max_items:
            oldest_id = self._order.popleft()
            self._items.pop(oldest_id, None)
            self._status.pop(oldest_id, None)

    def get(self, candidate_id: str) -> CandidateItem | None:
        with self._lock:
            return self._items.get(candidate_id)

    def get_many(self, candidate_ids: Sequence[str]) -> tuple[CandidateItem, ...]:
        with self._lock:
            return tuple(
                self._items[cid] for cid in candidate_ids if cid in self._items
            )

    def pending(self, limit: int | None = None) -> tuple[CandidateItem, ...]:
        with self._lock:
            ids = [cid for cid in self._order if self._status.get(cid) == CANDIDATE_STATUS_PENDING]
            if limit is not None and limit >= 0:
                ids = ids[:limit]
            return tuple(self._items[cid] for cid in ids)

    def all_items(self, limit: int | None = None) -> tuple[CandidateItem, ...]:
        with self._lock:
            ids = list(self._order)
            if limit is not None and limit >= 0:
                ids = ids[:limit]
            return tuple(self._items[cid] for cid in ids if cid in self._items)

    def counts(self) -> dict[str, int]:
        with self._lock:
            status_counts = Counter(self._status.values())
            return {
                "total": len(self._items),
                "pending": int(status_counts.get(CANDIDATE_STATUS_PENDING, 0)),
                "promoted": int(status_counts.get(CANDIDATE_STATUS_PROMOTED, 0)),
                "discarded": int(status_counts.get(CANDIDATE_STATUS_DISCARDED, 0)),
                "max_items": self._max_items,
            }

    def promote(self, candidate_ids: Sequence[str] | None = None) -> tuple[CandidateItem, ...]:
        """Mark candidates for review/acceptance. ``None`` promotes all pending."""
        with self._lock:
            if candidate_ids is None:
                ids = [
                    cid for cid in self._order
                    if self._status.get(cid) == CANDIDATE_STATUS_PENDING
                ]
            else:
                ids = [cid for cid in candidate_ids if cid in self._items]
            promoted: list[CandidateItem] = []
            for cid in ids:
                self._status[cid] = CANDIDATE_STATUS_PROMOTED
                promoted.append(self._items[cid])
            return tuple(promoted)

    def discard(self, candidate_ids: Sequence[str] | None = None) -> int:
        """Mark candidates discarded. ``None`` discards all pending."""
        with self._lock:
            if candidate_ids is None:
                ids = [
                    cid for cid in self._order
                    if self._status.get(cid) == CANDIDATE_STATUS_PENDING
                ]
            else:
                ids = [cid for cid in candidate_ids if cid in self._items]
            for cid in ids:
                self._status[cid] = CANDIDATE_STATUS_DISCARDED
            return len(ids)

    def mark_status(self, candidate_ids: Sequence[str], status: str) -> None:
        if status not in {
            CANDIDATE_STATUS_PENDING,
            CANDIDATE_STATUS_PROMOTED,
            CANDIDATE_STATUS_DISCARDED,
        }:
            raise ValueError(f"unknown candidate status: {status}")
        with self._lock:
            for cid in candidate_ids:
                if cid in self._items:
                    self._status[cid] = status

    def clear(self) -> None:
        with self._lock:
            self._order.clear()
            self._items.clear()
            self._status.clear()

    def snapshot(self, limit: int = 100, *, status: str | None = CANDIDATE_STATUS_PENDING) -> dict[str, Any]:
        with self._lock:
            if status is None:
                items = self.all_items(limit=limit)
            else:
                if status == CANDIDATE_STATUS_PENDING:
                    items = self.pending(limit=limit)
                else:
                    wanted = {status}
                    ids = [
                        cid for cid in self._order
                        if self._status.get(cid) in wanted
                    ][: max(0, limit)]
                    items = tuple(self._items[cid] for cid in ids)
            return {
                "counts": self.counts(),
                "status_filter": status,
                "candidates": [item.to_dict() for item in items],
                "truncated": self.counts()["pending"] > len(items) if status == CANDIDATE_STATUS_PENDING else False,
            }


def run_admission_perf_probe(item_count: int = 20_000, *, seed: int = 2611) -> dict[str, Any]:
    """Linear-complexity admission latency/memory probe on a clean big stream."""
    import tracemalloc

    from tidal_turbine_revert.sluice_head_feed.service import build_synthetic_tidal_stream

    rule = TideTableRule(rule_version="tide-v1.0", lock_rev=1)
    records = build_synthetic_tidal_stream(item_count, rule_seed=seed, include_slack=True)
    policy = AdmissionPolicy()
    tracemalloc.start()
    started = time.perf_counter()
    report = admit_batch(records, rule, policy, shard_id="perf-batch", idempotency_key="perf-k")
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return {
        "items": item_count,
        "decision": report.decision,
        "admitted_active_count": report.admitted_active_count,
        "candidate_count": report.candidate_count,
        "scan_elapsed_ms": round(report.scan_elapsed_ms, 3),
        "wall_elapsed_ms": round(elapsed_ms, 3),
        "peak_kib": round(peak_bytes / 1024.0, 1),
        "throughput_items_per_sec": round(item_count / max(elapsed_ms / 1000.0, 1e-9), 1),
    }

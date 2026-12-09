from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable, Mapping

from tidal_turbine_revert.batch_admission.contracts import (
    DECISION_EMPTY,
    DECISION_DEFERRED,
    AdmissionPolicy,
)
from tidal_turbine_revert.batch_admission.service import CandidateQueue, admit_batch
from tidal_turbine_revert.cavitation_drift_gate.contracts import CavitationPolicy, VersionFenceState
from tidal_turbine_revert.cavitation_drift_gate.service import (
    assess_drift_and_fence,
    attenuate_cavitation_outliers,
    create_version_fence,
    record_rollback_fence,
)
from tidal_turbine_revert.ebb_flood_stepper.contracts import StepperConfig
from tidal_turbine_revert.ebb_flood_stepper.service import rebase_state_for_version, step_bidirectional_efficiency
from tidal_turbine_revert.head_revert_probe.service import (
    run_linear_bench_probe,
    verify_five_way_parity,
    verify_rollback_isolation,
)
from tidal_turbine_revert.runner_power_sum.service import (
    accumulator_to_summary,
    empty_accumulator,
    fold_masked_samples,
    fold_shards_tree,
)
from tidal_turbine_revert.slack_tide_mask.contracts import TideTableRule
from tidal_turbine_revert.slack_tide_mask.service import apply_slack_tide_mask
from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord
from tidal_turbine_revert.sluice_head_feed.service import (
    build_synthetic_tidal_stream,
    ingest_telemetry_batch,
    slice_by_tidal_phase,
)
from tidal_turbine_revert.tidal_wal_ledger.contracts import LedgerNotFoundError
from tidal_turbine_revert.tidal_wal_ledger.service import TidalWalLedger


def load_station_defaults(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load station calibration defaults from config/defaults.json or return built-in defaults."""
    candidate = Path(config_path) if config_path else Path(__file__).resolve().parents[2] / "config" / "defaults.json"
    if candidate.is_file():
        return json.loads(candidate.read_text(encoding="utf-8"))
    return {
        "station_id": "TIDAL-BILATERAL-01", "default_rule_version": "tide-v1.0",
        "min_active_head_m": 1.15, "min_gate_opening_pct": 8.0, "ebb_head_scale": 1.0,
        "flood_head_scale": 0.94, "variance_floor": 1e-9, "gradient_clip_norm": 4.5,
        "base_learning_rate": 0.045, "phase_decay_gamma": 0.985, "l2_penalty": 0.002,
        "cavitation_index_limit": 0.72,
    }


class TidalStationCoordinator:
    """Coordinates telemetry intake, masking, cross-tide reduction, drift gating, and WAL rollback."""

    def __init__(self, ledger: TidalWalLedger, defaults: dict[str, Any]) -> None:
        self._ledger = ledger
        self._defaults = defaults
        default_rule = TideTableRule(
            rule_version=str(defaults.get("default_rule_version", "tide-v1.0")),
            lock_rev=1,
            ebb_head_scale=float(defaults.get("ebb_head_scale", 1.0)),
            flood_head_scale=float(defaults.get("flood_head_scale", 0.94)),
            min_active_head_m=float(defaults.get("min_active_head_m", 1.15)),
            min_gate_opening_pct=float(defaults.get("min_gate_opening_pct", 8.0)),
            cavitation_limit=float(defaults.get("cavitation_index_limit", 0.72)),
            variance_floor=float(defaults.get("variance_floor", 1e-9)),
        )
        snap = self._ledger.bootstrap_default_rule(default_rule)
        self._fence: VersionFenceState = create_version_fence(
            snap.active_rule.rule_version, snap.lock_rev, snap.fenced_versions, snap.quarantined_shards,
        )
        self._stepper_cfg = StepperConfig(
            base_lr=float(defaults.get("base_learning_rate", 0.045)),
            decay_gamma=float(defaults.get("phase_decay_gamma", 0.985)),
            l2_penalty=float(defaults.get("l2_penalty", 0.002)),
            clip_norm=float(defaults.get("gradient_clip_norm", 4.5)),
            variance_floor=float(defaults.get("variance_floor", 1e-9)),
        )
        self._policy = CavitationPolicy(cavitation_limit=float(defaults.get("cavitation_index_limit", 0.72)))
        self._admission_policy = AdmissionPolicy.from_defaults(defaults)
        self._candidate_queue = CandidateQueue(max_items=self._admission_policy.max_candidate_items)

    @classmethod
    def from_defaults(cls, db_path: str | Path = ":memory:", config_path: str | Path | None = None) -> TidalStationCoordinator:
        return cls(TidalWalLedger(db_path), load_station_defaults(config_path))

    @property
    def candidate_queue(self) -> CandidateQueue:
        """Bounded in-process 候补 (candidate) queue for unexplainable jumps."""
        return self._candidate_queue

    @property
    def candidates(self) -> CandidateQueue:
        """Alias for :attr:`candidate_queue`."""
        return self._candidate_queue

    def admit_batch(
        self,
        records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]],
        *,
        shard_id: str = "",
        idempotency_key: str = "",
    ):
        """Run batch admission triage against the active rule without committing."""
        snap = self._ledger.get_active_snapshot()
        return admit_batch(
            records,
            snap.active_rule,
            self._admission_policy,
            shard_id=shard_id,
            idempotency_key=idempotency_key,
        )

    def list_candidates(self, *, limit: int = 100, status: str | None = "pending") -> dict[str, Any]:
        """Snapshot the candidate queue (pending by default)."""
        return self._candidate_queue.snapshot(limit=limit, status=status)

    def review_candidates(self, action: str, candidate_ids: list[str] | None = None) -> dict[str, Any]:
        """Review parked candidates: ``promote`` or ``discard``."""
        if action == "promote":
            promoted = self._candidate_queue.promote(candidate_ids)
            return {
                "action": "promote",
                "changed": len(promoted),
                "candidates": [item.to_dict() for item in promoted],
                "queue": self._candidate_queue.counts(),
            }
        if action == "discard":
            changed = self._candidate_queue.discard(candidate_ids)
            return {"action": "discard", "changed": changed, "queue": self._candidate_queue.counts()}
        raise ValueError(f"unsupported candidate review action: {action!r}")

    def ingest_candidates(
        self,
        candidate_ids: list[str],
        *,
        shard_id: str,
        idempotency_key: str,
        expected_lock_rev: int | None = None,
        cutoff_ts_ms: int | None = None,
    ) -> dict[str, Any]:
        """Re-submit reviewed candidate records through the existing entry.

        Explicit operator review is an override: the parked records are admitted
        directly so a human/downstream review loop can recover held tide energy.
        """
        items = self._candidate_queue.get_many(candidate_ids)
        if not items:
            raise LedgerNotFoundError(f"no candidates found for ids: {candidate_ids}")
        records = [item.record for item in items]
        result = self.ingest_and_step(
            records,
            shard_id=shard_id,
            idempotency_key=idempotency_key,
            expected_lock_rev=expected_lock_rev,
            cutoff_ts_ms=cutoff_ts_ms,
            force_admit=True,
        )
        if result.get("committed"):
            self._candidate_queue.mark_status([item.candidate_id for item in items], "promoted")
        return result

    def close(self) -> None:
        self._ledger.close()

    def _sync_fence(self) -> None:
        snap = self._ledger.get_active_snapshot()
        self._fence = create_version_fence(
            snap.active_rule.rule_version, snap.lock_rev, snap.fenced_versions, snap.quarantined_shards,
        )

    def get_state(self) -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        self._sync_fence()
        return {
            "station_id": self._defaults.get("station_id", "TIDAL-BILATERAL-01"),
            "snapshot": snap.to_dict(),
            "fence": self._fence.to_dict(),
            "candidate_queue": self._candidate_queue.counts(),
            "recent_events": self._ledger.list_audit_events(limit=10),
        }

    def publish_rule(
        self,
        *,
        rule_version: str,
        ebb_head_scale: float = 1.0,
        flood_head_scale: float = 0.94,
        min_active_head_m: float = 1.15,
        min_gate_opening_pct: float = 8.0,
        cavitation_limit: float = 0.72,
        expected_lock_rev: int | None = None,
    ) -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        rule = TideTableRule(
            rule_version=rule_version, lock_rev=rev + 1,
            ebb_head_scale=ebb_head_scale, flood_head_scale=flood_head_scale,
            min_active_head_m=min_active_head_m, min_gate_opening_pct=min_gate_opening_pct,
            cavitation_limit=cavitation_limit, variance_floor=float(self._defaults.get("variance_floor", 1e-9)),
        )
        updated = self._ledger.publish_rule_version(rule, expected_lock_rev=rev)
        self._sync_fence()
        return {"published": True, "snapshot": updated.to_dict(), "fence": self._fence.to_dict()}

    def ingest_and_step(
        self,
        records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]],
        *,
        shard_id: str,
        idempotency_key: str,
        expected_lock_rev: int | None = None,
        cutoff_ts_ms: int | None = None,
        auto_rollback_on_drift: bool = False,
        fallback_rule_version: str | None = None,
        force_admit: bool = False,
    ) -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        self._sync_fence()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        intake = ingest_telemetry_batch(records, cutoff_ts_ms=cutoff_ts_ms)

        intake_counts = {
            "accepted_count": intake.accepted_count(),
            "future_quarantined_count": intake.quarantine_count(),
            "malformed_rejected_count": intake.rejected_count(),
        }
        admission_report = None
        admission_dict: dict[str, Any] | None = None
        working_records: Iterable[TurbineTelemetryRecord] = intake.accepted

        if not force_admit and self._admission_policy.enabled:
            admission_report = admit_batch(
                intake.accepted,
                snap.active_rule,
                self._admission_policy,
                shard_id=shard_id,
                idempotency_key=idempotency_key,
            )
            self._candidate_queue.add_many(admission_report.candidate_items)
            admission_dict = admission_report.to_dict(
                candidate_limit=self._admission_policy.report_candidate_limit
            )
            queue_snapshot = self._candidate_queue.snapshot(
                limit=self._admission_policy.report_candidate_limit
            )

            # 空批（整片平潮 / 全空槽 / 全部低于工况门限）：不写出力、不步模型、
            # 不提交分片、不推进 lock_rev，只留一条审计痕迹。
            if admission_report.decision == DECISION_EMPTY:
                self._ledger.log_admission_audit(
                    "ADMISSION_EMPTY_BATCH",
                    snap.active_rule.rule_version,
                    snap.lock_rev,
                    {
                        "shard_id": shard_id,
                        "idempotency_key": idempotency_key,
                        "empty_kind": admission_report.empty_kind,
                        "empty_reasons": admission_report.empty_reasons,
                        "total_records": admission_report.total_records,
                        "scan_elapsed_ms": admission_report.scan_elapsed_ms,
                    },
                )
                empty_summary = accumulator_to_summary(
                    empty_accumulator(snap.active_rule.rule_version),
                    variance_floor=snap.active_rule.variance_floor,
                )
                return {
                    "committed": False,
                    "admitted": False,
                    "deduplicated": False,
                    "commit_id": None,
                    "admission_decision": DECISION_EMPTY,
                    "admission": admission_dict,
                    "candidate_queue": queue_snapshot,
                    "shard_id": shard_id,
                    "lock_rev": snap.lock_rev,
                    "skipped_reason": "empty_batch",
                    **intake_counts,
                    "admitted_active_count": 0,
                    "candidate_count": 0,
                    "attenuated_units": [],
                    "summary": empty_summary.to_dict(),
                    "steps": [],
                    "drift_assessments": [],
                    "model_state": snap.model_state.to_dict(),
                }

            # 整批有效读数都是解释不了的跳变、没有连贯核心：全部进候补，
            # 当前版本不接收失真片段，避免后续潮段被带偏。
            if admission_report.decision == DECISION_DEFERRED or not admission_report.is_committable:
                self._ledger.log_admission_audit(
                    "ADMISSION_DEFERRED",
                    snap.active_rule.rule_version,
                    snap.lock_rev,
                    {
                        "shard_id": shard_id,
                        "idempotency_key": idempotency_key,
                        "candidate_count": admission_report.candidate_count,
                        "active_count": admission_report.active_count,
                        "phase_scopes": [scope.to_dict() for scope in admission_report.phase_scopes],
                        "scan_elapsed_ms": admission_report.scan_elapsed_ms,
                    },
                )
                empty_summary = accumulator_to_summary(
                    empty_accumulator(snap.active_rule.rule_version),
                    variance_floor=snap.active_rule.variance_floor,
                )
                return {
                    "committed": False,
                    "admitted": False,
                    "deduplicated": False,
                    "commit_id": None,
                    "admission_decision": DECISION_DEFERRED,
                    "admission": admission_dict,
                    "candidate_queue": queue_snapshot,
                    "shard_id": shard_id,
                    "lock_rev": snap.lock_rev,
                    "skipped_reason": "unexplainable_jumps_only",
                    **intake_counts,
                    "admitted_active_count": 0,
                    "candidate_count": admission_report.candidate_count,
                    "attenuated_units": [],
                    "summary": empty_summary.to_dict(),
                    "steps": [],
                    "drift_assessments": [],
                    "model_state": snap.model_state.to_dict(),
                }

            # admitted / partial：只把划定的受理范围（连贯读数 + 被掩码行）送入
            # 既有归约/步进/提交链路；跳变记录已在候补队列中。
            working_records = admission_report.admitted_records
        else:
            queue_snapshot = self._candidate_queue.snapshot(
                limit=self._admission_policy.report_candidate_limit
            )

        attenuated, outlier_units = attenuate_cavitation_outliers(working_records, snap.active_rule.cavitation_limit)

        phase_accs, step_reports, drift_assessments = [], [], []
        current_state = snap.model_state
        for phase in ("ebb", "flood"):
            phase_recs = slice_by_tidal_phase(attenuated, phase)
            if not phase_recs:
                continue
            mask_rep = apply_slack_tide_mask(phase_recs, snap.active_rule)
            phase_acc = fold_masked_samples(mask_rep.samples, rule_version=snap.active_rule.rule_version, tidal_phase=phase)
            phase_summary = accumulator_to_summary(phase_acc, variance_floor=snap.active_rule.variance_floor)
            assessment = assess_drift_and_fence(phase_recs, phase_summary, current_state, self._fence, self._policy)
            drift_assessments.append(assessment.to_dict())
            if auto_rollback_on_drift and assessment.rollback_recommended and fallback_rule_version:
                rb = self.rollback_version(fallback_rule_version, expected_lock_rev=rev, reason="auto_cavitation_drift_rollback")
                return {"committed": False, "auto_rolled_back": True, "drift_assessment": assessment.to_dict(), "rollback": rb}
            step_out = step_bidirectional_efficiency(current_state, phase_summary, self._stepper_cfg)
            current_state = step_out.next_state
            phase_accs.append(phase_acc)
            step_reports.append({
                "tidal_phase": phase, "prediction_mw": round(step_out.prediction_mw, 6),
                "residual_mw": round(step_out.residual_mw, 6), "effective_lr": round(step_out.effective_lr, 6),
                "skipped_reason": step_out.skipped_reason,
            })

        combined_acc = (
            fold_shards_tree(phase_accs, rule_version=snap.active_rule.rule_version)
            if phase_accs
            else fold_masked_samples(apply_slack_tide_mask(attenuated, snap.active_rule).samples, rule_version=snap.active_rule.rule_version)
        )
        combined_summary = accumulator_to_summary(combined_acc, variance_floor=snap.active_rule.variance_floor)
        commit_out = self._ledger.commit_shard_and_checkpoint(
            shard_id=shard_id, idempotency_key=idempotency_key,
            accumulator=combined_acc, summary=combined_summary, next_state=current_state, expected_lock_rev=rev,
        )
        self._sync_fence()
        return {
            "committed": True, "deduplicated": commit_out.deduplicated, "commit_id": commit_out.commit_id,
            "shard_id": commit_out.shard_id, "lock_rev": commit_out.lock_rev,
            **intake_counts, "attenuated_units": outlier_units,
            "summary": combined_summary.to_dict(), "steps": step_reports,
            "drift_assessments": drift_assessments, "model_state": commit_out.model_state.to_dict(),
            "admission_decision": admission_report.decision if admission_report is not None else "bypassed",
            "admission": admission_dict,
            "candidate_queue": self._candidate_queue.counts() if admission_report is None else queue_snapshot,
            "admitted_active_count": admission_report.admitted_active_count if admission_report is not None else combined_summary.active_count,
            "candidate_count": admission_report.candidate_count if admission_report is not None else 0,
        }

    def retract_shard(self, shard_id: str, *, expected_lock_rev: int | None = None, reason: str = "late_retraction") -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        out = self._ledger.retract_shard(shard_id, expected_lock_rev=rev, reason=reason)
        self._sync_fence()
        return {
            "retracted_shard_id": out.retracted_shard_id, "rule_version": out.rule_version,
            "lock_rev": out.lock_rev, "remaining_shard_count": out.remaining_shard_count,
            "recomputed_summary": out.recomputed_summary.to_dict(),
        }

    def rollback_version(self, target_rule_version: str, *, expected_lock_rev: int | None = None, reason: str = "manual_rollback") -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        rb = self._ledger.rollback_to_version(target_rule_version, expected_lock_rev=rev, reason=reason)
        self._fence = record_rollback_fence(
            self._fence, rb.fenced_versions, rb.restored_rule.rule_version, rb.lock_rev, rb.quarantined_shards,
        )
        rebased = rebase_state_for_version(rb.restored_state, rb.restored_rule.rule_version, rb.lock_rev, reset_weights=False)
        return {"rolled_back": True, "rollback": rb.to_dict(), "rebased_state": rebased.to_dict(), "fence": self._fence.to_dict()}

    def run_demo_workflow(self) -> dict[str, Any]:
        stream = build_synthetic_tidal_stream(60, rule_seed=19, include_slack=True, include_future_leak=True)
        cutoff = stream[-2].ts_ms
        intake = ingest_telemetry_batch(stream, cutoff_ts_ms=cutoff)
        rule = self._ledger.get_active_snapshot().active_rule
        return {
            "station_id": self._defaults.get("station_id"),
            "parity": verify_five_way_parity(intake.accepted, rule, micro_batch_size=6).to_dict(),
            "ingest_result": self.ingest_and_step(stream, shard_id="demo-cycle-01", idempotency_key="demo-cycle-01-k1", cutoff_ts_ms=cutoff),
            "rollback_isolation": verify_rollback_isolation(":memory:").to_dict(),
        }

    def run_fault_replay(self) -> dict[str, Any]:
        rollback_probe = verify_rollback_isolation(":memory:")
        parity_probe = verify_five_way_parity(
            build_synthetic_tidal_stream(48, rule_seed=23, include_slack=True),
            TideTableRule(rule_version="tide-v1.0", lock_rev=1), micro_batch_size=4,
        )
        res_a = self.ingest_and_step(build_synthetic_tidal_stream(20, rule_seed=3), shard_id="replay-a", idempotency_key="replay-a-1")
        res_b = self.ingest_and_step(build_synthetic_tidal_stream(20, rule_seed=11), shard_id="replay-b", idempotency_key="replay-b-1")
        retract_res = self.retract_shard("replay-b", expected_lock_rev=res_b["lock_rev"], reason="late_fault_retract")
        return {
            "passed": bool(rollback_probe.passed and parity_probe.passed and retract_res["remaining_shard_count"] == 1),
            "rollback_isolation": rollback_probe.to_dict(), "parity_probe": parity_probe.to_dict(),
            "shard_a_commit": res_a["commit_id"], "retraction": retract_res,
        }

    def run_bench(self, items: int = 400) -> dict[str, Any]:
        return run_linear_bench_probe(items).to_dict()

    def run_admission_demo(self) -> dict[str, Any]:
        """End-to-end admission walkthrough: empty batch, clean spring tide, jump split."""
        base_ts = 1733700000000

        def _rec(
            idx: int,
            *,
            phase: str = "ebb",
            unit: str = "BULB-01",
            head_net: float = 4.3,
            gate: float = 70.0,
            power: float | None = None,
            cav: float = 0.25,
            weight: float = 1.0,
            status: str = "active",
            hu: float | None = None,
            hd: float | None = None,
        ) -> TurbineTelemetryRecord:
            upstream = head_net if hu is None else hu
            downstream = 2.1 if hd is None else hd
            if hu is None and hd is None:
                upstream = downstream + head_net
            return TurbineTelemetryRecord(
                unit_id=unit,
                ts_ms=base_ts + idx * 1000,
                record_seq=idx,
                shard_id=f"adm-{phase}-s1",
                tidal_phase=phase,
                head_upstream_m=round(upstream, 6),
                head_downstream_m=round(downstream, 6),
                blade_pitch_deg=14.0,
                gate_opening_pct=gate,
                runner_rpm=75.0,
                power_mw=round(6.9 * head_net * (gate / 100.0), 6) if power is None else power,
                cavitation_index=cav,
                unit_weight=weight,
                status=status,
            )

        # 1a) 整片平潮批次：全部 slack 平潮记录，必须空转。
        flat_tide_batch = [
            _rec(i, phase="slack", status="slack", head_net=0.15, gate=2.0, power=0.0, weight=1.0)
            for i in range(6)
        ]
        flat_res = self.ingest_and_step(
            flat_tide_batch, shard_id="adm-demo-flat-tide", idempotency_key="adm-demo-flat-k1",
        )
        # 1b) 全空槽批次：维护/padding 零权重哨兵（含极端水头/出力噪声），必须空转。
        empty_tank_batch = [
            _rec(100 + i, phase="ebb", status="padding", head_net=999.0, gate=0.0,
                 power=500.0, weight=0.0, hu=999.0, hd=0.0)
            for i in range(4)
        ]
        tank_res = self.ingest_and_step(
            empty_tank_batch, shard_id="adm-demo-empty-tank", idempotency_key="adm-demo-tank-k1",
        )
        rev_after_empty = self._ledger.get_active_snapshot().lock_rev

        # 2) 真实连续的大潮读数：水头平滑抬升、出力随水头/开度一致变化，准入当前版本。
        big_tide = [
            _rec(i, head_net=round(2.2 + i * 0.32, 4), gate=round(60.0 + i * 0.9, 3))
            for i in range(24)
        ]
        big_res = self.ingest_and_step(
            big_tide, shard_id="adm-demo-big-tide", idempotency_key="adm-demo-big-k1",
        )
        rev_after_big = self._ledger.get_active_snapshot().lock_rev

        # 3) 同一连续潮段中混入一条解释不了的出力跳变：连贯核心入版，跳变进候补。
        mixed = list(big_tide)
        spike_idx = 10
        clean_spike_ref = big_tide[spike_idx]
        spike = _rec(
            spike_idx,
            head_net=clean_spike_ref.head_upstream_m - clean_spike_ref.head_downstream_m,
            gate=clean_spike_ref.gate_opening_pct,
            power=132.0,
            cav=0.24,
        )
        mixed[spike_idx] = spike
        mixed_res = self.ingest_and_step(
            mixed, shard_id="adm-demo-mixed-jump", idempotency_key="adm-demo-mixed-k1",
        )
        rev_after_mixed = self._ledger.get_active_snapshot().lock_rev

        def _brief(res: dict[str, Any]) -> dict[str, Any]:
            return {
                "committed": res["committed"],
                "admission_decision": res.get("admission_decision"),
                "empty_kind": (res.get("admission") or {}).get("empty_kind"),
                "lock_rev": res["lock_rev"],
                "accepted_count": res["accepted_count"],
                "admitted_active_count": res.get("admitted_active_count"),
                "candidate_count": res.get("candidate_count"),
                "skipped_reason": res.get("skipped_reason"),
                "summary_power_mean": res["summary"].get("power_mean"),
                "summary_active_count": res["summary"].get("active_count"),
            }

        return {
            "station_id": self._defaults.get("station_id", "TIDAL-BILATERAL-01"),
            "flat_tide_batch": _brief(flat_res),
            "empty_tank_batch": _brief(tank_res),
            "big_tide": _brief(big_res),
            "mixed_jump": _brief(mixed_res),
            "lock_rev_progression": {
                "bootstrap": 1,
                "after_empty_batches": rev_after_empty,
                "after_big_tide": rev_after_big,
                "after_mixed": rev_after_mixed,
            },
            "candidate_queue": self.list_candidates(limit=20),
            "expectations": {
                "empty_batches_did_not_advance_rev": rev_after_empty == 1,
                "flat_tide_classified_empty": flat_res.get("admission_decision") == "empty",
                "empty_tank_classified_empty": tank_res.get("admission_decision") == "empty",
                "big_tide_committed": bool(big_res["committed"]),
                "mixed_split_one_candidate": mixed_res.get("candidate_count") == 1,
                "candidate_is_spike_ts": (
                    mixed_res.get("admission", {}).get("candidates", [{}])[0].get("ts_ms")
                    == base_ts + spike_idx * 1000
                ),
            },
        }

from __future__ import annotations

import contextlib
import io
import json
import time
import unittest

from tidal_turbine_revert.batch_admission import (
    AdmissionPolicy,
    CandidateQueue,
    DECISION_ADMITTED,
    DECISION_EMPTY,
    DECISION_PARTIAL,
    EMPTY_KIND_FLAT_TIDE,
    EMPTY_KIND_EMPTY_TANK,
    EMPTY_KIND_NO_RECORDS,
    CandidateItem,
    admit_batch,
)
from tidal_turbine_revert.coordinator import TidalStationCoordinator
from tidal_turbine_revert.cli import main as cli_main
from tidal_turbine_revert.http_api import TidalRouter
from tidal_turbine_revert.slack_tide_mask import TideTableRule
from tidal_turbine_revert.sluice_head_feed import (
    TurbineTelemetryRecord,
    build_synthetic_tidal_stream,
)

RULE = TideTableRule(rule_version="tide-v1.0", lock_rev=1)
BASE_TS = 1733700000000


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
    shard: str | None = None,
    ts: int | None = None,
) -> TurbineTelemetryRecord:
    downstream = 2.1
    upstream = downstream + head_net
    return TurbineTelemetryRecord(
        unit_id=unit,
        ts_ms=BASE_TS + idx * 1000 if ts is None else ts,
        record_seq=idx,
        shard_id=shard or f"{phase}-s1",
        tidal_phase=phase,
        head_upstream_m=round(upstream, 6),
        head_downstream_m=downstream,
        blade_pitch_deg=14.0,
        gate_opening_pct=gate,
        runner_rpm=75.0 if status == "active" else 0.0,
        power_mw=round(6.9 * head_net * (gate / 100.0), 6) if power is None else power,
        cavitation_index=cav,
        unit_weight=weight,
        status=status,
    )


def _smooth_big_tide(n: int = 24) -> list[TurbineTelemetryRecord]:
    """Smooth spring-tide ramp: head rises continuously, power follows head*gate."""
    return [
        _rec(i, head_net=round(2.2 + i * 0.32, 4), gate=round(60.0 + i * 0.9, 3))
        for i in range(n)
    ]


class TestAdmissionDetector(unittest.TestCase):
    def test_synthetic_streams_never_false_reject(self) -> None:
        for seed, count in (
            (3, 10), (5, 12), (11, 20), (3, 20), (14, 45),
            (17, 60), (19, 60), (23, 48), (2611, 500),
        ):
            stream = build_synthetic_tidal_stream(count, rule_seed=seed, include_slack=True)
            report = admit_batch(stream, RULE, AdmissionPolicy(), shard_id="s", idempotency_key="k")
            self.assertEqual(
                report.candidate_count, 0,
                msg=f"seed={seed} n={count} candidates={[c.reasons for c in report.candidate_items]}",
            )
            self.assertEqual(report.decision, DECISION_ADMITTED)
            self.assertGreater(report.admitted_active_count, 0)

    def test_smooth_continuous_big_tide_admitted(self) -> None:
        report = admit_batch(_smooth_big_tide(), RULE)
        self.assertEqual(report.decision, DECISION_ADMITTED)
        self.assertEqual(report.candidate_count, 0)
        self.assertEqual(report.admitted_active_count, 24)

    def test_isolated_power_jump_goes_to_candidates_and_core_stays_admitted(self) -> None:
        batch = [_rec(i) for i in range(12)]
        batch[6] = _rec(6, power=99.0)
        report = admit_batch(batch, RULE, shard_id="mixed", idempotency_key="k")
        self.assertEqual(report.decision, DECISION_PARTIAL)
        self.assertEqual(report.candidate_count, 1)
        candidate = report.candidate_items[0]
        self.assertEqual(candidate.ts_ms, BASE_TS + 6000)
        self.assertEqual(candidate.record.power_mw, 99.0)
        self.assertTrue(any("power_relation_break" in r for r in candidate.reasons))
        self.assertEqual(report.admitted_active_count, 11)
        # The spike record is excluded from the admitted scope.
        admitted_keys = {r.canonical_key() for r in report.admitted_records}
        self.assertNotIn(candidate.record.canonical_key(), admitted_keys)

    def test_moderate_power_jump_is_still_caught(self) -> None:
        # Physics-consistent baseline power is ~20.77 MW; a ~2.3x unexplained
        # output jump (48 MW) must be queued even without a head change.
        batch = [_rec(i) for i in range(12)]
        batch[6] = _rec(6, power=48.0)
        report = admit_batch(batch, RULE)
        self.assertEqual(report.decision, DECISION_PARTIAL)
        self.assertEqual(report.candidate_count, 1)
        self.assertTrue(any("power_relation_break" in r for r in report.candidate_items[0].reasons))

    def test_head_spike_with_flat_power_flagged(self) -> None:
        batch = [_rec(i) for i in range(12)]
        batch[5] = _rec(5, head_net=19.0, power=6.0)  # H = 22 - 2 = 20 m
        report = admit_batch(batch, RULE)
        self.assertEqual(report.candidate_count, 1)
        self.assertTrue(any("head_discontinuity" in r for r in report.candidate_items[0].reasons))

    def test_jump_at_any_position_is_attributed_to_the_jump_only(self) -> None:
        for pos in (0, 1, 10, 11):
            batch = [_rec(i) for i in range(12)]
            batch[pos] = _rec(pos, power=120.0)
            report = admit_batch(batch, RULE)
            flagged_idx = {(c.ts_ms - BASE_TS) // 1000 for c in report.candidate_items}
            self.assertEqual(flagged_idx, {pos}, msg=f"position {pos} flagged {flagged_idx}")

    def test_bad_segment_recorded_as_candidates_without_collateral(self) -> None:
        batch = [_rec(i) for i in range(12)]
        for pos in (5, 6, 7):
            batch[pos] = _rec(pos, head_net=22.0, power=60.0, cav=0.25)
        report = admit_batch(batch, RULE)
        flagged = {(c.ts_ms - BASE_TS) // 1000 for c in report.candidate_items}
        self.assertEqual(flagged, {5, 6, 7})

    def test_cavitation_co_located_jump_is_explained_and_kept(self) -> None:
        batch = [_rec(i) for i in range(12)]
        batch[6] = _rec(6, head_net=19.0, power=60.0, cav=1.45)
        report = admit_batch(batch, RULE)
        self.assertEqual(report.candidate_count, 0)
        self.assertEqual(report.cavitation_explained_count, 1)
        self.assertEqual(report.decision, DECISION_ADMITTED)
        # Neighbouring clean rows are not collateralized by the cavitation row.
        self.assertEqual(report.admitted_active_count, 12)

    def test_all_slack_batch_is_empty_flat_tide(self) -> None:
        batch = [
            _rec(i, phase="slack", status="slack", head_net=0.15, gate=2.0, power=0.0, weight=1.0)
            for i in range(8)
        ]
        report = admit_batch(batch, RULE)
        self.assertEqual(report.decision, DECISION_EMPTY)
        self.assertEqual(report.empty_kind, EMPTY_KIND_FLAT_TIDE)
        self.assertEqual(report.active_count, 0)
        self.assertEqual(report.candidate_count, 0)

    def test_all_empty_tank_sentinels_is_empty_tank(self) -> None:
        batch = [
            _rec(i, phase="ebb", status="padding", head_net=999.0, gate=0.0,
                 power=500.0, weight=0.0)
            for i in range(8)
        ]
        report = admit_batch(batch, RULE)
        self.assertEqual(report.decision, DECISION_EMPTY)
        self.assertEqual(report.empty_kind, EMPTY_KIND_EMPTY_TANK)

    def test_closed_gate_batch_is_empty_below_threshold(self) -> None:
        batch = [_rec(i, gate=3.0, power=88.0) for i in range(6)]
        report = admit_batch(batch, RULE)
        self.assertEqual(report.decision, DECISION_EMPTY)
        self.assertIn("gate:closed", report.empty_reasons)

    def test_empty_input(self) -> None:
        report = admit_batch([], RULE)
        self.assertEqual(report.decision, DECISION_EMPTY)
        self.assertEqual(report.empty_kind, EMPTY_KIND_NO_RECORDS)

    def test_shuffle_is_deterministic(self) -> None:
        import random

        batch = [_rec(i) for i in range(12)]
        batch[6] = _rec(6, power=99.0)
        shuffled = list(batch)
        random.Random(2026).shuffle(shuffled)
        first = admit_batch(batch, RULE, shard_id="s", idempotency_key="k")
        second = admit_batch(shuffled, RULE, shard_id="s", idempotency_key="k")
        self.assertEqual(first.decision, second.decision)
        self.assertEqual(
            [c.candidate_id for c in first.candidate_items],
            [c.candidate_id for c in second.candidate_items],
        )
        self.assertEqual(first.candidate_keys(), second.candidate_keys())

    def test_policy_from_defaults(self) -> None:
        policy = AdmissionPolicy.from_defaults({"admission_head_spike_abs_m": 9.0, "admission_enabled": False})
        self.assertFalse(policy.enabled)
        self.assertEqual(policy.head_spike_abs_m, 9.0)
        fallback = AdmissionPolicy.from_defaults({})
        self.assertEqual(fallback.head_spike_abs_m, AdmissionPolicy().head_spike_abs_m)


class TestCandidateQueue(unittest.TestCase):
    def _item(self, cid: str, seq: int = 1) -> CandidateItem:
        record = _rec(seq, shard="q-s1")
        return CandidateItem(
            candidate_id=cid, shard_id="q-s1", idempotency_key="k", unit_id=record.unit_id,
            ts_ms=record.ts_ms, record_seq=record.record_seq, tidal_phase="ebb",
            reasons=("power_spike",), anomaly_score=1.0, cavitation_index=0.25,
            record=record, created_at_ms=BASE_TS,
        )

    def test_add_dedupe_promote_discard_and_snapshot(self) -> None:
        queue = CandidateQueue(max_items=10)
        self.assertTrue(queue.add(self._item("C1")))
        self.assertFalse(queue.add(self._item("C1")))
        self.assertEqual(queue.add_many([self._item("C2"), self._item("C3")]), 2)
        self.assertEqual(queue.counts()["pending"], 3)

        promoted = queue.promote(["C1"])
        self.assertEqual([item.candidate_id for item in promoted], ["C1"])
        self.assertEqual(queue.counts()["promoted"], 1)
        self.assertEqual(len(queue.pending()), 2)

        self.assertEqual(queue.discard(["C2"]), 1)
        self.assertEqual(queue.counts()["discarded"], 1)
        snap = queue.snapshot()
        self.assertEqual([c["candidate_id"] for c in snap["candidates"]], ["C3"])

    def test_bounded_eviction_keeps_memory_capped(self) -> None:
        queue = CandidateQueue(max_items=3)
        for i in range(5):
            queue.add(self._item(f"C{i}", seq=i + 1))
        counts = queue.counts()
        self.assertEqual(counts["total"], 3)
        self.assertEqual([item.candidate_id for item in queue.all_items()], ["C2", "C3", "C4"])


class TestCoordinatorAdmissionEntry(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = TidalStationCoordinator.from_defaults(":memory:")

    def tearDown(self) -> None:
        self.coordinator.close()

    def test_all_slack_batch_does_not_move_output_model_or_version(self) -> None:
        state_before = self.coordinator.get_state()
        self.assertEqual(state_before["snapshot"]["lock_rev"], 1)
        epoch_before = state_before["snapshot"]["model_state"]["epoch_seq"]

        batch = [
            _rec(i, phase="slack", status="slack", head_net=0.15, gate=2.0, power=0.0)
            for i in range(10)
        ]
        result = self.coordinator.ingest_and_step(
            batch, shard_id="slack-batch", idempotency_key="slack-k1",
        )
        self.assertFalse(result["committed"])
        self.assertEqual(result["admission_decision"], DECISION_EMPTY)
        self.assertEqual(result["lock_rev"], 1)
        self.assertEqual(result["summary"]["active_count"], 0)
        self.assertEqual(result["steps"], [])

        state_after = self.coordinator.get_state()
        self.assertEqual(state_after["snapshot"]["lock_rev"], 1)
        self.assertEqual(state_after["snapshot"]["committed_shard_count"], 0)
        self.assertEqual(state_after["snapshot"]["model_state"]["epoch_seq"], epoch_before)
        event_types = [e["event_type"] for e in state_after["recent_events"]]
        self.assertIn("ADMISSION_EMPTY_BATCH", event_types)
        # No shard commit row was written for the empty batch.
        self.assertEqual(
            self.coordinator._ledger._conn.execute(
                "SELECT COUNT(*) FROM shard_commits WHERE shard_id = ?;", ("slack-batch",)
            ).fetchone()[0],
            0,
        )

    def test_all_empty_tank_batch_does_not_advance_version(self) -> None:
        batch = [
            _rec(i, phase="ebb", status="maintenance", head_net=1200.0, gate=0.0,
                 power=900.0, weight=0.0)
            for i in range(6)
        ]
        result = self.coordinator.ingest_and_step(
            batch, shard_id="tank-batch", idempotency_key="tank-k1",
        )
        self.assertFalse(result["committed"])
        self.assertEqual(result["admission_decision"], DECISION_EMPTY)
        self.assertEqual(result["admission"]["empty_kind"], EMPTY_KIND_EMPTY_TANK)
        self.assertEqual(self.coordinator.get_state()["snapshot"]["lock_rev"], 1)

    def test_empty_list_is_noop(self) -> None:
        result = self.coordinator.ingest_and_step(
            [], shard_id="empty-list", idempotency_key="empty-list-k",
        )
        self.assertFalse(result["committed"])
        self.assertEqual(result["admission_decision"], DECISION_EMPTY)
        self.assertEqual(self.coordinator.get_state()["snapshot"]["lock_rev"], 1)

    def test_clean_big_tide_enters_current_version_and_steps_model(self) -> None:
        result = self.coordinator.ingest_and_step(
            _smooth_big_tide(), shard_id="big-tide", idempotency_key="big-tide-k1",
        )
        self.assertTrue(result["committed"])
        self.assertFalse(result["deduplicated"])
        self.assertEqual(result["admission_decision"], DECISION_ADMITTED)
        self.assertEqual(result["candidate_count"], 0)
        self.assertEqual(result["lock_rev"], 2)
        self.assertEqual(result["summary"]["active_count"], 24)
        self.assertEqual(len(result["steps"]), 1)  # single ebb phase
        self.assertEqual(result["model_state"]["epoch_seq"], 1)
        state = self.coordinator.get_state()
        self.assertEqual(state["snapshot"]["lock_rev"], 2)
        self.assertEqual(state["snapshot"]["committed_shard_count"], 1)

    def test_mixed_batch_splits_jump_into_queue_and_commits_coherent_core(self) -> None:
        batch = _smooth_big_tide(24)
        batch[10] = _rec(10, head_net=batch[10].head_upstream_m - batch[10].head_downstream_m,
                         gate=batch[10].gate_opening_pct, power=132.0, cav=0.24)
        result = self.coordinator.ingest_and_step(
            batch, shard_id="mixed-batch", idempotency_key="mixed-k1",
        )
        self.assertTrue(result["committed"])
        self.assertEqual(result["admission_decision"], DECISION_PARTIAL)
        self.assertEqual(result["candidate_count"], 1)
        self.assertEqual(result["admitted_active_count"], 23)
        self.assertEqual(result["summary"]["active_count"], 23)
        self.assertEqual(result["lock_rev"], 2)  # bootstrap rev 1 -> one commit

        queue = self.coordinator.list_candidates()
        self.assertEqual(queue["counts"]["pending"], 1)
        candidate = queue["candidates"][0]
        self.assertEqual(candidate["ts_ms"], BASE_TS + 10_000)
        self.assertEqual(candidate["record"]["power_mw"], 132.0)

        # Idempotent replay of the same mixed payload is deduplicated at the ledger.
        replay = self.coordinator.ingest_and_step(
            batch, shard_id="mixed-batch", idempotency_key="mixed-k1",
        )
        self.assertTrue(replay["deduplicated"])
        # The queue deduplicates the same candidate id on replay.
        self.assertEqual(self.coordinator.list_candidates()["counts"]["pending"], 1)

    def test_cavitation_event_is_admitted_and_attenuated(self) -> None:
        batch = [_rec(i) for i in range(12)]
        batch[6] = _rec(6, head_net=19.0, power=60.0, cav=1.45)
        result = self.coordinator.ingest_and_step(
            batch, shard_id="cav-batch", idempotency_key="cav-k1",
        )
        self.assertTrue(result["committed"])
        self.assertEqual(result["candidate_count"], 0)
        self.assertIn("BULB-01", result["attenuated_units"])  # cavitation row unit

    def test_candidate_review_promote_and_reingest_loop(self) -> None:
        batch = _smooth_big_tide(12)
        batch[6] = _rec(6, head_net=batch[6].head_upstream_m - batch[6].head_downstream_m,
                        gate=batch[6].gate_opening_pct, power=200.0)
        mixed = self.coordinator.ingest_and_step(
            batch, shard_id="review-mixed", idempotency_key="review-mixed-k",
        )
        cid = mixed["candidate_queue"]["candidates"][0]["candidate_id"]

        review = self.coordinator.review_candidates("promote", [cid])
        self.assertEqual(review["changed"], 1)
        self.assertEqual(self.coordinator.list_candidates(status="promoted")["counts"]["promoted"], 1)

        reingested = self.coordinator.ingest_candidates(
            [cid], shard_id="candidate-replay", idempotency_key="candidate-replay-k",
        )
        self.assertTrue(reingested["committed"])
        self.assertEqual(reingested["summary"]["active_count"], 1)
        self.assertEqual(self.coordinator.list_candidates(status="promoted")["counts"]["promoted"], 1)

        with self.assertRaises(Exception):
            self.coordinator.ingest_candidates(["CAND-MISSING"], shard_id="x", idempotency_key="y")

    def test_discard_candidates(self) -> None:
        batch = [_rec(i) for i in range(10)]
        batch[4] = _rec(4, power=150.0)
        result = self.coordinator.ingest_and_step(
            batch, shard_id="discard-mixed", idempotency_key="discard-k",
        )
        cid = result["candidate_queue"]["candidates"][0]["candidate_id"]
        review = self.coordinator.review_candidates("discard", [cid])
        self.assertEqual(review["changed"], 1)
        self.assertEqual(self.coordinator.list_candidates(status="pending")["counts"]["pending"], 0)
        self.assertEqual(self.coordinator.list_candidates(status="discarded")["counts"]["discarded"], 1)


class TestAdmissionHttpRoutes(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = TidalStationCoordinator.from_defaults(":memory:")
        self.router = TidalRouter(self.coordinator)

    def tearDown(self) -> None:
        self.coordinator.close()

    def _post(self, path: str, payload: dict) -> tuple[int, dict]:
        return self.router.dispatch(
            "POST", path, json.dumps(payload).encode("utf-8"),
        )

    def test_routes_inventory_includes_candidate_endpoints(self) -> None:
        code, routes = self.router.dispatch("GET", "/routes")
        self.assertEqual(code, 200)
        paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/v1/tidal/candidates", paths)
        self.assertIn("/api/v1/tidal/candidates/review", paths)
        self.assertIn("/api/v1/tidal/candidates/ingest", paths)

    def test_http_all_slack_ingest_is_200_noop_and_health_rev_unchanged(self) -> None:
        records = [
            _rec(i, phase="slack", status="slack", head_net=0.1, gate=1.0, power=0.0).to_dict()
            for i in range(6)
        ]
        code, body = self._post("/api/v1/tidal/ingest", {
            "shard_id": "http-slack", "idempotency_key": "http-slack-k", "records": records,
        })
        self.assertEqual(code, 200)
        self.assertFalse(body["committed"])
        self.assertEqual(body["admission_decision"], DECISION_EMPTY)

        hc, health = self.router.dispatch("GET", "/healthz")
        self.assertEqual(hc, 200)
        self.assertEqual(health["lock_rev"], 1)

    def test_http_candidate_list_review_and_reingest(self) -> None:
        batch = _smooth_big_tide(12)
        batch[6] = _rec(6, head_net=batch[6].head_upstream_m - batch[6].head_downstream_m,
                        gate=batch[6].gate_opening_pct, power=180.0)
        code, body = self._post("/api/v1/tidal/ingest", {
            "shard_id": "http-mixed", "idempotency_key": "http-mixed-k",
            "records": [r.to_dict() for r in batch],
        })
        self.assertEqual(code, 200, msg=body)
        self.assertEqual(body["candidate_count"], 1)
        cid = body["candidate_queue"]["candidates"][0]["candidate_id"]

        code, listed = self.router.dispatch("GET", "/api/v1/tidal/candidates?limit=10")
        self.assertEqual(code, 200)
        self.assertEqual(listed["counts"]["pending"], 1)
        self.assertEqual(listed["candidates"][0]["candidate_id"], cid)

        code, reviewed = self._post("/api/v1/tidal/candidates/review", {
            "action": "promote", "candidate_ids": [cid],
        })
        self.assertEqual(code, 200, msg=reviewed)
        self.assertEqual(reviewed["changed"], 1)

        code, reingested = self._post("/api/v1/tidal/candidates/ingest", {
            "candidate_ids": [cid], "shard_id": "http-cand-replay",
            "idempotency_key": "http-cand-replay-k",
        })
        self.assertEqual(code, 200, msg=reingested)
        self.assertTrue(reingested["committed"])

        code, bad = self._post("/api/v1/tidal/candidates/review", {"action": "bogus"})
        self.assertEqual(code, 400)

    def test_http_missing_candidate_returns_404(self) -> None:
        code, body = self._post("/api/v1/tidal/candidates/ingest", {
            "candidate_ids": ["CAND-NOPE"], "shard_id": "s", "idempotency_key": "k",
        })
        self.assertEqual(code, 404, msg=body)


class TestAdmissionPerformanceGuardrails(unittest.TestCase):
    def test_large_clean_batch_admission_and_ingest_stay_fast(self) -> None:
        coordinator = TidalStationCoordinator.from_defaults(":memory:")
        try:
            records = build_synthetic_tidal_stream(20_000, rule_seed=2611, include_slack=True)
            started = time.perf_counter()
            result = coordinator.ingest_and_step(
                records, shard_id="perf-large", idempotency_key="perf-large-k",
            )
            elapsed = time.perf_counter() - started
            self.assertTrue(result["committed"])
            self.assertEqual(result["candidate_count"], 0)
            # Generous CI-safe upper bound; measured ~0.25s on the reference env.
            self.assertLess(elapsed, 15.0, msg=f"20k ingest took {elapsed:.2f}s")
        finally:
            coordinator.close()

    def test_admission_scan_linear_and_bounded_memory(self) -> None:
        import tracemalloc

        records = build_synthetic_tidal_stream(20_000, rule_seed=42, include_slack=True)
        tracemalloc.start()
        started = time.perf_counter()
        report = admit_batch(records, RULE, AdmissionPolicy())
        elapsed = time.perf_counter() - started
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        self.assertEqual(report.candidate_count, 0)
        self.assertLess(elapsed, 3.0, msg=f"admission scan took {elapsed:.2f}s")
        self.assertLess(peak / 1024 / 1024, 128.0, msg=f"peak traced {peak/1024/1024:.1f} MiB")


class TestAdmissionCli(unittest.TestCase):
    def test_admission_demo_cli_exit_zero_with_all_expectations(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["--db-path", ":memory:", "admission-demo"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(all(payload["expectations"].values()))
        self.assertEqual(payload["lock_rev_progression"]["after_empty_batches"], 1)
        self.assertEqual(payload["mixed_jump"]["candidate_count"], 1)

    def test_admission_bench_cli_reports_linear_probe(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["--db-path", ":memory:", "admission-bench", "--items", "1000"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["items"], 1000)
        self.assertEqual(payload["candidate_count"], 0)
        self.assertGreater(payload["throughput_items_per_sec"], 0.0)


if __name__ == "__main__":
    unittest.main()

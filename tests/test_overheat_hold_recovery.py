from __future__ import annotations

import io
import json
import os
import random
import tempfile
import unittest
from contextlib import redirect_stdout

from stenter_weft_accum.cli import main as cli_main
from stenter_weft_accum.http_api import StenterRouter
from stenter_weft_accum.overheat_hold_recovery import (
    DECISION_INSUFFICIENT,
    DECISION_RECOVERED,
    DECISION_STABLE,
    DECISION_UNSTABLE,
    DECISION_ZERO_FLUCTUATION,
    HOLD_GATE_MASK_REASON,
    HoldRecoveryPolicy,
    OverheatHoldArbiter,
    compute_chamber_stability,
)
from stenter_weft_accum.runner import StenterWeftRunner
from stenter_weft_accum.selvedge_pin_ingest import (
    PinFrameSample,
    SanitizedPinFrame,
    SelvedgePinIngestor,
    WatermarkPolicy,
)
from stenter_weft_accum.stenter_state_wal import (
    OptimisticLockError,
    StenterStateWALStore,
)

BASE_TS = 1_700_000_000_000
TARGET_MM = 1600.0


def _frame(lot: str, chamber: int, seq: int, ts: int, width: float, active: bool = True) -> SanitizedPinFrame:
    return SanitizedPinFrame(
        canonical_key=(lot, chamber, seq), lot_id=lot, chamber_idx=chamber, seq_no=seq,
        event_ts_ms=ts, width_mm=width if active else 0.0, weft_skew_deg=0.2 if active else 0.0,
        pin_tension_n=48.0 if active else 0.0, active=active,
        mask_reason="" if active else "seam_pad",
    )


def _sample(lot: str, chamber: int, seq: int, ts: int, width: float, seam: bool = False) -> PinFrameSample:
    return PinFrameSample(
        lot_id=lot, chamber_idx=chamber, seq_no=seq, event_ts_ms=ts,
        width_mm=width, weft_skew_deg=0.2, pin_tension_n=48.0, is_seam_pad=seam,
    )


def _batch_samples(lot: str, ts0: int, width_by_chamber: dict[int, float], chambers=(1, 2, 3, 4)):
    samples = []
    for chamber in chambers:
        for seq in range(1, 5):
            samples.append(
                _sample(lot, chamber, seq, ts0 + (chamber * 4 + seq) * 10,
                        width_by_chamber[chamber] + (seq - 2.5) * 0.1)
            )
    return samples


class TestHoldEpisodeStore(unittest.TestCase):
    def test_open_hold_conflict_and_reload(self) -> None:
        store = StenterStateWALStore(":memory:")
        try:
            ep = store.open_hold_episode(2, "overheat", 5000, 3, opened_ms=100)
            self.assertEqual(ep.chamber_idx, 2)
            self.assertEqual(ep.consecutive_stable, 0)
            with self.assertRaises(OptimisticLockError):
                store.open_hold_episode(2, "again", 6000, 3)
            self.assertEqual(store.get_open_hold_episode(2).episode_id, ep.episode_id)
            self.assertIsNone(store.get_open_hold_episode(3))
            self.assertEqual(len(store.list_open_hold_episodes()), 1)
        finally:
            store.close()

    def test_adjudication_receipt_idempotent_replay(self) -> None:
        store = StenterStateWALStore(":memory:")
        try:
            ep = store.open_hold_episode(2, "overheat", 5000, 3, opened_ms=100)
            first, created1 = store.record_hold_adjudication(
                "b1", 2, ep.episode_id, DECISION_STABLE, 8, 1600.2, 0.3, 1, False, "dig-1"
            )
            replay, created2 = store.record_hold_adjudication(
                "b1", 2, ep.episode_id, DECISION_STABLE, 8, 1600.2, 0.3, 1, False, "dig-1"
            )
            self.assertTrue(created1)
            self.assertFalse(created2)
            self.assertFalse(first.duplicate_replay)
            self.assertTrue(replay.duplicate_replay)
            self.assertEqual(replay.receipt_digest, "dig-1")
            # 重试不推进连稳计数(不重复放行)。
            self.assertEqual(store.get_open_hold_episode(2).consecutive_stable, 1)
        finally:
            store.close()

    def test_unsettled_batches_ordered_by_registration_not_clock(self) -> None:
        store = StenterStateWALStore(":memory:")
        try:
            store.register_batch_idempotent("before", 1, "LOT-A", 4, 4, "d0")
            store.open_hold_episode(2, "overheat", 5000, 3, opened_ms=100)
            store.register_batch_idempotent("after-no-receipt", 1, "LOT-B", 4, 4, "d1")
            ep = store.get_open_hold_episode(2)
            store.register_batch_idempotent("after-with-receipt", 1, "LOT-C", 4, 4, "d2")
            store.record_hold_adjudication(
                "after-with-receipt", 2, ep.episode_id, DECISION_INSUFFICIENT, 0, 0.0, 0.0, 0, False, "dg"
            )
            unsettled = store.list_unsettled_hold_batches()
            keys = [item["batch_key"] for item in unsettled]
            # 生效前批次不改账:hold 打开前登记的批次不出现在未结算清单。
            self.assertNotIn("before", keys)
            self.assertIn("after-no-receipt", keys)
            self.assertNotIn("after-with-receipt", keys)
        finally:
            store.close()


class TestChamberStabilityStats(unittest.TestCase):
    def test_split_shuffle_duplicate_seam_invariance(self) -> None:
        frames = [
            _frame("L1", 2, seq, BASE_TS + seq * 10, 1600.1 + (seq % 3) * 0.05)
            for seq in range(1, 9)
        ]
        whole = compute_chamber_stability(2, frames)

        shuffled = list(frames)
        random.Random(7).shuffle(shuffled)
        # 拆批乱序 + 重复键 + 接缝帧,汇总须与整批一致(重复和接缝不计)。
        padded = shuffled + [frames[2], frames[5]]
        padded += [_frame("L1", 2, 90, BASE_TS, 0.0, active=False)]
        merged = compute_chamber_stability(2, padded)
        rejoined = compute_chamber_stability(
            2, list({f.canonical_key: f for f in padded}.values())
        )

        self.assertEqual(whole.stats_digest, compute_chamber_stability(2, shuffled).stats_digest)
        self.assertEqual(whole.stats_digest, merged.stats_digest)
        self.assertEqual(whole.stats_digest, rejoined.stats_digest)
        self.assertEqual(merged.valid_count, 8)
        self.assertAlmostEqual(whole.width_mean_mm, merged.width_mean_mm, places=12)
        self.assertAlmostEqual(whole.width_std_mm, merged.width_std_mm, places=12)

    def test_extreme_baseline_precision(self) -> None:
        frames = [
            _frame("L1", 3, seq, BASE_TS + seq, 1e8 + 0.01 * seq) for seq in range(1, 6)
        ]
        stats = compute_chamber_stability(3, frames)
        self.assertAlmostEqual(stats.width_mean_mm, 1e8 + 0.03, places=6)
        self.assertGreater(stats.width_std_mm, 0.0)
        self.assertLess(abs(stats.width_std_mm - 0.0141421), 1e-6)
        self.assertFalse(stats.zero_var_guarded)

    def test_zero_fluctuation_guarded(self) -> None:
        frames = [_frame("L1", 1, seq, BASE_TS + seq, 1600.0) for seq in range(1, 6)]
        stats = compute_chamber_stability(1, frames)
        self.assertTrue(stats.zero_var_guarded)
        self.assertEqual(stats.width_std_mm, 0.0)


class TestOverheatHoldArbiter(unittest.TestCase):
    def _arbiter(self, store: StenterStateWALStore, **policy_kw) -> OverheatHoldArbiter:
        return OverheatHoldArbiter(store, HoldRecoveryPolicy(**policy_kw))

    def test_gate_excludes_only_held_window(self) -> None:
        store = StenterStateWALStore(":memory:")
        try:
            arbiter = self._arbiter(store)
            arbiter.open_hold(2, "overheat", effective_watermark_ms=BASE_TS + 100)
            frames = [
                _frame("L1", 2, 1, BASE_TS + 50, 1600.0),   # 生效前:放行
                _frame("L1", 2, 2, BASE_TS + 150, 1600.0),  # 停调期:排除
                _frame("L1", 1, 3, BASE_TS + 150, 1600.0),  # 其他烘箱:放行
            ]
            gated, excluded = arbiter.gate_frames(frames)
            self.assertEqual(excluded, 1)
            self.assertFalse(gated[1].active)
            self.assertEqual(gated[1].mask_reason, HOLD_GATE_MASK_REASON)
            self.assertTrue(gated[0].active)
            self.assertTrue(gated[2].active)
        finally:
            store.close()

    def test_decisions_and_recovery_release(self) -> None:
        store = StenterStateWALStore(":memory:")
        try:
            arbiter = self._arbiter(store, min_valid_samples=4, consecutive_stable_required=2)
            rule = store.get_active_rule()
            arbiter.open_hold(2, "overheat", BASE_TS, required_stable=2)

            unstable = arbiter.adjudicate_batch(
                "b-unstable", [_frame("L1", 2, s, BASE_TS + s, 1610.0 + s * 0.1) for s in range(1, 6)], rule
            )
            self.assertEqual(unstable[0].decision, DECISION_UNSTABLE)
            self.assertEqual(unstable[0].consecutive_stable_after, 0)

            zero_fluct = arbiter.adjudicate_batch(
                "b-zero", [_frame("L1", 2, s, BASE_TS + 100 + s, 1600.0) for s in range(1, 6)], rule
            )
            self.assertEqual(zero_fluct[0].decision, DECISION_ZERO_FLUCTUATION)

            insufficient = arbiter.adjudicate_batch(
                "b-thin", [_frame("L1", 2, 1, BASE_TS + 200, 1600.1)], rule
            )
            self.assertEqual(insufficient[0].decision, DECISION_INSUFFICIENT)
            self.assertEqual(insufficient[0].consecutive_stable_after, 0)

            stable1 = arbiter.adjudicate_batch(
                "b-s1", [_frame("L1", 2, s, BASE_TS + 300 + s, 1600.2 + s * 0.01) for s in range(1, 6)], rule
            )
            self.assertEqual(stable1[0].decision, DECISION_STABLE)
            self.assertEqual(stable1[0].consecutive_stable_after, 1)

            recovered = arbiter.adjudicate_batch(
                "b-s2", [_frame("L1", 2, s, BASE_TS + 400 + s, 1600.1 + s * 0.01) for s in range(1, 6)], rule
            )
            self.assertEqual(recovered[0].decision, DECISION_RECOVERED)
            self.assertTrue(recovered[0].released)
            self.assertEqual(arbiter.open_hold_chambers(), [])
            # 恢复首批同口径:恢复生效点(首批首样)起放行,停调窗样本永久排除。
            self.assertFalse(arbiter.is_adjustment_allowed(2, BASE_TS + 400))
            self.assertTrue(arbiter.is_adjustment_allowed(2, BASE_TS + 401))
            self.assertFalse(arbiter.is_adjustment_allowed(2, BASE_TS + 300))
            self.assertTrue(arbiter.is_adjustment_allowed(2, BASE_TS - 1))
        finally:
            store.close()

    def test_retry_same_batch_never_double_counts(self) -> None:
        store = StenterStateWALStore(":memory:")
        try:
            arbiter = self._arbiter(store, min_valid_samples=4, consecutive_stable_required=2)
            rule = store.get_active_rule()
            arbiter.open_hold(2, "overheat", BASE_TS, required_stable=2)
            frames = [_frame("L1", 2, s, BASE_TS + s, 1600.2 + s * 0.05) for s in range(1, 6)]
            first = arbiter.adjudicate_batch("b1", frames, rule)
            replay = arbiter.adjudicate_batch("b1", frames, rule)
            self.assertFalse(first[0].duplicate_replay)
            self.assertTrue(replay[0].duplicate_replay)
            self.assertEqual(first[0].receipt_digest, replay[0].receipt_digest)
            self.assertEqual(store.get_open_hold_episode(2).consecutive_stable, 1)
        finally:
            store.close()

    def test_eligibility_survives_stream_interruption(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "hold.db")
            store1 = StenterStateWALStore(db_path)
            arbiter1 = self._arbiter(store1, min_valid_samples=4, consecutive_stable_required=2)
            rule = store1.get_active_rule()
            arbiter1.open_hold(2, "overheat", BASE_TS, required_stable=2)
            arbiter1.adjudicate_batch(
                "b1", [_frame("L1", 2, s, BASE_TS + s, 1600.2 + s * 0.05) for s in range(1, 6)], rule
            )
            store1.close()

            store2 = StenterStateWALStore(db_path)
            try:
                arbiter2 = self._arbiter(store2, min_valid_samples=4, consecutive_stable_required=2)
                # 恢复资格跨断流保留:连稳进度从 WAL 复原。
                self.assertEqual(arbiter2.open_hold_chambers(), [2])
                recovered = arbiter2.adjudicate_batch(
                    "b2", [_frame("L1", 2, s, BASE_TS + 100 + s, 1600.1 + s * 0.05) for s in range(1, 6)],
                    store2.get_active_rule(),
                )
                self.assertEqual(recovered[0].decision, DECISION_RECOVERED)
                self.assertEqual(recovered[0].consecutive_stable_after, 2)
            finally:
                store2.close()


class TestRunnerHoldIntegration(unittest.TestCase):
    def _runner(self, tmpdir: str | None = None) -> StenterWeftRunner:
        db = ":memory:" if tmpdir is None else os.path.join(tmpdir, "runner.db")
        return StenterWeftRunner(
            db_path=db, initial_watermark_ms=BASE_TS,
            hold_policy=HoldRecoveryPolicy(min_valid_samples=4, consecutive_stable_required=2),
        )

    def test_held_samples_never_touch_adjustment(self) -> None:
        runner = self._runner()
        try:
            wm = BASE_TS + 500_000
            runner.open_hold(2, "mid-oven-overheat", BASE_TS + 100, required_stable=2)
            drift = _batch_samples("L-D", BASE_TS + 1000, {1: 1600.1, 2: 1610.0, 3: 1600.0, 4: 1600.1})
            res = runner.submit_batch("b-drift", drift, watermark_ms=wm)
            self.assertEqual(res["hold_gate"]["excluded_frames"], 4)
            # 停调期样本不得影响调节:仅 12 条非停调样本进入梯度步进。
            self.assertEqual(res["step"]["valid_count"], 12)
            self.assertEqual(res["hold_adjudication"][0]["decision"], DECISION_UNSTABLE)
        finally:
            runner.close()

    def test_pre_effective_batches_keep_accounts(self) -> None:
        runner = self._runner()
        try:
            wm = BASE_TS + 500_000
            early = _batch_samples("L-E", BASE_TS + 10, {1: 1600.0, 2: 1600.1, 3: 1600.0, 4: 1600.1})
            res_early = runner.submit_batch("b-early", early, watermark_ms=wm)
            self.assertEqual(res_early["step"]["valid_count"], 16)
            parity_before = runner.get_state()["parity_digest"]

            # 停调生效点晚于已结算批次:历史账目不变,同批重放仍幂等。
            runner.open_hold(2, "overheat", BASE_TS + 500_000 - 10, required_stable=2)
            self.assertEqual(runner.get_state()["parity_digest"], parity_before)
            replay = runner.submit_batch("b-early", early, watermark_ms=wm)
            self.assertTrue(replay["duplicate_replay"])
            self.assertEqual(runner.get_state()["parity_digest"], parity_before)

            # 生效前事件(迟到帧)仍按原口径放行。
            late = _batch_samples("L-LATE", BASE_TS + 20, {1: 1600.0, 2: 1600.0, 3: 1600.1, 4: 1600.0})
            res_late = runner.submit_batch("b-late", late, watermark_ms=wm)
            self.assertEqual(res_late["hold_gate"]["excluded_frames"], 0)
            self.assertEqual(res_late["step"]["valid_count"], 16)
        finally:
            runner.close()

    def test_recovery_first_batch_same_caliber_and_retry(self) -> None:
        runner = self._runner()
        try:
            wm = BASE_TS + 500_000
            runner.open_hold(2, "overheat", BASE_TS + 100, required_stable=2)
            s1 = _batch_samples("L-S1", BASE_TS + 1000, {1: 1600.1, 2: 1600.2, 3: 1600.0, 4: 1600.1})
            res1 = runner.submit_batch("b-s1", s1, watermark_ms=wm)
            self.assertEqual(res1["hold_adjudication"][0]["decision"], DECISION_STABLE)
            self.assertEqual(res1["step"]["valid_count"], 12)

            s2 = _batch_samples("L-S2", BASE_TS + 2000, {1: 1600.0, 2: 1600.3, 3: 1600.1, 4: 1600.0})
            res2 = runner.submit_batch("b-s2", s2, watermark_ms=wm)
            self.assertEqual(res2["hold_adjudication"][0]["decision"], DECISION_RECOVERED)
            # 恢复首批与其他烘箱同口径:16 条样本全部进入调节。
            self.assertEqual(res2["hold_gate"]["excluded_frames"], 0)
            self.assertEqual(res2["step"]["valid_count"], 16)

            retry = runner.submit_batch("b-s2", s2, watermark_ms=wm)
            self.assertTrue(retry["duplicate_replay"])
            self.assertTrue(retry["hold_adjudication"][0]["duplicate_replay"])
            status = runner.get_hold_status()
            self.assertEqual(len(status["released_recent"]), 1)
            self.assertEqual(status["released_recent"][0]["consecutive_stable"], 2)
        finally:
            runner.close()

    def test_restart_backfills_unsettled_then_recovers(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            wm = BASE_TS + 500_000
            runner_a = self._runner(tmpdir)
            runner_a.open_hold(2, "overheat", BASE_TS + 100, required_stable=2)
            s1 = _batch_samples("L-S1", BASE_TS + 1000, {1: 1600.1, 2: 1600.2, 3: 1600.0, 4: 1600.1})
            runner_a.submit_batch("b-s1", s1, watermark_ms=wm)
            # 模拟中断:批次登记后未及裁定。
            runner_a.store.register_batch_idempotent("b-orphan", 1, "L-O", 4, 4, "dg")
            runner_a.close()

            runner_b = self._runner(tmpdir)
            try:
                status = runner_b.get_hold_status()
                self.assertEqual(status["open_holds"][0]["consecutive_stable"], 1)
                self.assertEqual([i["batch_key"] for i in status["unsettled_batches"]], ["b-orphan"])

                orphan = [s for s in _batch_samples(
                    "L-O", BASE_TS + 1500, {1: 1600.0, 2: 1600.0, 3: 1600.0, 4: 1600.0}
                ) if s.chamber_idx != 2]
                res_orphan = runner_b.submit_batch("b-orphan", orphan, watermark_ms=wm)
                self.assertTrue(res_orphan["duplicate_replay"])
                self.assertFalse(res_orphan["hold_adjudication"][0]["duplicate_replay"])
                self.assertEqual(runner_b.get_hold_status()["unsettled_count"], 0)

                s2 = _batch_samples("L-S2", BASE_TS + 2000, {1: 1600.0, 2: 1600.3, 3: 1600.1, 4: 1600.0})
                res2 = runner_b.submit_batch("b-s2", s2, watermark_ms=wm)
                self.assertEqual(res2["hold_adjudication"][0]["decision"], DECISION_RECOVERED)
            finally:
                runner_b.close()

    def test_http_hold_endpoints_and_batch_receipts(self) -> None:
        runner = self._runner()
        try:
            router = StenterRouter(runner)
            code, opened = router.dispatch(
                "POST", "/api/v1/stenter/holds",
                {"chamber_idx": 2, "reason": "mid-oven-overheat",
                 "effective_watermark_ms": BASE_TS + 100, "required_stable": 2},
            )
            self.assertEqual(code, 200)
            self.assertEqual(opened["hold_episode"]["chamber_idx"], 2)

            conflict_code, _ = router.dispatch(
                "POST", "/api/v1/stenter/holds",
                {"chamber_idx": 2, "reason": "again", "effective_watermark_ms": 0},
            )
            self.assertEqual(conflict_code, 409)

            samples = [
                s.to_dict()
                for s in _batch_samples("L-H", BASE_TS + 1000, {1: 1600.1, 2: 1610.0, 3: 1600.0, 4: 1600.1})
            ]
            code, res = router.dispatch(
                "POST", "/api/v1/stenter/batches",
                {"batch_key": "b-http", "watermark_ms": BASE_TS + 500_000, "samples": samples},
            )
            self.assertEqual(code, 200)
            self.assertEqual(res["hold_adjudication"][0]["decision"], DECISION_UNSTABLE)
            self.assertEqual(res["hold_gate"]["excluded_frames"], 4)

            code, holds = router.dispatch("GET", "/api/v1/stenter/holds")
            self.assertEqual(code, 200)
            self.assertEqual(len(holds["open_holds"]), 1)

            code, state = router.dispatch("GET", "/api/v1/stenter/state")
            self.assertEqual(code, 200)
            self.assertEqual(state["holds"]["open_hold_chambers"], [2])

            code, audit = router.dispatch("GET", "/api/v1/stenter/audit")
            self.assertEqual(code, 200)
            self.assertEqual(audit["hold_episode_status_counts"]["HELD"], 1)
            self.assertEqual(audit["hold_receipt_count"], 1)
        finally:
            runner.close()

    def test_cli_hold_replay_passes(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["hold-replay"])
        self.assertEqual(code, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["passed"])
        self.assertTrue(all(payload["checks"].values()))


class TestHoldPerformanceShape(unittest.TestCase):
    def test_many_batches_stay_linear_and_bounded(self) -> None:
        runner = StenterWeftRunner(
            db_path=":memory:", initial_watermark_ms=BASE_TS,
            hold_policy=HoldRecoveryPolicy(min_valid_samples=4, consecutive_stable_required=10**9),
        )
        try:
            runner.open_hold(2, "overheat", BASE_TS, required_stable=10**9)
            wm = BASE_TS + 50_000_000
            for idx in range(120):
                samples = _batch_samples(
                    f"L-{idx % 4}", BASE_TS + 1000 + idx * 1000,
                    {1: 1600.1, 2: 1610.0, 3: 1600.0, 4: 1600.1},
                )
                runner.submit_batch(f"b-perf-{idx}", samples, watermark_ms=wm)
            status = runner.get_hold_status()
            # 连稳永不满足时仍保持有界状态与逐批回执。
            self.assertEqual(status["open_holds"][0]["consecutive_stable"], 0)
            self.assertEqual(runner.store.audit_summary()["hold_receipt_count"], 120)
        finally:
            runner.close()


if __name__ == "__main__":
    unittest.main()

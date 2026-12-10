from __future__ import annotations

import threading
from typing import Dict, Optional, Sequence

from .chamber_shard_fold import (
    ChamberShardFolder,
    ScaledMicroAccum,
    compute_accum_parity_digest,
    empty_scaled_accum,
)
from .overfeed_grad_step import OverfeedGradStepper
from .overheat_hold_recovery import HoldRecoveryPolicy, OverheatHoldArbiter
from .selvedge_pin_ingest import PinFrameSample, SelvedgePinIngestor, WatermarkPolicy
from .shrink_drift_arbiter import ShrinkDriftArbiter
from .stenter_state_wal import RuleVersionRecord, StenterStateWALStore
from .weft_order_probe import WeftOrderProbe, generate_stenter_samples
from .weft_skew_scaler import ChamberMomentBucket, WeftSkewScaler, merge_bucket_maps


class StenterWeftRunner:
    """End-to-end orchestrator propagating active stenter rules across all stages."""

    def __init__(
        self, db_path: str = ":memory:", initial_watermark_ms: int = 1_700_000_050_000,
        hold_policy: Optional[HoldRecoveryPolicy] = None,
    ) -> None:
        self._lock = threading.RLock()
        self._store = StenterStateWALStore(db_path=db_path)
        self._active_rule: RuleVersionRecord = self._store.get_active_rule()
        self._ingestor = SelvedgePinIngestor(WatermarkPolicy(watermark_ms=initial_watermark_ms))
        self._scaler = WeftSkewScaler()
        self._folder = ChamberShardFolder(track_lot_deltas=True)
        self._stepper = OverfeedGradStepper(initial_rule=self._active_rule)
        self._arbiter = ShrinkDriftArbiter()
        self._probe = WeftOrderProbe()
        self._hold_arbiter = OverheatHoldArbiter(self._store, hold_policy)
        self._generation_accum: ScaledMicroAccum = empty_scaled_accum(self._active_rule.rule_version, "gen-accum")
        self._generation_buckets: Dict[int, ChamberMomentBucket] = {}
        self._last_drift_summary: Optional[Dict[str, object]] = None

    @property
    def store(self) -> StenterStateWALStore:
        return self._store

    def close(self) -> None:
        with self._lock:
            self._store.close()

    def _sync_rule_state(self) -> RuleVersionRecord:
        self._active_rule = self._store.get_active_rule()
        return self._active_rule

    def submit_batch(
        self, batch_key: str, samples: Sequence[PinFrameSample],
        expected_version: Optional[int] = None, watermark_ms: Optional[int] = None, commit_step: bool = True,
    ) -> Dict[str, object]:
        with self._lock:
            rule = self._sync_rule_state()
            target_version = rule.rule_version if expected_version is None else expected_version
            effective_wm = self._ingestor.watermark_ms if watermark_ms is None else watermark_ms
            if watermark_ms is not None and watermark_ms > self._ingestor.watermark_ms:
                self._ingestor.advance_watermark(watermark_ms)

            ingest_res = self._ingestor.ingest_batch(samples, override_watermark_ms=effective_wm)
            hold_receipts = self._hold_arbiter.adjudicate_batch(
                batch_key, ingest_res.accepted_frames, rule
            )
            gated_frames, hold_excluded = self._hold_arbiter.gate_frames(ingest_res.accepted_frames)
            scale_res = self._scaler.scale_frames(gated_frames, rule)
            shard_accum = self._folder.fold_shard(scale_res.signals, rule.rule_version, batch_key)
            shard_digest = compute_accum_parity_digest(shard_accum)
            primary_lot = samples[0].lot_id if samples else "LOT-EMPTY"
            hold_summary = {
                "excluded_frames": hold_excluded,
                "open_hold_chambers": self._hold_arbiter.open_hold_chambers(),
            }

            receipt = self._store.register_batch_idempotent(
                batch_key, target_version, primary_lot, len(samples), shard_accum.valid_count, shard_digest
            )
            if receipt.duplicate_replay:
                ckpt = self._store.latest_checkpoint(rule.rule_version)
                return {
                    "batch_receipt": receipt.to_dict(), "duplicate_replay": True,
                    "active_rule": rule.to_dict(), "parity_digest": shard_digest,
                    "hold_adjudication": [r.to_dict() for r in hold_receipts],
                    "hold_gate": hold_summary,
                    "checkpoint": None if ckpt is None else ckpt.to_dict(),
                }

            merged_fold = self._folder.merge_shards([self._generation_accum, shard_accum], rule.rule_version)
            self._generation_accum = merged_fold.merged_accum
            self._generation_buckets = merge_bucket_maps([self._generation_buckets, scale_res.buckets])

            self._stepper.accumulate_micro_batch(shard_accum, rule)
            step_decision = self._stepper.commit_step(rule) if commit_step else None
            self._last_drift_summary = self._arbiter.arbitrate(
                self._generation_buckets, self._generation_accum, rule
            ).to_dict()

            snap = self._stepper.snapshot()
            ckpt = self._store.save_checkpoint(
                rule.rule_version, rule.generation_id, ingest_res.effective_watermark_ms,
                snap.step_count, self._generation_accum.valid_count,
                self._generation_accum.width_scaled_sum, self._generation_accum.skew_scaled_sum,
                snap.overfeed_param, snap.expand_param, merged_fold.parity_digest, f"batch:{batch_key}",
            )
            return {
                "batch_receipt": receipt.to_dict(), "duplicate_replay": False,
                "active_rule": rule.to_dict(), "ingest": ingest_res.to_summary(),
                "scaling": scale_res.to_summary(), "fold": merged_fold.to_dict(),
                "step": None if step_decision is None else step_decision.to_dict(),
                "drift": self._last_drift_summary, "checkpoint": ckpt.to_dict(),
                "hold_adjudication": [r.to_dict() for r in hold_receipts],
                "hold_gate": hold_summary,
            }

    def publish_rule(
        self, expected_version: int, rule_label: str, target_width_mm: float,
        max_skew_deg: float, overfeed_lr: float, clip_norm: float, drift_temperature: float = 1.0,
    ) -> Dict[str, object]:
        with self._lock:
            new_rule = self._store.publish_rule_version(
                expected_version, rule_label, target_width_mm, max_skew_deg, overfeed_lr, clip_norm, drift_temperature
            )
            self._active_rule = new_rule
            self._stepper.isolate_generation(new_rule)
            self._generation_accum = empty_scaled_accum(new_rule.rule_version, "gen-accum")
            self._generation_buckets = {}
            self._last_drift_summary = None
            return {"active_rule": new_rule.to_dict(), "stepper": self._stepper.snapshot().to_dict()}

    def rollback_version(
        self, target_version: int, expected_current_version: int, reason: str = "operator_rollback"
    ) -> Dict[str, object]:
        with self._lock:
            audit = self._store.rollback_to_version(target_version, expected_current_version, reason)
            restored_rule = self._sync_rule_state()
            ckpt = audit.restored_checkpoint
            self._stepper.isolate_generation(
                restored_rule,
                0.0 if ckpt is None else ckpt.overfeed_param,
                0.0 if ckpt is None else ckpt.expand_param,
                0 if ckpt is None else ckpt.step_count,
            )
            self._generation_accum = empty_scaled_accum(restored_rule.rule_version, "gen-accum-restored")
            self._generation_buckets = {}
            self._last_drift_summary = None
            return {
                "rollback_audit": audit.to_dict(), "active_rule": restored_rule.to_dict(),
                "stepper": self._stepper.snapshot().to_dict(),
            }

    def retract_lot(self, lot_id: str) -> Dict[str, object]:
        with self._lock:
            rule = self._sync_rule_state()
            retracted_rows = self._store.retract_lot_batches(lot_id)
            fold_res = self._folder.retract_lot(self._generation_accum, lot_id)
            self._generation_accum = fold_res.merged_accum
            snap = self._stepper.snapshot()
            ckpt = self._store.save_checkpoint(
                rule.rule_version, rule.generation_id, self._ingestor.watermark_ms,
                snap.step_count, self._generation_accum.valid_count,
                self._generation_accum.width_scaled_sum, self._generation_accum.skew_scaled_sum,
                snap.overfeed_param, snap.expand_param, fold_res.parity_digest, f"retract:{lot_id}",
            )
            return {
                "lot_id": lot_id, "retracted_batch_rows": retracted_rows,
                "fold": fold_res.to_dict(), "checkpoint": ckpt.to_dict(),
            }

    def open_hold(
        self, chamber_idx: int, reason: str, effective_watermark_ms: int,
        required_stable: Optional[int] = None,
    ) -> Dict[str, object]:
        with self._lock:
            episode = self._hold_arbiter.open_hold(
                chamber_idx, reason, effective_watermark_ms, required_stable
            )
            return {
                "hold_episode": episode.to_dict(),
                "open_hold_chambers": self._hold_arbiter.open_hold_chambers(),
            }

    def get_hold_status(self) -> Dict[str, object]:
        with self._lock:
            return self._hold_arbiter.status()

    def get_state(self) -> Dict[str, object]:
        with self._lock:
            rule = self._sync_rule_state()
            latest = self._store.latest_checkpoint(rule.rule_version)
            return {
                "active_rule": rule.to_dict(), "watermark_ms": self._ingestor.watermark_ms,
                "deferred_future_count": self._ingestor.deferred_count,
                "stepper": self._stepper.snapshot().to_dict(),
                "accumulator": self._generation_accum.to_summary(),
                "parity_digest": compute_accum_parity_digest(self._generation_accum),
                "drift": self._last_drift_summary,
                "holds": {
                    "open_hold_chambers": self._hold_arbiter.open_hold_chambers(),
                    "unsettled_count": len(self._hold_arbiter.unsettled_batches()),
                },
                "latest_checkpoint": None if latest is None else latest.to_dict(),
            }

    def get_audit(self) -> Dict[str, object]:
        with self._lock:
            summary = self._store.audit_summary()
            summary["rules"] = [r.to_dict() for r in self._store.list_rules()]
            return summary

    def run_demo(self) -> Dict[str, object]:
        base_ts = 1_700_000_000_000
        wm = base_ts + 25_000
        samples = generate_stenter_samples(64, 4, 4, 9906, self._active_rule.target_width_mm, base_ts, True, True)
        batch_res = self.submit_batch("demo-batch-001", samples, watermark_ms=wm, commit_step=True)
        parity = self._probe.run_parity_probe(samples, self._active_rule, watermark_ms=wm)
        return {
            "active_rule_version": self._active_rule.rule_version,
            "generation_id": self._active_rule.generation_id,
            "watermark_ms": wm,
            "ingest": batch_res["ingest"],
            "parity_passed": parity.passed,
            "parity_max_abs_delta": parity.max_abs_delta,
            "parity_digest": parity.baseline_digest,
            "isolated_chambers": batch_res["drift"]["isolated_chambers"],
            "checkpoint_digest": batch_res["checkpoint"]["parity_digest"],
            "overfeed_param": batch_res["step"]["new_overfeed_param"],
            "expand_param": batch_res["step"]["new_expand_param"],
        }

    def run_fault_replay(self) -> Dict[str, object]:
        return self._probe.run_fault_replay(self._sync_rule_state()).to_dict()

    def run_hold_replay(self) -> Dict[str, object]:
        """Fault-injection replay of the overheat hold -> recovery adjudication flow.

        Proves end to end: held-period samples never touch adjustment, per-batch
        receipts stay idempotent, recovery eligibility survives a stream interruption,
        unsettled batches are backfilled, and the first recovery batch is applied
        with the same caliber as every other chamber.
        """
        import os
        import shutil
        import tempfile

        tmpdir = tempfile.mkdtemp(prefix="stenter-hold-replay-")
        base_ts = 1_700_000_000_000
        t_hold = base_ts + 500
        wm = base_ts + 1_000_000
        target = 1600.0

        def mk_samples(lot: str, ts0: int, width_by_chamber: Dict[int, float], jitter: float = 0.1):
            samples = []
            for chamber in (1, 2, 3, 4):
                base_w = width_by_chamber[chamber]
                for seq in range(1, 5):
                    samples.append(
                        PinFrameSample(
                            lot_id=lot, chamber_idx=chamber, seq_no=seq,
                            event_ts_ms=ts0 + (chamber * 4 + seq) * 10,
                            width_mm=base_w + (seq - 2.5) * jitter,
                            weft_skew_deg=0.2, pin_tension_n=48.0,
                        )
                    )
            return samples

        def masked_as_seam(samples, chambers, lo_ts, hi_ts):
            return [
                PinFrameSample(
                    s.lot_id, s.chamber_idx, s.seq_no, s.event_ts_ms, s.width_mm,
                    s.weft_skew_deg, s.pin_tension_n,
                    is_seam_pad=s.chamber_idx in chambers and lo_ts <= s.event_ts_ms < hi_ts,
                )
                for s in samples
            ]

        checks: Dict[str, bool] = {}
        try:
            db_path = os.path.join(tmpdir, "hold-replay.db")
            runner_a = StenterWeftRunner(db_path=db_path, initial_watermark_ms=base_ts)
            try:
                pre = mk_samples("LOT-PRE", base_ts, {1: 1600.1, 2: 1600.2, 3: 1599.9, 4: 1600.0})
                runner_a.submit_batch("pre-hold", pre, watermark_ms=wm)
                runner_a.open_hold(2, "mid-oven-overheat", t_hold, required_stable=2)

                drift = mk_samples("LOT-D1", base_ts + 1000, {1: 1600.1, 2: 1610.0, 3: 1600.0, 4: 1600.1})
                res_drift = runner_a.submit_batch("hold-drift-1", drift, watermark_ms=wm)
                rec_drift = res_drift["hold_adjudication"][0]
                checks["held_samples_excluded"] = res_drift["hold_gate"]["excluded_frames"] == 4
                checks["unstable_decision"] = rec_drift["decision"] == "unstable"

                stable1 = mk_samples("LOT-S1", base_ts + 2000, {1: 1600.1, 2: 1600.3, 3: 1600.0, 4: 1599.9})
                res_s1 = runner_a.submit_batch("hold-stable-1", stable1, watermark_ms=wm)
                checks["stable_progress"] = (
                    res_s1["hold_adjudication"][0]["decision"] == "stable"
                    and res_s1["hold_adjudication"][0]["consecutive_stable_after"] == 1
                )

                # 模拟分片崩溃:批次已登记但未及裁定(形成未结算批次)。
                runner_a.store.register_batch_idempotent("orphan-b", 1, "LOT-ORPHAN", 4, 4, "orphan-digest")
                pre_restart_parity = runner_a.get_state()["parity_digest"]
                pre_restart_stepper = runner_a.get_state()["stepper"]
            finally:
                runner_a.close()

            # 断流重启:恢复资格与未结算批次从 WAL 复原。
            runner_b = StenterWeftRunner(db_path=db_path, initial_watermark_ms=base_ts)
            try:
                status_b = runner_b.get_hold_status()
                checks["streak_preserved_across_restart"] = (
                    len(status_b["open_holds"]) == 1
                    and status_b["open_holds"][0]["consecutive_stable"] == 1
                )
                checks["unsettled_listed"] = any(
                    item["batch_key"] == "orphan-b" for item in status_b["unsettled_batches"]
                )

                orphan = mk_samples("LOT-ORPHAN", base_ts + 2500, {1: 1600.0, 2: 1600.1, 3: 1600.0, 4: 1600.1})
                orphan = [s for s in orphan if s.chamber_idx != 2]
                res_orphan = runner_b.submit_batch("orphan-b", orphan, watermark_ms=wm)
                checks["unsettled_backfilled"] = (
                    res_orphan["duplicate_replay"]
                    and len(res_orphan["hold_adjudication"]) == 1
                    and not res_orphan["hold_adjudication"][0]["duplicate_replay"]
                    and runner_b.get_hold_status()["unsettled_count"] == 0
                )

                stable2 = mk_samples("LOT-S2", base_ts + 3000, {1: 1600.0, 2: 1600.4, 3: 1600.1, 4: 1600.0})
                res_s2 = runner_b.submit_batch("hold-stable-2", stable2, watermark_ms=wm)
                rec_s2 = res_s2["hold_adjudication"][0]
                checks["recovery_released"] = rec_s2["decision"] == "recovered" and rec_s2["released"]
                checks["first_recovery_batch_applied"] = (
                    res_s2["hold_gate"]["excluded_frames"] == 0
                    and res_s2["step"] is not None and res_s2["step"]["valid_count"] == 16
                )

                retry = runner_b.submit_batch("hold-stable-2", stable2, watermark_ms=wm)
                released_eps = runner_b.get_hold_status()["released_recent"]
                checks["retry_no_double_release"] = (
                    retry["duplicate_replay"]
                    and retry["hold_adjudication"][0]["duplicate_replay"]
                    and len(released_eps) == 1
                    and released_eps[0]["consecutive_stable"] == 2
                )

                held_parity = runner_b.get_state()["parity_digest"]
                held_stepper = runner_b.get_state()["stepper"]
            finally:
                runner_b.close()

            # 等价基线:同一逻辑流,停调窗内 ch2 样本直接掩码,无任何停调操作;
            # 与受控流一样在断点处切分两段(运行态累积器不跨重启保留)。
            runner_c1 = StenterWeftRunner(db_path=":memory:", initial_watermark_ms=base_ts)
            try:
                runner_c1.submit_batch("pre-hold", pre, watermark_ms=wm)
                runner_c1.submit_batch("hold-drift-1", masked_as_seam(drift, {2}, t_hold, wm), watermark_ms=wm)
                runner_c1.submit_batch("hold-stable-1", masked_as_seam(stable1, {2}, t_hold, wm), watermark_ms=wm)
                clean_pre_parity = runner_c1.get_state()["parity_digest"]
                clean_pre_stepper = runner_c1.get_state()["stepper"]
            finally:
                runner_c1.close()
            runner_c2 = StenterWeftRunner(db_path=":memory:", initial_watermark_ms=base_ts)
            try:
                runner_c2.submit_batch("hold-stable-2", stable2, watermark_ms=wm)
                clean_parity = runner_c2.get_state()["parity_digest"]
                clean_stepper = runner_c2.get_state()["stepper"]
            finally:
                runner_c2.close()

            checks["equivalence_parity_match"] = (
                pre_restart_parity == clean_pre_parity and held_parity == clean_parity
            )
            checks["equivalence_stepper_match"] = (
                pre_restart_stepper["overfeed_param"] == clean_pre_stepper["overfeed_param"]
                and pre_restart_stepper["expand_param"] == clean_pre_stepper["expand_param"]
                and held_stepper["overfeed_param"] == clean_stepper["overfeed_param"]
                and held_stepper["expand_param"] == clean_stepper["expand_param"]
            )
            passed = all(checks.values())
            return {
                "passed": passed,
                "checks": checks,
                "recovery_episode": released_eps[0] if released_eps else None,
                "equivalence": {
                    "held_parity": held_parity,
                    "clean_parity": clean_parity,
                    "held_overfeed_param": held_stepper["overfeed_param"],
                    "clean_overfeed_param": clean_stepper["overfeed_param"],
                },
            }
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def run_bench(self, items: int = 800, batches: int = 16) -> Dict[str, object]:
        return self._probe.run_streaming_benchmark(items, batches, self._sync_rule_state()).to_dict()

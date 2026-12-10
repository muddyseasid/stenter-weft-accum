from __future__ import annotations

import hashlib
import math
from dataclasses import replace
from decimal import Decimal, localcontext
from typing import Dict, List, Optional, Sequence, Tuple

from stenter_weft_accum.selvedge_pin_ingest.contracts import SanitizedPinFrame
from stenter_weft_accum.stenter_state_wal.contracts import (
    HOLD_STATUS_HELD,
    HoldAdjudicationReceipt,
    HoldEpisodeRecord,
    RuleVersionRecord,
)
from stenter_weft_accum.stenter_state_wal.service import StenterStateWALStore

from .contracts import (
    DECISION_INSUFFICIENT,
    DECISION_RECOVERED,
    DECISION_STABLE,
    DECISION_UNSTABLE,
    DECISION_ZERO_FLUCTUATION,
    HOLD_GATE_MASK_REASON,
    ZERO_VAR_EPS,
    ChamberStabilityStats,
    HoldRecoveryPolicy,
)

_DECIMAL_PRECISION = 34


def compute_chamber_stability(
    chamber_idx: int, frames: Sequence[SanitizedPinFrame]
) -> ChamberStabilityStats:
    """Order-invariant anchored width moments over the active frames of one chamber.

    Frames are canonically sorted, deduplicated by canonical key (重复不计), and
    reduced with a 34-digit Decimal anchor shift, so split batches, shuffled order,
    duplicate keys, and 1e8-scale width baselines all yield the identical summary
    (拆批乱序汇总一致); masked frames (接缝/脱针/哨兵) never enter.
    """
    ordered = sorted(
        (f for f in frames if f.active),
        key=lambda f: (f.canonical_key, f.width_mm, f.event_ts_ms),
    )
    deduped: List[SanitizedPinFrame] = []
    last_key: object = None
    for frame in ordered:
        if frame.canonical_key == last_key:
            continue
        last_key = frame.canonical_key
        deduped.append(frame)
    if not deduped:
        digest = hashlib.sha256(f"hold-stats|{chamber_idx}|n0".encode("utf-8")).hexdigest()[:20]
        return ChamberStabilityStats(chamber_idx, 0, 0.0, 0.0, True, digest)
    with localcontext() as ctx:
        ctx.prec = _DECIMAL_PRECISION
        values = [Decimal(repr(f.width_mm)) for f in deduped]
        anchor = min(values)
        shifted = [v - anchor for v in values]
        count = Decimal(len(shifted))
        offset_sum = sum(shifted, Decimal(0))
        shifted_mean = offset_sum / count
        m2 = sum((s - shifted_mean) * (s - shifted_mean) for s in shifted)
        variance = max(0.0, float(m2 / count))
        zero_var = variance <= ZERO_VAR_EPS
        mean = float(anchor + shifted_mean)
        std = 0.0 if zero_var else math.sqrt(variance)
        payload = f"hold-stats|{chamber_idx}|n{len(shifted)}|a{anchor}|s{offset_sum}|m2{m2}"
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20]
    return ChamberStabilityStats(chamber_idx, len(shifted), mean, std, zero_var, digest)


class OverheatHoldArbiter:
    """Per-batch adjudicator for overheat-held chambers and their recovery release.

    - 停调期样本不得影响调节: `gate_frames` masks held-period frames to zero weight.
    - 收批逐批裁定 + 回执留依据: every batch is adjudicated per held chamber and
      persists an idempotent receipt in the WAL store.
    - 恢复首批与其他烘箱同口径: the batch completing the required consecutive
      stability streak releases the episode effective at its own first sample.
    - 恢复资格跨断流保留: episode progress is reloaded from the WAL store on init.
    """

    def __init__(
        self,
        store: StenterStateWALStore,
        policy: Optional[HoldRecoveryPolicy] = None,
    ) -> None:
        self._store = store
        self._policy = policy or HoldRecoveryPolicy()
        self._open_episodes: Dict[int, HoldEpisodeRecord] = {}
        self._released_windows: Dict[int, List[Tuple[int, int]]] = {}
        self._load_from_store()

    def _load_from_store(self) -> None:
        self._open_episodes = {
            ep.chamber_idx: ep for ep in self._store.list_open_hold_episodes()
        }
        windows: Dict[int, List[Tuple[int, int]]] = {}
        for ep in self._store.list_released_hold_episodes(self._policy.max_released_windows):
            if ep.recovery_effective_ms is None:
                continue
            windows.setdefault(ep.chamber_idx, []).append(
                (ep.effective_watermark_ms, ep.recovery_effective_ms)
            )
        self._released_windows = windows

    @property
    def policy(self) -> HoldRecoveryPolicy:
        return self._policy

    def open_hold_chambers(self) -> List[int]:
        return sorted(self._open_episodes.keys())

    def open_hold(
        self,
        chamber_idx: int,
        reason: str,
        effective_watermark_ms: int,
        required_stable: Optional[int] = None,
        opened_ms: Optional[int] = None,
    ) -> HoldEpisodeRecord:
        if chamber_idx <= 0:
            raise ValueError(f"chamber_idx must be a positive integer, got {chamber_idx}")
        if effective_watermark_ms < 0:
            raise ValueError("effective_watermark_ms must be non-negative")
        required = self._policy.consecutive_stable_required if required_stable is None else int(required_stable)
        if required <= 0:
            raise ValueError(f"required_stable must be positive, got {required}")
        episode = self._store.open_hold_episode(
            chamber_idx, reason, effective_watermark_ms, required, opened_ms
        )
        self._open_episodes[chamber_idx] = episode
        return episode

    def is_adjustment_allowed(self, chamber_idx: int, event_ts_ms: int) -> bool:
        """Whether one sample may contribute to adjustment (生效前批次不改账)."""
        episode = self._open_episodes.get(chamber_idx)
        if episode is not None:
            return event_ts_ms < episode.effective_watermark_ms
        for window_lo, window_hi in self._released_windows.get(chamber_idx, ()):
            if window_lo <= event_ts_ms < window_hi:
                return False
        return True

    def gate_frames(
        self, frames: Sequence[SanitizedPinFrame]
    ) -> Tuple[List[SanitizedPinFrame], int]:
        """Mask held-period frames to zero contribution, preserving canonical order."""
        if not self._open_episodes and not self._released_windows:
            return list(frames), 0
        gated: List[SanitizedPinFrame] = []
        excluded = 0
        for frame in frames:
            if frame.active and not self.is_adjustment_allowed(frame.chamber_idx, frame.event_ts_ms):
                gated.append(
                    SanitizedPinFrame(
                        canonical_key=frame.canonical_key,
                        lot_id=frame.lot_id,
                        chamber_idx=frame.chamber_idx,
                        seq_no=frame.seq_no,
                        event_ts_ms=frame.event_ts_ms,
                        width_mm=0.0,
                        weft_skew_deg=0.0,
                        pin_tension_n=0.0,
                        active=False,
                        mask_reason=HOLD_GATE_MASK_REASON,
                    )
                )
                excluded += 1
            else:
                gated.append(frame)
        return gated, excluded

    def adjudicate_batch(
        self,
        batch_key: str,
        frames: Sequence[SanitizedPinFrame],
        rule: RuleVersionRecord,
    ) -> List[HoldAdjudicationReceipt]:
        """Adjudicate one batch for every open hold episode (收批逐批裁定).

        Idempotent per (batch_key, chamber_idx): a retry replays the stored receipt
        without moving the recovery streak (同批重试不重复放行). Receipts belonging
        to episodes that have since closed are replayed as historical duplicates so
        the batch always returns its full evidence trail (回执留依据).
        """
        receipts: List[HoldAdjudicationReceipt] = []
        handled: set[int] = set()
        if self._open_episodes:
            by_chamber: Dict[int, List[SanitizedPinFrame]] = {}
            for frame in frames:
                if frame.active and frame.chamber_idx in self._open_episodes:
                    by_chamber.setdefault(frame.chamber_idx, []).append(frame)

            for chamber_idx in sorted(self._open_episodes.keys()):
                episode = self._open_episodes[chamber_idx]
                window_frames = [
                    f
                    for f in by_chamber.get(chamber_idx, [])
                    if f.event_ts_ms >= episode.effective_watermark_ms
                ]
                stats = compute_chamber_stability(chamber_idx, window_frames)
                decision, consecutive_after, released, recovery_eff = self._decide(
                    episode, stats, window_frames, rule
                )
                digest = self._receipt_digest(batch_key, episode, decision, stats, consecutive_after)
                receipt, created = self._store.record_hold_adjudication(
                    batch_key=batch_key,
                    chamber_idx=chamber_idx,
                    episode_id=episode.episode_id,
                    decision=decision,
                    valid_count=stats.valid_count,
                    width_mean_mm=stats.width_mean_mm,
                    width_std_mm=stats.width_std_mm,
                    consecutive_stable_after=consecutive_after,
                    released=released,
                    receipt_digest=digest,
                    recovery_effective_ms=recovery_eff,
                )
                if created:
                    self._apply_episode_outcome(
                        episode, consecutive_after, released, recovery_eff, batch_key
                    )
                receipts.append(receipt)
                handled.add(chamber_idx)
        for stored in self._store.get_hold_receipts_for_batch(batch_key):
            if stored.chamber_idx not in handled:
                receipts.append(replace(stored, duplicate_replay=True))
        receipts.sort(key=lambda item: item.chamber_idx)
        return receipts

    def _decide(
        self,
        episode: HoldEpisodeRecord,
        stats: ChamberStabilityStats,
        window_frames: Sequence[SanitizedPinFrame],
        rule: RuleVersionRecord,
    ) -> Tuple[str, int, bool, Optional[int]]:
        policy = self._policy
        if stats.valid_count < policy.min_valid_samples:
            # 证据不足不清零:断流/缺批保留已累积的恢复资格。
            return DECISION_INSUFFICIENT, episode.consecutive_stable, False, None
        if stats.zero_var_guarded:
            # 零波动视为传感冻结,不能充当连稳证据,保守清零。
            return DECISION_ZERO_FLUCTUATION, 0, False, None
        stable = (
            abs(stats.width_mean_mm - rule.target_width_mm) <= policy.width_stable_tol_mm
            and stats.width_std_mm <= policy.width_std_limit_mm
        )
        if not stable:
            return DECISION_UNSTABLE, 0, False, None
        consecutive_after = episode.consecutive_stable + 1
        if consecutive_after >= episode.required_stable:
            recovery_eff = min(f.event_ts_ms for f in window_frames)
            return DECISION_RECOVERED, consecutive_after, True, recovery_eff
        return DECISION_STABLE, consecutive_after, False, None

    @staticmethod
    def _receipt_digest(
        batch_key: str,
        episode: HoldEpisodeRecord,
        decision: str,
        stats: ChamberStabilityStats,
        consecutive_after: int,
    ) -> str:
        payload = (
            f"hold-receipt|{batch_key}|c{episode.chamber_idx}|ep{episode.episode_id}|"
            f"{decision}|{stats.stats_digest}|n{stats.valid_count}|k{consecutive_after}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20]

    def _apply_episode_outcome(
        self,
        episode: HoldEpisodeRecord,
        consecutive_after: int,
        released: bool,
        recovery_eff: Optional[int],
        batch_key: str,
    ) -> None:
        if released and recovery_eff is not None:
            del self._open_episodes[episode.chamber_idx]
            windows = self._released_windows.setdefault(episode.chamber_idx, [])
            windows.append((episode.effective_watermark_ms, recovery_eff))
            del windows[: max(0, len(windows) - self._policy.max_released_windows)]
            return
        self._open_episodes[episode.chamber_idx] = replace(
            episode, consecutive_stable=consecutive_after, last_batch_key=batch_key
        )

    def unsettled_batches(self) -> List[Dict[str, object]]:
        return self._store.list_unsettled_hold_batches()

    def status(self) -> Dict[str, object]:
        open_episodes = [
            self._open_episodes[cid].to_dict() for cid in sorted(self._open_episodes.keys())
        ]
        unsettled = self.unsettled_batches()
        return {
            "open_holds": open_episodes,
            "released_recent": [
                ep.to_dict()
                for ep in self._store.list_released_hold_episodes(
                    self._policy.max_released_windows
                )
            ],
            "unsettled_batches": unsettled,
            "unsettled_count": len(unsettled),
        }

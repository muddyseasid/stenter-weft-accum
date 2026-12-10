from __future__ import annotations

from dataclasses import dataclass
from typing import Dict

# Adjudication decisions for one (batch, chamber) pair.
DECISION_STABLE = "stable"
DECISION_UNSTABLE = "unstable"
DECISION_ZERO_FLUCTUATION = "zero_fluctuation_guarded"
DECISION_INSUFFICIENT = "insufficient_evidence"
DECISION_RECOVERED = "recovered"

# Mask reason stamped on frames excluded while their chamber is held (停调期样本).
HOLD_GATE_MASK_REASON = "overheat_hold"

# Variance at or below this threshold is treated as zero fluctuation (零波动守护).
ZERO_VAR_EPS = 1e-12


@dataclass(frozen=True)
class HoldRecoveryPolicy:
    """Tuning knobs for overheat hold adjudication and recovery release."""

    width_stable_tol_mm: float = 2.0
    width_std_limit_mm: float = 1.0
    min_valid_samples: int = 4
    consecutive_stable_required: int = 3
    max_released_windows: int = 64


@dataclass(frozen=True)
class ChamberStabilityStats:
    """Batch-invariant width stability summary for one chamber within one batch."""

    chamber_idx: int
    valid_count: int
    width_mean_mm: float
    width_std_mm: float
    zero_var_guarded: bool
    stats_digest: str

    def to_dict(self) -> Dict[str, object]:
        return {
            "chamber_idx": self.chamber_idx,
            "valid_count": self.valid_count,
            "width_mean_mm": self.width_mean_mm,
            "width_std_mm": self.width_std_mm,
            "zero_var_guarded": self.zero_var_guarded,
            "stats_digest": self.stats_digest,
        }

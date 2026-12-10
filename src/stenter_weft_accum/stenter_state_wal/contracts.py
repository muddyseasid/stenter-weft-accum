from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Dict, Optional

HOLD_STATUS_HELD = "HELD"
HOLD_STATUS_RELEASED = "RELEASED"


class OptimisticLockError(RuntimeError):
    """Raised when an expected rule version or generation conflicts with WAL state."""


class UnknownRuleVersionError(KeyError):
    """Raised when attempting to activate or roll back to a non-existent rule version."""


@dataclass(frozen=True)
class RuleVersionRecord:
    rule_version: int
    generation_id: int
    rule_label: str
    target_width_mm: float
    max_skew_deg: float
    overfeed_lr: float
    clip_norm: float
    drift_temperature: float
    active: bool = True

    def to_dict(self) -> Dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class BatchReceipt:
    batch_key: str
    rule_version: int
    generation_id: int
    lot_id: str
    sample_count: int
    valid_count: int
    digest: str
    status: str
    duplicate_replay: bool = False

    def to_dict(self) -> Dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class CheckpointSnapshot:
    checkpoint_id: int
    rule_version: int
    generation_id: int
    watermark_ms: int
    step_count: int
    total_valid_count: int
    width_scaled_sum: int
    skew_scaled_sum: int
    overfeed_param: float
    expand_param: float
    parity_digest: str
    note: str = ""

    def to_dict(self) -> Dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class RollbackAudit:
    previous_version: int
    previous_generation: int
    restored_version: int
    new_generation: int
    invalidated_batches: int
    restored_checkpoint: Optional[CheckpointSnapshot]
    reason: str

    def to_dict(self) -> Dict[str, object]:
        data = asdict(self)
        if self.restored_checkpoint is not None:
            data["restored_checkpoint"] = self.restored_checkpoint.to_dict()
        return data


@dataclass(frozen=True)
class HoldEpisodeRecord:
    """Persisted overheat hold/recovery episode for one chamber (跨断流保留)."""

    episode_id: int
    chamber_idx: int
    status: str
    reason: str
    opened_ms: int
    effective_watermark_ms: int
    consecutive_stable: int
    required_stable: int
    released_ms: Optional[int]
    recovery_effective_ms: Optional[int]
    last_batch_key: str

    def to_dict(self) -> Dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class HoldAdjudicationReceipt:
    """Idempotent per-(batch, chamber) adjudication receipt (回执留依据)."""

    batch_key: str
    chamber_idx: int
    episode_id: int
    decision: str
    valid_count: int
    width_mean_mm: float
    width_std_mm: float
    consecutive_stable_after: int
    released: bool
    receipt_digest: str
    duplicate_replay: bool = False

    def to_dict(self) -> Dict[str, object]:
        return asdict(self)

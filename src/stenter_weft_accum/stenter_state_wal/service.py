from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Dict, Iterator, List, Optional

from .contracts import (
    HOLD_STATUS_HELD,
    HOLD_STATUS_RELEASED,
    BatchReceipt,
    CheckpointSnapshot,
    HoldAdjudicationReceipt,
    HoldEpisodeRecord,
    OptimisticLockError,
    RollbackAudit,
    RuleVersionRecord,
    UnknownRuleVersionError,
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS stenter_rules (
    rule_version INTEGER PRIMARY KEY, generation_id INTEGER NOT NULL,
    rule_label TEXT NOT NULL, target_width_mm REAL NOT NULL,
    max_skew_deg REAL NOT NULL, overfeed_lr REAL NOT NULL,
    clip_norm REAL NOT NULL, drift_temperature REAL NOT NULL,
    active INTEGER NOT NULL DEFAULT 0, updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS chamber_batches (
    batch_key TEXT PRIMARY KEY, rule_version INTEGER NOT NULL,
    generation_id INTEGER NOT NULL, lot_id TEXT NOT NULL,
    sample_count INTEGER NOT NULL, valid_count INTEGER NOT NULL,
    digest TEXT NOT NULL, status TEXT NOT NULL, created_ms INTEGER NOT NULL,
    FOREIGN KEY (rule_version) REFERENCES stenter_rules(rule_version)
);
CREATE TABLE IF NOT EXISTS weft_checkpoints (
    checkpoint_id INTEGER PRIMARY KEY AUTOINCREMENT, rule_version INTEGER NOT NULL,
    generation_id INTEGER NOT NULL, watermark_ms INTEGER NOT NULL,
    step_count INTEGER NOT NULL, total_valid_count INTEGER NOT NULL,
    width_scaled_sum INTEGER NOT NULL, skew_scaled_sum INTEGER NOT NULL,
    overfeed_param REAL NOT NULL, expand_param REAL NOT NULL,
    parity_digest TEXT NOT NULL, note TEXT NOT NULL DEFAULT '',
    created_ms INTEGER NOT NULL,
    FOREIGN KEY (rule_version) REFERENCES stenter_rules(rule_version)
);
CREATE TABLE IF NOT EXISTS chamber_hold_episodes (
    episode_id INTEGER PRIMARY KEY AUTOINCREMENT,
    chamber_idx INTEGER NOT NULL, status TEXT NOT NULL,
    reason TEXT NOT NULL, opened_ms INTEGER NOT NULL,
    effective_watermark_ms INTEGER NOT NULL,
    consecutive_stable INTEGER NOT NULL DEFAULT 0,
    required_stable INTEGER NOT NULL,
    released_ms INTEGER, recovery_effective_ms INTEGER,
    last_batch_key TEXT NOT NULL DEFAULT '', updated_ms INTEGER NOT NULL,
    opened_batch_watermark INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_hold_episodes_chamber
    ON chamber_hold_episodes(chamber_idx, status);
CREATE TABLE IF NOT EXISTS hold_adjudication_receipts (
    batch_key TEXT NOT NULL, chamber_idx INTEGER NOT NULL,
    episode_id INTEGER NOT NULL, decision TEXT NOT NULL,
    valid_count INTEGER NOT NULL, width_mean_mm REAL NOT NULL,
    width_std_mm REAL NOT NULL, consecutive_stable_after INTEGER NOT NULL,
    released INTEGER NOT NULL DEFAULT 0, receipt_digest TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    PRIMARY KEY (batch_key, chamber_idx),
    FOREIGN KEY (episode_id) REFERENCES chamber_hold_episodes(episode_id)
);
"""


class StenterStateWALStore:
    """SQLite WAL state store for stenter rules, idempotent batches, and checkpoints."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        if db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA synchronous = NORMAL")
        self._conn.execute("PRAGMA busy_timeout = 3000")
        self._conn.executescript(_SCHEMA_SQL)
        self._ensure_default_rule()

    @contextmanager
    def _immediate_tx(self) -> Iterator[sqlite3.Cursor]:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                yield cur
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def _ensure_default_rule(self) -> None:
        with self._immediate_tx() as cur:
            if cur.execute("SELECT COUNT(*) FROM stenter_rules").fetchone()[0] == 0:
                cur.execute(
                    "INSERT INTO stenter_rules VALUES (1,1,'cotton-poplin-v1',1600.0,2.5,0.04,1.5,1.0,1,?)",
                    (int(time.time() * 1000),),
                )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @staticmethod
    def _row_to_rule(row: sqlite3.Row) -> RuleVersionRecord:
        return RuleVersionRecord(
            int(row["rule_version"]), int(row["generation_id"]), str(row["rule_label"]),
            float(row["target_width_mm"]), float(row["max_skew_deg"]), float(row["overfeed_lr"]),
            float(row["clip_norm"]), float(row["drift_temperature"]), bool(row["active"]),
        )

    @staticmethod
    def _row_to_checkpoint(row: sqlite3.Row) -> CheckpointSnapshot:
        return CheckpointSnapshot(
            int(row["checkpoint_id"]), int(row["rule_version"]), int(row["generation_id"]),
            int(row["watermark_ms"]), int(row["step_count"]), int(row["total_valid_count"]),
            int(row["width_scaled_sum"]), int(row["skew_scaled_sum"]),
            float(row["overfeed_param"]), float(row["expand_param"]),
            str(row["parity_digest"]), str(row["note"]),
        )

    @staticmethod
    def _row_to_hold_episode(row: sqlite3.Row) -> HoldEpisodeRecord:
        return HoldEpisodeRecord(
            int(row["episode_id"]), int(row["chamber_idx"]), str(row["status"]),
            str(row["reason"]), int(row["opened_ms"]), int(row["effective_watermark_ms"]),
            int(row["consecutive_stable"]), int(row["required_stable"]),
            None if row["released_ms"] is None else int(row["released_ms"]),
            None if row["recovery_effective_ms"] is None else int(row["recovery_effective_ms"]),
            str(row["last_batch_key"]),
        )

    @staticmethod
    def _row_to_hold_receipt(row: sqlite3.Row, duplicate: bool) -> HoldAdjudicationReceipt:
        return HoldAdjudicationReceipt(
            str(row["batch_key"]), int(row["chamber_idx"]), int(row["episode_id"]),
            str(row["decision"]), int(row["valid_count"]),
            float(row["width_mean_mm"]), float(row["width_std_mm"]),
            int(row["consecutive_stable_after"]), bool(row["released"]),
            str(row["receipt_digest"]), duplicate,
        )

    def get_active_rule(self) -> RuleVersionRecord:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM stenter_rules WHERE active=1 ORDER BY rule_version DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise UnknownRuleVersionError("No active stenter rule version")
            return self._row_to_rule(row)

    def list_rules(self) -> List[RuleVersionRecord]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM stenter_rules ORDER BY rule_version ASC").fetchall()
            return [self._row_to_rule(r) for r in rows]

    def publish_rule_version(
        self, expected_version: int, rule_label: str, target_width_mm: float,
        max_skew_deg: float, overfeed_lr: float, clip_norm: float, drift_temperature: float = 1.0,
    ) -> RuleVersionRecord:
        with self._immediate_tx() as cur:
            active = cur.execute("SELECT rule_version FROM stenter_rules WHERE active=1 LIMIT 1").fetchone()
            if active is None or int(active["rule_version"]) != expected_version:
                found = None if active is None else int(active["rule_version"])
                raise OptimisticLockError(f"Expected active rule_version={expected_version}, found {found}")
            new_ver = int(cur.execute("SELECT MAX(rule_version) FROM stenter_rules").fetchone()[0]) + 1
            new_gen = int(cur.execute("SELECT MAX(generation_id) FROM stenter_rules").fetchone()[0]) + 1
            cur.execute("UPDATE stenter_rules SET active=0 WHERE active=1")
            cur.execute(
                "INSERT INTO stenter_rules VALUES (?,?,?,?,?,?,?,?,1,?)",
                (
                    new_ver, new_gen, rule_label, target_width_mm, max_skew_deg,
                    overfeed_lr, clip_norm, drift_temperature, int(time.time() * 1000),
                ),
            )
            return self._row_to_rule(
                cur.execute("SELECT * FROM stenter_rules WHERE rule_version=?", (new_ver,)).fetchone()
            )

    def register_batch_idempotent(
        self, batch_key: str, expected_version: int, lot_id: str,
        sample_count: int, valid_count: int, digest: str,
    ) -> BatchReceipt:
        with self._immediate_tx() as cur:
            existing = cur.execute("SELECT * FROM chamber_batches WHERE batch_key=?", (batch_key,)).fetchone()
            if existing is not None:
                return BatchReceipt(
                    str(existing["batch_key"]), int(existing["rule_version"]), int(existing["generation_id"]),
                    str(existing["lot_id"]), int(existing["sample_count"]), int(existing["valid_count"]),
                    str(existing["digest"]), str(existing["status"]), duplicate_replay=True,
                )
            active = cur.execute(
                "SELECT rule_version, generation_id FROM stenter_rules WHERE active=1 LIMIT 1"
            ).fetchone()
            if active is None or int(active["rule_version"]) != expected_version:
                found = None if active is None else int(active["rule_version"])
                raise OptimisticLockError(f"Batch {batch_key} expected rule_version={expected_version}, active={found}")
            gen_id = int(active["generation_id"])
            cur.execute(
                "INSERT INTO chamber_batches VALUES (?,?,?,?,?,?,?,'APPLIED',?)",
                (batch_key, expected_version, gen_id, lot_id, sample_count, valid_count, digest, int(time.time() * 1000)),
            )
            return BatchReceipt(batch_key, expected_version, gen_id, lot_id, sample_count, valid_count, digest, "APPLIED", False)

    def retract_lot_batches(self, lot_id: str) -> int:
        with self._immediate_tx() as cur:
            cur.execute("UPDATE chamber_batches SET status='RETRACTED' WHERE lot_id=? AND status='APPLIED'", (lot_id,))
            return int(cur.rowcount)

    def open_hold_episode(
        self, chamber_idx: int, reason: str, effective_watermark_ms: int,
        required_stable: int, opened_ms: Optional[int] = None,
    ) -> HoldEpisodeRecord:
        now_ms = int(time.time() * 1000) if opened_ms is None else opened_ms
        with self._immediate_tx() as cur:
            existing = cur.execute(
                "SELECT episode_id FROM chamber_hold_episodes WHERE chamber_idx=? AND status=?",
                (chamber_idx, HOLD_STATUS_HELD),
            ).fetchone()
            if existing is not None:
                raise OptimisticLockError(
                    f"Chamber {chamber_idx} already has open hold episode {int(existing['episode_id'])}"
                )
            cur.execute(
                "INSERT INTO chamber_hold_episodes (chamber_idx,status,reason,opened_ms,"
                "effective_watermark_ms,consecutive_stable,required_stable,released_ms,"
                "recovery_effective_ms,last_batch_key,updated_ms,opened_batch_watermark)"
                " VALUES (?,?,?,?,?,0,?,NULL,NULL,'',?,"
                "COALESCE((SELECT MAX(rowid) FROM chamber_batches),0))",
                (chamber_idx, HOLD_STATUS_HELD, reason, now_ms, effective_watermark_ms,
                 required_stable, now_ms),
            )
            episode_id = int(cur.lastrowid)
            return self._row_to_hold_episode(
                cur.execute("SELECT * FROM chamber_hold_episodes WHERE episode_id=?", (episode_id,)).fetchone()
            )

    def get_open_hold_episode(self, chamber_idx: int) -> Optional[HoldEpisodeRecord]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM chamber_hold_episodes WHERE chamber_idx=? AND status=? "
                "ORDER BY episode_id DESC LIMIT 1",
                (chamber_idx, HOLD_STATUS_HELD),
            ).fetchone()
            return None if row is None else self._row_to_hold_episode(row)

    def list_open_hold_episodes(self) -> List[HoldEpisodeRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM chamber_hold_episodes WHERE status=? ORDER BY chamber_idx ASC",
                (HOLD_STATUS_HELD,),
            ).fetchall()
            return [self._row_to_hold_episode(r) for r in rows]

    def list_released_hold_episodes(self, limit: int = 64) -> List[HoldEpisodeRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM chamber_hold_episodes WHERE status=? "
                "ORDER BY episode_id DESC LIMIT ?",
                (HOLD_STATUS_RELEASED, max(1, limit)),
            ).fetchall()
            return [self._row_to_hold_episode(r) for r in rows]

    def record_hold_adjudication(
        self, batch_key: str, chamber_idx: int, episode_id: int, decision: str,
        valid_count: int, width_mean_mm: float, width_std_mm: float,
        consecutive_stable_after: int, released: bool, receipt_digest: str,
        recovery_effective_ms: Optional[int] = None, released_ms: Optional[int] = None,
    ) -> tuple[HoldAdjudicationReceipt, bool]:
        """Atomically persist one adjudication receipt and the episode progress.

        The (batch_key, chamber_idx) primary key makes retries idempotent: a replay
        returns the stored receipt with duplicate_replay=True and never moves the
        consecutive-stability counter twice (同批重试不重复放行).
        """
        now_ms = int(time.time() * 1000)
        with self._immediate_tx() as cur:
            existing = cur.execute(
                "SELECT * FROM hold_adjudication_receipts WHERE batch_key=? AND chamber_idx=?",
                (batch_key, chamber_idx),
            ).fetchone()
            if existing is not None:
                return self._row_to_hold_receipt(existing, duplicate=True), False
            cur.execute(
                "INSERT INTO hold_adjudication_receipts VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (
                    batch_key, chamber_idx, episode_id, decision, valid_count,
                    width_mean_mm, width_std_mm, consecutive_stable_after,
                    1 if released else 0, receipt_digest, now_ms,
                ),
            )
            if released:
                cur.execute(
                    "UPDATE chamber_hold_episodes SET status=?, consecutive_stable=?, "
                    "last_batch_key=?, released_ms=?, recovery_effective_ms=?, updated_ms=? "
                    "WHERE episode_id=?",
                    (
                        HOLD_STATUS_RELEASED, consecutive_stable_after, batch_key,
                        now_ms if released_ms is None else released_ms,
                        recovery_effective_ms, now_ms, episode_id,
                    ),
                )
            else:
                cur.execute(
                    "UPDATE chamber_hold_episodes SET consecutive_stable=?, last_batch_key=?, "
                    "updated_ms=? WHERE episode_id=? AND status=?",
                    (consecutive_stable_after, batch_key, now_ms, episode_id, HOLD_STATUS_HELD),
                )
            receipt = HoldAdjudicationReceipt(
                batch_key, chamber_idx, episode_id, decision, valid_count,
                width_mean_mm, width_std_mm, consecutive_stable_after,
                released, receipt_digest, False,
            )
            return receipt, True

    def get_hold_receipts_for_batch(self, batch_key: str) -> List[HoldAdjudicationReceipt]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM hold_adjudication_receipts WHERE batch_key=? ORDER BY chamber_idx ASC",
                (batch_key,),
            ).fetchall()
            return [self._row_to_hold_receipt(r, duplicate=False) for r in rows]

    def list_unsettled_hold_batches(self) -> List[Dict[str, object]]:
        """APPLIED batches registered after a hold opened but lacking its receipt.

        These are batches that still owe an adjudication receipt for an open hold
        episode (e.g. after a stream interruption); they must be backfilled and
        re-reviewed (补齐未结算批次再复核). "Registered after" is ordered by the
        monotonic chamber_batches rowid captured when the episode opened, so it
        never depends on wall-clock resolution (生效前批次不改账).
        """
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT e.episode_id AS episode_id, e.chamber_idx AS chamber_idx,
                       b.batch_key AS batch_key, b.created_ms AS created_ms
                FROM chamber_hold_episodes e
                JOIN chamber_batches b
                  ON b.status='APPLIED' AND b.rowid > e.opened_batch_watermark
                WHERE e.status=?
                  AND NOT EXISTS (
                      SELECT 1 FROM hold_adjudication_receipts r
                      WHERE r.batch_key = b.batch_key AND r.chamber_idx = e.chamber_idx
                  )
                ORDER BY b.rowid ASC
                """,
                (HOLD_STATUS_HELD,),
            ).fetchall()
            return [
                {
                    "episode_id": int(r["episode_id"]),
                    "chamber_idx": int(r["chamber_idx"]),
                    "batch_key": str(r["batch_key"]),
                    "created_ms": int(r["created_ms"]),
                }
                for r in rows
            ]

    def save_checkpoint(
        self, expected_version: int, expected_generation: int, watermark_ms: int,
        step_count: int, total_valid_count: int, width_scaled_sum: int, skew_scaled_sum: int,
        overfeed_param: float, expand_param: float, parity_digest: str, note: str = "",
    ) -> CheckpointSnapshot:
        with self._immediate_tx() as cur:
            active = cur.execute(
                "SELECT rule_version, generation_id FROM stenter_rules WHERE active=1 LIMIT 1"
            ).fetchone()
            if (
                active is None
                or int(active["rule_version"]) != expected_version
                or int(active["generation_id"]) != expected_generation
            ):
                raise OptimisticLockError(f"Checkpoint stale state: expected v{expected_version}/g{expected_generation}")
            cur.execute(
                "INSERT INTO weft_checkpoints (rule_version,generation_id,watermark_ms,step_count,"
                "total_valid_count,width_scaled_sum,skew_scaled_sum,overfeed_param,expand_param,"
                "parity_digest,note,created_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    expected_version, expected_generation, watermark_ms, step_count, total_valid_count,
                    width_scaled_sum, skew_scaled_sum, overfeed_param, expand_param,
                    parity_digest, note, int(time.time() * 1000),
                ),
            )
            ckpt_id = int(cur.lastrowid)
            return self._row_to_checkpoint(
                cur.execute("SELECT * FROM weft_checkpoints WHERE checkpoint_id=?", (ckpt_id,)).fetchone()
            )

    def latest_checkpoint(self, rule_version: Optional[int] = None) -> Optional[CheckpointSnapshot]:
        with self._lock:
            if rule_version is None:
                row = self._conn.execute("SELECT * FROM weft_checkpoints ORDER BY checkpoint_id DESC LIMIT 1").fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM weft_checkpoints WHERE rule_version=? ORDER BY checkpoint_id DESC LIMIT 1",
                    (rule_version,),
                ).fetchone()
            return None if row is None else self._row_to_checkpoint(row)

    def rollback_to_version(
        self, target_version: int, expected_current_version: int, reason: str = "operator_rollback"
    ) -> RollbackAudit:
        with self._immediate_tx() as cur:
            active = cur.execute(
                "SELECT rule_version, generation_id FROM stenter_rules WHERE active=1 LIMIT 1"
            ).fetchone()
            if active is None or int(active["rule_version"]) != expected_current_version:
                found = None if active is None else int(active["rule_version"])
                raise OptimisticLockError(f"Rollback expected active v{expected_current_version}, found {found}")
            if cur.execute("SELECT 1 FROM stenter_rules WHERE rule_version=?", (target_version,)).fetchone() is None:
                raise UnknownRuleVersionError(f"Rule version {target_version} not found")
            prev_ver, prev_gen = int(active["rule_version"]), int(active["generation_id"])
            new_gen = int(cur.execute("SELECT MAX(generation_id) FROM stenter_rules").fetchone()[0]) + 1
            cur.execute("UPDATE stenter_rules SET active=0 WHERE active=1")
            cur.execute(
                "UPDATE stenter_rules SET active=1, generation_id=?, updated_ms=? WHERE rule_version=?",
                (new_gen, int(time.time() * 1000), target_version),
            )
            cur.execute("UPDATE chamber_batches SET status='ROLLED_BACK' WHERE generation_id=? AND status='APPLIED'", (prev_gen,))
            invalidated = int(cur.rowcount)
            ckpt_row = cur.execute(
                "SELECT * FROM weft_checkpoints WHERE rule_version=? ORDER BY checkpoint_id DESC LIMIT 1",
                (target_version,),
            ).fetchone()
            restored = None if ckpt_row is None else self._row_to_checkpoint(ckpt_row)
            return RollbackAudit(prev_ver, prev_gen, target_version, new_gen, invalidated, restored, reason)

    def audit_summary(self) -> Dict[str, object]:
        with self._lock:
            active = self.get_active_rule()
            status_rows = self._conn.execute("SELECT status, COUNT(*) AS cnt FROM chamber_batches GROUP BY status").fetchall()
            ckpt_cnt = int(self._conn.execute("SELECT COUNT(*) FROM weft_checkpoints").fetchone()[0])
            hold_rows = self._conn.execute("SELECT status, COUNT(*) AS cnt FROM chamber_hold_episodes GROUP BY status").fetchall()
            receipt_cnt = int(self._conn.execute("SELECT COUNT(*) FROM hold_adjudication_receipts").fetchone()[0])
            latest = self.latest_checkpoint(active.rule_version)
            return {
                "active_rule": active.to_dict(),
                "rule_count": len(self.list_rules()),
                "batch_status_counts": {str(r["status"]): int(r["cnt"]) for r in status_rows},
                "checkpoint_count": ckpt_cnt,
                "hold_episode_status_counts": {str(r["status"]): int(r["cnt"]) for r in hold_rows},
                "hold_receipt_count": receipt_cnt,
                "latest_checkpoint": None if latest is None else latest.to_dict(),
            }

"""Durable retry/CDC exercise: python3 -m labs.production.correctness_lab.

This single-database transaction model is NOT a distributed exactly-once sink.
The demo uses disposable isolated files, never a user-supplied database.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile


class InjectedCrash(RuntimeError):
    """Model a failed acknowledgement before or after a transaction commit."""


@dataclass(frozen=True)
class Change:
    order_id: str
    version: int
    op: str
    amount_cents: int

    def validate(self) -> None:
        if not isinstance(self.order_id, str) or not self.order_id.strip():
            raise ValueError("order_id must be nonempty")
        if type(self.version) is not int or not 0 < self.version <= 2**63 - 1:
            raise ValueError("version must be a positive signed-64-bit integer")
        if self.op not in ("upsert", "delete"):
            raise ValueError("op must be upsert or delete")
        if type(self.amount_cents) is not int or not 0 <= self.amount_cents <= 2**63 - 1:
            raise ValueError("amount_cents must be a nonnegative signed-64-bit integer")
        if self.op == "delete" and self.amount_cents != 0:
            raise ValueError("delete uses amount_cents=0; its version is retained")


def fingerprint(payload) -> str:
    wire = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(wire.encode("utf-8")).hexdigest()


class VersionedSink:
    def __init__(self, path: Path):
        self.db = sqlite3.connect(str(path), isolation_level=None)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY, version INTEGER NOT NULL,
                deleted INTEGER NOT NULL, amount_cents INTEGER NOT NULL,
                payload_hash TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS committed_batches (
                pipeline_id TEXT NOT NULL, batch_id TEXT NOT NULL,
                payload_hash TEXT NOT NULL, PRIMARY KEY (pipeline_id, batch_id)
            );
        """)

    def close(self) -> None:
        self.db.close()

    def active_total(self) -> int:
        # Python integers avoid SQLite SUM overflow in this tiny oracle.
        return sum(row[0] for row in self.db.execute(
            "SELECT amount_cents FROM orders WHERE deleted = 0"
        ))

    def apply_batch(self, pipeline_id: str, batch_id: str, changes, crash=None) -> str:
        """Commit versions + replay marker atomically, or roll back both.

        Version is a per-order source sequence, NOT a wall-clock timestamp.
        Tombstones retain delete versions. Equal-version conflicting data fails.
        """
        if not all(isinstance(key, str) and key.strip() for key in (pipeline_id, batch_id)):
            raise ValueError("pipeline_id and batch_id must be nonempty")
        if crash not in (None, "before_commit", "after_commit"):
            raise ValueError("unknown crash point")
        changes = list(changes)
        for change in changes:
            change.validate()
        batch_hash = fingerprint([asdict(change) for change in changes])
        self.db.execute("BEGIN IMMEDIATE")
        try:
            previous = self.db.execute(
                "SELECT payload_hash FROM committed_batches WHERE pipeline_id=? AND batch_id=?",
                (pipeline_id, batch_id),
            ).fetchone()
            if previous:
                if previous[0] != batch_hash:
                    raise ValueError("batch identity reused for different input")
                self.db.execute("COMMIT")
                return "already_committed"
            for change in changes:
                row_hash = fingerprint(asdict(change))
                previous = self.db.execute(
                    "SELECT version, payload_hash FROM orders WHERE order_id=?", (change.order_id,)
                ).fetchone()
                if previous and change.version <= previous[0]:
                    if change.version == previous[0] and row_hash != previous[1]:
                        raise ValueError("same source version has conflicting payload")
                    continue
                self.db.execute("""
                    INSERT INTO orders VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(order_id) DO UPDATE SET
                        version=excluded.version, deleted=excluded.deleted,
                        amount_cents=excluded.amount_cents, payload_hash=excluded.payload_hash
                """, (change.order_id, change.version, int(change.op == "delete"),
                      change.amount_cents, row_hash))
            self.db.execute("INSERT INTO committed_batches VALUES (?, ?, ?)",
                            (pipeline_id, batch_id, batch_hash))
            if crash == "before_commit":
                raise InjectedCrash("before commit: transaction must disappear")
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise
        if crash == "after_commit":
            raise InjectedCrash("after commit: data exists but caller did not get ACK")
        return "committed"


def run_demo() -> dict:
    initial = [Change("A", 1, "upsert", 10_000), Change("B", 1, "upsert", 5_000)]
    report = {"naive_additive_retry_cents": 2 * sum(c.amount_cents for c in initial)}
    with tempfile.TemporaryDirectory(prefix="pipeline-correctness-") as directory:
        for crash in ("before_commit", "after_commit"):
            path = Path(directory) / (crash + ".sqlite")
            sink = VersionedSink(path)
            try:
                sink.apply_batch("orders-v1", "b1", initial, crash=crash)
            except InjectedCrash:
                pass
            finally:
                sink.close()
            sink = VersionedSink(path)  # Reopen: no reliance on Python in-memory state.
            try:
                before_retry = sink.active_total()
                status = sink.apply_batch("orders-v1", "b1", initial)
                report[crash] = {"before_retry_cents": before_retry,
                                 "retry_status": status, "after_retry_cents": sink.active_total()}
                assert sink.active_total() == 15_000
                sink.apply_batch("orders-v1", "b2", [Change("A", 2, "upsert", 12_000)])
                assert sink.active_total() == 17_000
                sink.apply_batch("orders-v1", "b3", [Change("A", 3, "delete", 0)])
                sink.apply_batch("orders-v1", "b4", [Change("A", 2, "upsert", 12_000)])
                assert sink.active_total() == 5_000
                sink.apply_batch("orders-v1", "b5", [Change("B", 2, "upsert", 7_000)])
                report[crash]["after_cdc_cents"] = sink.active_total()
                assert sink.active_total() == 7_000
            finally:
                sink.close()
    report["checks_passed"] = True
    return report


if __name__ == "__main__":
    print(json.dumps(run_demo(), indent=2, ensure_ascii=False))

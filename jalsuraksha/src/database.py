"""SQLite WAL store-and-forward buffer for JalSuraksha edge resilience.

Guarantees:
1. Write-first durability: every sample is committed to SQLite before publish.
2. Crash safety: SQLite Write-Ahead Logging (WAL) mode enabled via ``schema.sql``.
3. Ordered replay: pending readings are fetched in strict chronological order
   (``ts_ms ASC, id ASC``) with original acquisition timestamps preserved.
4. Bounded capacity & eviction: when ``max_rows_per_node`` is reached, already
   synced rows are pruned first; if the queue is still full with unsynced rows,
   oldest unsynced rows are evicted (FIFO ring-buffer) so current flood/safety
   telemetry is never dropped in favour of stale readings.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
from pathlib import Path
import sqlite3
import sys
sys.dont_write_bytecode = True
import time
from typing import Dict, List, Optional, Sequence

from sensors import TelemetrySample


logger = logging.getLogger("jalsuraksha.storage")
DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


@dataclass(frozen=True)
class BufferedRecord:
    """Single row stored in ``telemetry_buffer``."""

    row_id: int
    node_id: str
    ts_ms: int
    values: Dict[str, float]
    synced: bool

    def to_thingsboard_entry(self) -> Dict[str, object]:
        """Return ThingsBoard client-stamped telemetry dict ``{ts, values}``."""
        return {"ts": self.ts_ms, "values": self.values}


@dataclass(frozen=True)
class BufferStats:
    """Snapshot of per-node buffer depth and lifecycle counters."""

    node_id: str
    pending_count: int
    synced_count: int
    total_enqueued: int
    total_synced: int
    total_evicted: int


class StoreAndForwardBuffer:
    """Thread-safe SQLite WAL buffer managing offline persistence and replay."""

    def __init__(
        self,
        db_path: Path | str,
        max_rows_per_node: int = 2500,
        schema_path: Path = DEFAULT_SCHEMA_PATH,
    ) -> None:
        if max_rows_per_node < 1:
            raise ValueError("max_rows_per_node must be >= 1")
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.max_rows_per_node = max_rows_per_node
        self._schema_sql = schema_path.read_text(encoding="utf-8")

        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=10.0,
            isolation_level=None,  # Explicit transaction control
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self) -> None:
        """Apply WAL pragmas and execute DDL from ``schema.sql``."""
        self._conn.executescript(self._schema_sql)
        mode = self._conn.execute("PRAGMA journal_mode;").fetchone()[0]
        if str(mode).lower() != "wal":
            logger.warning("Expected WAL journal_mode, got %s", mode)

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._conn.close()

    def _ensure_metrics_row(self, node_id: str) -> None:
        self._conn.execute(
            "INSERT OR IGNORE INTO buffer_metrics (node_id) VALUES (?)",
            (node_id,),
        )

    def enqueue(self, sample: TelemetrySample) -> int:
        """Persist a telemetry reading to SQLite before any network attempt.

        Enforces ``max_rows_per_node`` via two-tier eviction: synced rows are
        reclaimed first; if still at capacity, the oldest unsynced row(s) are
        evicted and logged. Returns the inserted SQLite row ID.
        """
        now_ms = int(time.time() * 1000)
        payload_json = json.dumps(sample.values, separators=(",", ":"), sort_keys=True)

        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._ensure_metrics_row(sample.node_id)
            evicted_unsynced = self._enforce_capacity_locked(sample.node_id, reserve=1, now_ms=now_ms)

            cur = self._conn.execute(
                """
                INSERT INTO telemetry_buffer (node_id, ts_ms, payload_json, synced, created_at_ms)
                VALUES (?, ?, ?, 0, ?)
                """,
                (sample.node_id, sample.ts_ms, payload_json, now_ms),
            )
            row_id = int(cur.lastrowid)

            self._conn.execute(
                """
                UPDATE buffer_metrics
                SET total_enqueued = total_enqueued + 1
                WHERE node_id = ?
                """,
                (sample.node_id,),
            )
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

        if evicted_unsynced > 0:
            logger.warning(
                "[BUFFER EVICTION] node=%s evicted=%d oldest unsynced row(s) (capacity=%d)",
                sample.node_id,
                evicted_unsynced,
                self.max_rows_per_node,
            )
        return row_id

    def _enforce_capacity_locked(self, node_id: str, reserve: int, now_ms: int) -> int:
        """Trim rows inside an active write transaction to stay within capacity."""
        total_rows = int(
            self._conn.execute(
                "SELECT COUNT(*) FROM telemetry_buffer WHERE node_id = ?",
                (node_id,),
            ).fetchone()[0]
        )
        overflow = (total_rows + reserve) - self.max_rows_per_node
        if overflow <= 0:
            return 0

        # Tier 1: Reclaim already-synced rows oldest-first (non-destructive to unsynced data)
        synced_ids = [
            r[0]
            for r in self._conn.execute(
                """
                SELECT id FROM telemetry_buffer
                WHERE node_id = ? AND synced = 1
                ORDER BY ts_ms ASC, id ASC
                LIMIT ?
                """,
                (node_id, overflow),
            ).fetchall()
        ]
        if synced_ids:
            placeholders = ",".join("?" for _ in synced_ids)
            self._conn.execute(
                f"DELETE FROM telemetry_buffer WHERE id IN ({placeholders})",
                synced_ids,
            )
            overflow -= len(synced_ids)

        if overflow <= 0:
            return 0

        # Tier 2: Buffer is saturated with unsynced readings -> evict oldest unsynced
        unsynced_ids = [
            r[0]
            for r in self._conn.execute(
                """
                SELECT id FROM telemetry_buffer
                WHERE node_id = ? AND synced = 0
                ORDER BY ts_ms ASC, id ASC
                LIMIT ?
                """,
                (node_id, overflow),
            ).fetchall()
        ]
        if unsynced_ids:
            placeholders = ",".join("?" for _ in unsynced_ids)
            self._conn.execute(
                f"DELETE FROM telemetry_buffer WHERE id IN ({placeholders})",
                unsynced_ids,
            )
            self._conn.execute(
                """
                UPDATE buffer_metrics
                SET total_evicted = total_evicted + ?, last_eviction_ms = ?
                WHERE node_id = ?
                """,
                (len(unsynced_ids), now_ms, node_id),
            )
        return len(unsynced_ids)

    def fetch_pending_batch(self, node_id: str, batch_size: int = 50) -> List[BufferedRecord]:
        """Return up to ``batch_size`` unsynced rows in strict chronological order."""
        if batch_size < 1:
            return []
        rows = self._conn.execute(
            """
            SELECT id, node_id, ts_ms, payload_json, synced
            FROM telemetry_buffer
            WHERE node_id = ? AND synced = 0
            ORDER BY ts_ms ASC, id ASC
            LIMIT ?
            """,
            (node_id, batch_size),
        ).fetchall()

        return [
            BufferedRecord(
                row_id=int(r["id"]),
                node_id=str(r["node_id"]),
                ts_ms=int(r["ts_ms"]),
                values=json.loads(r["payload_json"]),
                synced=bool(r["synced"]),
            )
            for r in rows
        ]

    def mark_synced(self, row_ids: Sequence[int]) -> int:
        """Mark rows as confirmed delivered after MQTT QoS 1 PUBACK."""
        if not row_ids:
            return 0
        now_ms = int(time.time() * 1000)
        placeholders = ",".join("?" for _ in row_ids)

        self._conn.execute("BEGIN IMMEDIATE")
        try:
            # Count affected rows per node so buffer_metrics stays exact
            counts = self._conn.execute(
                f"""
                SELECT node_id, COUNT(*) AS cnt
                FROM telemetry_buffer
                WHERE id IN ({placeholders}) AND synced = 0
                GROUP BY node_id
                """,
                list(row_ids),
            ).fetchall()

            cur = self._conn.execute(
                f"""
                UPDATE telemetry_buffer
                SET synced = 1, synced_at_ms = ?
                WHERE id IN ({placeholders}) AND synced = 0
                """,
                [now_ms, *row_ids],
            )
            updated = cur.rowcount

            for row in counts:
                self._ensure_metrics_row(row["node_id"])
                self._conn.execute(
                    """
                    UPDATE buffer_metrics
                    SET total_synced = total_synced + ?
                    WHERE node_id = ?
                    """,
                    (int(row["cnt"]), row["node_id"]),
                )
            self._conn.execute("COMMIT")
            return updated
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def get_pending_count(self, node_id: str) -> int:
        """Return current unsynced queue depth for ``node_id``."""
        return int(
            self._conn.execute(
                "SELECT COUNT(*) FROM telemetry_buffer WHERE node_id = ? AND synced = 0",
                (node_id,),
            ).fetchone()[0]
        )

    def get_stats(self, node_id: str) -> BufferStats:
        """Return detailed queue depth and cumulative counters for ``node_id``."""
        pending = self.get_pending_count(node_id)
        synced = int(
            self._conn.execute(
                "SELECT COUNT(*) FROM telemetry_buffer WHERE node_id = ? AND synced = 1",
                (node_id,),
            ).fetchone()[0]
        )
        m = self._conn.execute(
            """
            SELECT total_enqueued, total_synced, total_evicted
            FROM buffer_metrics
            WHERE node_id = ?
            """,
            (node_id,),
        ).fetchone()
        if m is None:
            return BufferStats(node_id, pending, synced, 0, 0, 0)
        return BufferStats(
            node_id=node_id,
            pending_count=pending,
            synced_count=synced,
            total_enqueued=int(m["total_enqueued"]),
            total_synced=int(m["total_synced"]),
            total_evicted=int(m["total_evicted"]),
        )


def watch_buffer(db_path: Path | str = Path(__file__).resolve().parent.parent / "buffer.db", interval_s: float = 2.0, once: bool = False) -> None:
    """Display a live auto-refreshing SQLite table summary in the terminal."""
    from datetime import datetime
    import sys

    sys.dont_write_bytecode = True
    path = Path(db_path)
    while True:
        if not once:
            print("\033[2J\033[H", end="")
        print(f"=== SQLite Live Monitor: {path.name} ({datetime.now().strftime('%H:%M:%S')}) ===")
        if not path.exists():
            print("Waiting for database file to be created...")
        else:
            conn = sqlite3.connect(str(path), timeout=5.0)
            try:
                summary = conn.execute(
                    """
                    SELECT node_id,
                           SUM(CASE WHEN synced = 0 THEN 1 ELSE 0 END) AS pending,
                           SUM(CASE WHEN synced = 1 THEN 1 ELSE 0 END) AS synced,
                           COUNT(*) AS total
                    FROM telemetry_buffer
                    GROUP BY node_id
                    ORDER BY node_id
                    """
                ).fetchall()
                print(f"{'Node':<8} | {'Pending (synced=0)':<18} | {'Synced (synced=1)':<17} | {'Total':<6}")
                print("-" * 58)
                for nid, pend, syncd, tot in summary:
                    print(f"{nid:<8} | {pend:<18} | {syncd:<17} | {tot:<6}")

                recent = conn.execute(
                    """
                    SELECT id, node_id, ts_ms, payload_json, synced
                    FROM telemetry_buffer
                    ORDER BY id DESC
                    LIMIT 8
                    """
                ).fetchall()
                print("\nLatest 8 Rows:")
                print(f"{'ID':<6} | {'Node':<7} | {'Time':<8} | {'Turb':<7} | {'pH':<5} | {'TDS':<5} | {'Synced'}")
                print("-" * 60)
                for rid, nid, ts_ms, pjson, synced in recent:
                    vals = json.loads(pjson)
                    t_str = datetime.fromtimestamp(ts_ms / 1000.0).strftime("%H:%M:%S")
                    print(
                        f"{rid:<6} | {nid:<7} | {t_str} | "
                        f"{vals.get('turbidity_ntu', 0):<7.1f} | {vals.get('ph', 0):<5.2f} | "
                        f"{vals.get('tds_ppm', 0):<5.0f} | {synced}"
                    )
            except sqlite3.OperationalError as exc:
                print(f"DB busy/initializing: {exc}")
            finally:
                conn.close()
        if once:
            break
        time.sleep(interval_s)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Live auto-refreshing SQLite buffer viewer")
    parser.add_argument("--db", default=str(Path(__file__).resolve().parent.parent / "buffer.db"))
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    try:
        watch_buffer(args.db, interval_s=args.interval, once=args.once)
    except KeyboardInterrupt:
        pass

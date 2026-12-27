"""Persistent local operation log for offline durability.

Stores serialized CausalMessages so that:
  - Ops created while disconnected survive process restart.
  - Replay uses the ORIGINAL causal context, not a recomputed one.
  - Duplicate insertion is impossible (UNIQUE on site_id + counter).

Backend: SQLite with WAL journaling for crash-safe atomic writes.
"""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from typing import Self

from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.sync.wire_format import CausalMessage


class OpLog:
    """Append-only SQLite-backed log of locally generated operations.

    Thread-safe: the connection is opened with ``check_same_thread=False``
    and every operation is serialized by an internal lock. ``close()``
    is idempotent; using a closed log raises ``sqlite3.ProgrammingError``.
    """

    _SCHEMA = """
        CREATE TABLE IF NOT EXISTS op_log (
            site_id   TEXT    NOT NULL,
            counter   INTEGER NOT NULL,
            payload   TEXT    NOT NULL,
            flushed   INTEGER NOT NULL DEFAULT 0,
            seq       INTEGER PRIMARY KEY AUTOINCREMENT,
            UNIQUE(site_id, counter)
        );
        CREATE INDEX IF NOT EXISTS idx_flushed ON op_log(flushed, seq);
        CREATE TABLE IF NOT EXISTS checkpoint (
            id      INTEGER PRIMARY KEY CHECK (id = 1),
            payload TEXT NOT NULL,
            saved_at TEXT NOT NULL DEFAULT (datetime('now'))
        );
    """

    def __init__(self, db_path: str | Path) -> None:
        self._lock = threading.RLock()
        self._closed = False
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(self._SCHEMA)
        self._conn.commit()

    def _ensure_open(self) -> None:
        if self._closed:
            raise sqlite3.ProgrammingError("Cannot operate on a closed OpLog")

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def append(self, msg: CausalMessage) -> bool:
        """Persist an op. Returns False if already present (idempotent)."""
        with self._lock:
            self._ensure_open()
            return self._append_locked(msg)

    def _append_locked(self, msg: CausalMessage) -> bool:
        try:
            self._conn.execute(
                "INSERT INTO op_log (site_id, counter, payload) VALUES (?, ?, ?)",
                (str(msg.op.op_id.site_id), msg.op.op_id.counter, msg.to_json()),
            )
        except sqlite3.IntegrityError:
            return False
        self._conn.commit()
        return True

    def pending(self, limit: int | None = None) -> list[CausalMessage]:
        """Unflushed ops in creation order (seq preserves causal order)."""
        with self._lock:
            self._ensure_open()
            return self._pending_locked(limit)

    def _pending_locked(self, limit: int | None = None) -> list[CausalMessage]:
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int):
                raise TypeError(f"limit must be an int or None, got {type(limit).__name__}")
            if limit < 0:
                raise ValueError(f"limit must be >= 0, got {limit}")
        if limit is not None:
            rows = self._conn.execute(
                "SELECT payload FROM op_log WHERE flushed = 0 ORDER BY seq LIMIT ?",
                (limit,),
            )
        else:
            rows = self._conn.execute(
                "SELECT payload FROM op_log WHERE flushed = 0 ORDER BY seq", ()
            )
        return [CausalMessage.from_json(r[0]) for r in rows]

    def mark_flushed(self, ops: list[CausalMessage]) -> None:
        """Mark ops delivered to at least one peer. Does NOT delete them."""
        with self._lock:
            self._ensure_open()
            self._mark_flushed_locked(ops)

    def _mark_flushed_locked(self, ops: list[CausalMessage]) -> None:
        self._conn.executemany(
            "UPDATE op_log SET flushed = 1 WHERE site_id = ? AND counter = ?",
            [(str(m.op.op_id.site_id), m.op.op_id.counter) for m in ops],
        )
        self._conn.commit()

    def pending_count(self) -> int:
        """Return the number of unflushed operations."""
        with self._lock:
            self._ensure_open()
            row = self._conn.execute("SELECT COUNT(*) FROM op_log WHERE flushed = 0", ()).fetchone()
            return int(row[0])

    def prune(self, min_ack_vv: VersionVector, grace_ops: int = 1000) -> int:
        with self._lock:
            self._ensure_open()
            return self._prune_locked(min_ack_vv, grace_ops)

    def _prune_locked(self, min_ack_vv: VersionVector, grace_ops: int = 1000) -> int:
        """Delete flushed ops acknowledged by all known peers.

        An op (site_id, counter) is prunable when:
          1. It is marked flushed.
          2. min_ack_vv[site_id] >= counter (every peer has seen it).
          3. It is not among the newest `grace_ops` flushed rows.

        The grace_ops margin protects against mis-tracked ACKs.

        Returns the number of deleted rows.
        """
        if isinstance(grace_ops, bool) or not isinstance(grace_ops, int):
            raise TypeError(f"grace_ops must be an int, got {type(grace_ops).__name__}")
        if grace_ops < 0:
            raise ValueError(f"grace_ops must be >= 0, got {grace_ops}")
        if not isinstance(min_ack_vv, VersionVector):
            raise TypeError(f"min_ack_vv must be a VersionVector, got {type(min_ack_vv).__name__}")
        # SQL-side selection: one indexed DELETE instead of loading the
        # whole flushed table into Python and interpolating an unbounded
        # seq IN (...) list (which also hits SQLite variable limits).
        ack_items = list(min_ack_vv.to_dict().items())
        if not ack_items:
            return 0

        params: list[object] = []
        where = ["flushed = 1"]
        if grace_ops > 0:
            flushed_count = int(
                self._conn.execute("SELECT COUNT(*) FROM op_log WHERE flushed = 1", ()).fetchone()[
                    0
                ]
            )
            if flushed_count <= grace_ops:
                return 0
            # Candidates are all but the newest grace_ops flushed rows:
            # everything with seq below the grace-th newest row's seq.
            cutoff_seq = self._conn.execute(
                "SELECT seq FROM op_log WHERE flushed = 1 ORDER BY seq DESC LIMIT 1 OFFSET ?",
                (grace_ops - 1,),
            ).fetchone()[0]
            where.append("seq < ?")
            params.append(cutoff_seq)

        ack_clause = " OR ".join("(site_id = ? AND counter <= ?)" for _ in ack_items)
        where.append(f"({ack_clause})")
        for site_id_str, counter in ack_items:
            params.extend([site_id_str, counter])

        cursor = self._conn.execute(
            f"DELETE FROM op_log WHERE {' AND '.join(where)}",
            params,
        )
        self._conn.commit()
        return int(cursor.rowcount)

    def close(self) -> None:
        """Close the underlying SQLite connection. Idempotent."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._conn.close()

    def save_checkpoint(self, state_json: str) -> None:
        """Save a document snapshot. Replaces any previous checkpoint."""
        with self._lock:
            self._ensure_open()
            self._conn.execute(
                "INSERT INTO checkpoint (id, payload) VALUES (1, ?) "
                "ON CONFLICT(id) DO UPDATE SET payload = excluded.payload, "
                "saved_at = datetime('now')",
                (state_json,),
            )
            self._conn.commit()

    def load_checkpoint(self) -> str | None:
        """Load the most recent document snapshot, or None if empty."""
        with self._lock:
            self._ensure_open()
            row = self._conn.execute("SELECT payload FROM checkpoint WHERE id = 1", ()).fetchone()
            return row[0] if row else None

"""Persistent local operation log for offline durability.

Stores serialized CausalMessages so that:
  - Ops created while disconnected survive process restart.
  - Replay uses the ORIGINAL causal context, not a recomputed one.
  - Duplicate insertion is impossible (UNIQUE on site_id + counter).

Backend: SQLite with WAL journaling for crash-safe atomic writes.
"""

from __future__ import annotations

import sqlite3
import uuid
from pathlib import Path
from typing import Self

from src.sync.version_vector import VersionVector
from src.sync.wire_format import CausalMessage


class OpLog:
    """Append-only SQLite-backed log of locally generated operations."""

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
        self._conn = sqlite3.connect(str(db_path))
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(self._SCHEMA)
        self._conn.commit()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def append(self, msg: CausalMessage) -> bool:
        """Persist an op. Returns False if already present (idempotent)."""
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
        self._conn.executemany(
            "UPDATE op_log SET flushed = 1 WHERE site_id = ? AND counter = ?",
            [(str(m.op.op_id.site_id), m.op.op_id.counter) for m in ops],
        )
        self._conn.commit()

    def pending_count(self) -> int:
        """Return the number of unflushed operations."""
        row = self._conn.execute("SELECT COUNT(*) FROM op_log WHERE flushed = 0", ()).fetchone()
        return int(row[0])

    def prune(self, min_ack_vv: VersionVector, grace_ops: int = 1000) -> int:
        """Delete flushed ops acknowledged by all known peers.

        An op (site_id, counter) is prunable when:
          1. It is marked flushed.
          2. min_ack_vv[site_id] >= counter (every peer has seen it).
          3. It is not among the newest `grace_ops` flushed rows.

        The grace_ops margin protects against mis-tracked ACKs.

        Returns the number of deleted rows.
        """
        rows = self._conn.execute(
            "SELECT seq, site_id, counter FROM op_log WHERE flushed = 1 ORDER BY seq"
        ).fetchall()

        if grace_ops > 0 and len(rows) <= grace_ops:
            return 0

        candidates = rows[:-grace_ops] if grace_ops > 0 else rows
        prunable_seqs: list[int] = []
        for seq, site_id_str, counter in candidates:
            if min_ack_vv.get(uuid.UUID(site_id_str)) >= counter:
                prunable_seqs.append(seq)

        if not prunable_seqs:
            return 0

        placeholders = ",".join("?" for _ in prunable_seqs)
        self._conn.execute(
            f"DELETE FROM op_log WHERE seq IN ({placeholders})",
            prunable_seqs,
        )
        self._conn.commit()
        return len(prunable_seqs)

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._conn.close()

    def save_checkpoint(self, state_json: str) -> None:
        """Save a document snapshot. Replaces any previous checkpoint."""
        self._conn.execute(
            "INSERT INTO checkpoint (id, payload) VALUES (1, ?) "
            "ON CONFLICT(id) DO UPDATE SET payload = excluded.payload, "
            "saved_at = datetime('now')",
            (state_json,),
        )
        self._conn.commit()

    def load_checkpoint(self) -> str | None:
        """Load the most recent document snapshot, or None if empty."""
        row = self._conn.execute("SELECT payload FROM checkpoint WHERE id = 1", ()).fetchone()
        return row[0] if row else None

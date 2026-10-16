"""Unit tests for the persistent OpLog (WBS 5.1)."""

from __future__ import annotations

import sqlite3
import uuid
from pathlib import Path

import pytest

from src.core.identifier import OpId
from src.core.operations import InsertOp
from src.sync.op_log import OpLog
from src.sync.version_vector import VersionVector
from src.sync.wire_format import CausalMessage

SITE_A = uuid.UUID("00000000-0000-0000-0000-000000000001")


def _make_msg(counter: int, char: str = "A") -> CausalMessage:
    """Helper: build a CausalMessage with the given counter."""
    ctx = VersionVector()
    if counter > 1:
        ctx.set(SITE_A, counter - 1)
    op = InsertOp(
        op_id=OpId(counter=counter, site_id=SITE_A),
        char=char,
        parent_id=(OpId(counter=counter - 1, site_id=SITE_A) if counter > 1 else None),
    )
    return CausalMessage(op=op, sender_id=SITE_A, causal_context=ctx)


class TestOpLog:
    def test_append_and_pending_roundtrip(self, tmp_path: Path) -> None:
        """Appended message is recovered via pending()."""
        with OpLog(tmp_path / "test.db") as log:
            msg = _make_msg(1)
            assert log.append(msg) is True
            pending = log.pending()
            assert len(pending) == 1
            assert pending[0].op.op_id.counter == 1
            assert pending[0].sender_id == SITE_A

    def test_duplicate_append_returns_false(self, tmp_path: Path) -> None:
        """Inserting the same op twice is idempotent."""
        with OpLog(tmp_path / "test.db") as log:
            msg = _make_msg(1)
            assert log.append(msg) is True
            assert log.append(msg) is False
            assert log.pending_count() == 1

    def test_ordering_preserved_across_many_ops(self, tmp_path: Path) -> None:
        """100 ops come back in insertion order."""
        with OpLog(tmp_path / "test.db") as log:
            for i in range(1, 101):
                log.append(_make_msg(i, char=str(i % 10)))
            pending = log.pending()
            assert len(pending) == 100
            counters = [m.op.op_id.counter for m in pending]
            assert counters == list(range(1, 101))

    def test_reopen_db_recovers_pending(self, tmp_path: Path) -> None:
        """Ops survive close/reopen (crash recovery)."""
        db = tmp_path / "test.db"

        # First session: append 3 ops
        with OpLog(db) as log:
            for i in range(1, 4):
                log.append(_make_msg(i))

        # Second session: recover
        with OpLog(db) as log:
            pending = log.pending()
            assert len(pending) == 3
            assert [m.op.op_id.counter for m in pending] == [1, 2, 3]
            # Verify original causal contexts are preserved
            assert pending[0].causal_context.get(SITE_A) == 0
            assert pending[2].causal_context.get(SITE_A) == 2

    def test_mark_flushed_excludes_from_pending(self, tmp_path: Path) -> None:
        """Flushed ops are excluded from pending() but not deleted."""
        with OpLog(tmp_path / "test.db") as log:
            msg1 = _make_msg(1)
            msg2 = _make_msg(2)
            log.append(msg1)
            log.append(msg2)

            log.mark_flushed([msg1])

            pending = log.pending()
            assert len(pending) == 1
            assert pending[0].op.op_id.counter == 2
            assert log.pending_count() == 1

    def test_pending_limit(self, tmp_path: Path) -> None:
        """limit parameter caps the number of returned ops."""
        with OpLog(tmp_path / "test.db") as log:
            for i in range(1, 6):
                log.append(_make_msg(i))
            limited = log.pending(limit=3)
            assert len(limited) == 3
            assert [m.op.op_id.counter for m in limited] == [1, 2, 3]

    def test_context_manager_closes_connection(self, tmp_path: Path) -> None:
        """Connection is closed after exiting the with block."""
        db = tmp_path / "test.db"
        log = OpLog(db)
        log.append(_make_msg(1))
        log.close()
        with pytest.raises(sqlite3.ProgrammingError):
            log.pending()

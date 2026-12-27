"""Unit tests for the persistent OpLog (WBS 5.1 + 5.4a)."""

from __future__ import annotations

import sqlite3
import uuid
from pathlib import Path

import pytest

from convergence_crdt.core.identifier import OpId
from convergence_crdt.core.operations import InsertOp
from convergence_crdt.sync.op_log import OpLog
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.sync.wire_format import CausalMessage

SITE_A = uuid.UUID("00000000-0000-0000-0000-000000000001")
SITE_B = uuid.UUID("00000000-0000-0000-0000-000000000002")


def _make_msg(counter: int, char: str = "A", site: uuid.UUID = SITE_A) -> CausalMessage:
    """Helper: build a CausalMessage with the given counter."""
    ctx = VersionVector()
    if counter > 1:
        ctx.set(site, counter - 1)
    op = InsertOp(
        op_id=OpId(counter=counter, site_id=site),
        char=char,
        parent_id=(OpId(counter=counter - 1, site_id=site) if counter > 1 else None),
    )
    return CausalMessage(op=op, sender_id=site, causal_context=ctx)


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

        with OpLog(db) as log:
            for i in range(1, 4):
                log.append(_make_msg(i))

        with OpLog(db) as log:
            pending = log.pending()
            assert len(pending) == 3
            assert [m.op.op_id.counter for m in pending] == [1, 2, 3]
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


class TestOpLogPrune:
    def test_prune_removes_dominated_flushed_ops(self, tmp_path: Path) -> None:
        """Flushed ops dominated by min_ack_vv are deleted."""
        with OpLog(tmp_path / "test.db") as log:
            msgs = [_make_msg(i) for i in range(1, 6)]
            for m in msgs:
                log.append(m)
            log.mark_flushed(msgs)

            ack_vv = VersionVector()
            ack_vv.set(SITE_A, 5)

            pruned = log.prune(ack_vv, grace_ops=0)
            assert pruned == 5
            assert log.pending_count() == 0

    def test_prune_respects_grace_ops(self, tmp_path: Path) -> None:
        """Newest grace_ops flushed rows are never pruned."""
        with OpLog(tmp_path / "test.db") as log:
            msgs = [_make_msg(i) for i in range(1, 6)]
            for m in msgs:
                log.append(m)
            log.mark_flushed(msgs)

            ack_vv = VersionVector()
            ack_vv.set(SITE_A, 5)

            pruned = log.prune(ack_vv, grace_ops=2)
            assert pruned == 3  # 5 total - 2 grace = 3 pruned

    def test_prune_skips_unflushed_ops(self, tmp_path: Path) -> None:
        """Unflushed ops are never pruned regardless of VV."""
        with OpLog(tmp_path / "test.db") as log:
            for i in range(1, 4):
                log.append(_make_msg(i))

            ack_vv = VersionVector()
            ack_vv.set(SITE_A, 10)

            pruned = log.prune(ack_vv, grace_ops=0)
            assert pruned == 0
            assert log.pending_count() == 3

    def test_prune_skips_non_dominated_ops(self, tmp_path: Path) -> None:
        """Ops not yet acknowledged by all peers are preserved."""
        with OpLog(tmp_path / "test.db") as log:
            msgs = [_make_msg(i) for i in range(1, 4)]
            for m in msgs:
                log.append(m)
            log.mark_flushed(msgs)

            ack_vv = VersionVector()
            ack_vv.set(SITE_A, 2)  # Only acked up to counter 2

            pruned = log.prune(ack_vv, grace_ops=0)
            assert pruned == 2  # Counters 1 and 2 pruned, 3 preserved

    def test_prune_multi_site(self, tmp_path: Path) -> None:
        """Prune correctly handles ops from multiple sites."""
        with OpLog(tmp_path / "test.db") as log:
            a_msgs = [_make_msg(i, site=SITE_A) for i in range(1, 3)]
            b_msgs = [_make_msg(i, site=SITE_B) for i in range(1, 3)]
            for m in a_msgs + b_msgs:
                log.append(m)
            log.mark_flushed(a_msgs + b_msgs)

            ack_vv = VersionVector()
            ack_vv.set(SITE_A, 2)  # All of A acked
            ack_vv.set(SITE_B, 1)  # Only B:1 acked

            pruned = log.prune(ack_vv, grace_ops=0)
            assert pruned == 3  # A:1, A:2, B:1 pruned; B:2 preserved

    def test_prune_noop_when_under_grace(self, tmp_path: Path) -> None:
        """No pruning when total flushed rows <= grace_ops."""
        with OpLog(tmp_path / "test.db") as log:
            msgs = [_make_msg(i) for i in range(1, 3)]
            for m in msgs:
                log.append(m)
            log.mark_flushed(msgs)

            ack_vv = VersionVector()
            ack_vv.set(SITE_A, 10)

            pruned = log.prune(ack_vv, grace_ops=100)
            assert pruned == 0


class TestCheckpoint:
    """Tests for document state checkpointing."""

    def test_save_and_load_checkpoint(self, tmp_path: Path) -> None:
        """Checkpoint survives save/load roundtrip."""
        from convergence_crdt.sync.op_log import OpLog

        db = tmp_path / "test.db"
        with OpLog(db) as log:
            assert log.load_checkpoint() is None
            log.save_checkpoint('{"text": "hello"}')
            assert log.load_checkpoint() == '{"text": "hello"}'

    def test_checkpoint_overwrites(self, tmp_path: Path) -> None:
        """Second save replaces the first."""
        from convergence_crdt.sync.op_log import OpLog

        db = tmp_path / "test.db"
        with OpLog(db) as log:
            log.save_checkpoint("v1")
            log.save_checkpoint("v2")
            assert log.load_checkpoint() == "v2"

    def test_checkpoint_with_document(self, tmp_path: Path) -> None:
        """Full document serialize -> checkpoint -> deserialize roundtrip."""
        from convergence_crdt.model.document import Document
        from convergence_crdt.sync.op_log import OpLog

        doc = Document()
        doc.insert_at(0, "h")
        doc.insert_at(1, "i")

        db = tmp_path / "test.db"
        with OpLog(db) as log:
            log.save_checkpoint(doc.serialize())

        with OpLog(db) as log2:
            restored = Document.deserialize(log2.load_checkpoint())
            assert restored.get_text() == "hi"

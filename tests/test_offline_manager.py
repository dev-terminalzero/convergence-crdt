"""Unit tests for OfflineManager (WBS 5.2)."""

from __future__ import annotations

import uuid
from pathlib import Path

from convergence_crdt.core.identifier import OpId
from convergence_crdt.core.operations import InsertOp
from convergence_crdt.sync.offline_manager import OfflineManager
from convergence_crdt.sync.op_log import OpLog
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.sync.wire_format import CausalMessage

SITE_A = uuid.UUID("00000000-0000-0000-0000-000000000001")


def _make_op(counter: int, char: str = "A") -> InsertOp:
    """Helper: build an InsertOp with the given counter."""
    return InsertOp(
        op_id=OpId(counter=counter, site_id=SITE_A),
        char=char,
        parent_id=(OpId(counter=counter - 1, site_id=SITE_A) if counter > 1 else None),
    )


class TestOfflineManager:
    def test_online_op_flushed_immediately(self, tmp_path: Path) -> None:
        """Op recorded while online is sent and flushed."""
        sent: list[CausalMessage] = []
        vv = VersionVector()

        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=lambda m: sent.append(m) or True)
            mgr.record_local_op(_make_op(1))

            assert len(sent) == 1
            assert log.pending_count() == 0

    def test_offline_op_logged_but_not_sent(self, tmp_path: Path) -> None:
        """Op recorded while offline is persisted but not sent."""
        sent: list[CausalMessage] = []
        vv = VersionVector()

        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=lambda m: sent.append(m) or True)
            mgr.go_offline()
            mgr.record_local_op(_make_op(1))

            assert len(sent) == 0
            assert log.pending_count() == 1
            assert mgr.backlog == 1

    def test_reconnect_drains_all_in_order(self, tmp_path: Path) -> None:
        """Reconnect replays all pending ops in causal order."""
        sent: list[CausalMessage] = []
        vv = VersionVector()

        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=lambda m: sent.append(m) or True)
            mgr.go_offline()

            for i in range(1, 4):
                mgr.record_local_op(_make_op(i, char=str(i)))

            assert len(sent) == 0
            assert mgr.backlog == 3

            replayed = mgr.reconnect()

            assert replayed == 3
            assert len(sent) == 3
            assert [m.op.op_id.counter for m in sent] == [1, 2, 3]
            assert mgr.backlog == 0

    def test_mid_drain_failure_stops_replay(self, tmp_path: Path) -> None:
        """Reconnect stops at first failed send, preserving causal order."""
        sent: list[CausalMessage] = []
        call_count = 0

        def flaky_send(msg: CausalMessage) -> bool:
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                return False
            sent.append(msg)
            return True

        vv = VersionVector()

        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=flaky_send)
            mgr.go_offline()

            for i in range(1, 4):
                mgr.record_local_op(_make_op(i))

            replayed = mgr.reconnect()

            assert replayed == 1
            assert mgr.is_online is False
            assert mgr.backlog == 2

    def test_vv_advances_under_convention_1(self, tmp_path: Path) -> None:
        """Causal context excludes the op; VV advances after stamping."""
        sent: list[CausalMessage] = []
        vv = VersionVector()

        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=lambda m: sent.append(m) or True)

            mgr.record_local_op(_make_op(1))
            mgr.record_local_op(_make_op(2))
            mgr.record_local_op(_make_op(3))

            assert sent[0].causal_context.get(SITE_A) == 0
            assert sent[1].causal_context.get(SITE_A) == 1
            assert sent[2].causal_context.get(SITE_A) == 2
            assert vv.get(SITE_A) == 3

    def test_double_reconnect_is_noop(self, tmp_path: Path) -> None:
        """Second reconnect with empty backlog returns 0."""
        sent: list[CausalMessage] = []
        vv = VersionVector()

        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=lambda m: sent.append(m) or True)
            mgr.go_offline()
            mgr.record_local_op(_make_op(1))

            assert mgr.reconnect() == 1
            assert mgr.reconnect() == 0
            assert len(sent) == 1

    def test_send_exception_queues_op_and_goes_offline(self, tmp_path: Path) -> None:
        """A raising send callback must not crash the local edit path."""

        def boom(msg: CausalMessage) -> bool:
            raise ConnectionError("socket dropped")

        vv = VersionVector()
        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=boom)
            msg = mgr.record_local_op(_make_op(1))  # must not raise
            assert msg.op.op_id.counter == 1
            assert mgr.is_online is False
            assert mgr.backlog == 1
            assert vv.get(SITE_A) == 1

    def test_reconnect_send_exception_stops_replay(self, tmp_path: Path) -> None:
        calls = 0

        def flaky(msg: CausalMessage) -> bool:
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError("network down")
            return True

        vv = VersionVector()
        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=flaky)
            mgr.go_offline()
            for i in range(1, 4):
                mgr.record_local_op(_make_op(i))
            assert mgr.reconnect() == 1
            assert mgr.is_online is False
            assert mgr.backlog == 2

    def test_foreign_op_rejected_without_side_effects(self, tmp_path: Path) -> None:
        import uuid

        import pytest

        other = uuid.UUID(int=99)
        foreign = InsertOp(op_id=OpId(counter=7, site_id=other), char="x", parent_id=None)
        vv = VersionVector()
        with OpLog(tmp_path / "test.db") as log:
            mgr = OfflineManager(log, vv, SITE_A, send=lambda m: True)
            with pytest.raises(ValueError):
                mgr.record_local_op(foreign)
            assert vv.get(SITE_A) == 0
            assert vv.get(other) == 0
            assert mgr.backlog == 0

    def test_crash_recovery_integration(self, tmp_path: Path) -> None:
        """Ops survive manager teardown and are replayed on fresh reconnect."""
        db = tmp_path / "test.db"
        sent: list[CausalMessage] = []

        vv1 = VersionVector()
        with OpLog(db) as log1:
            mgr1 = OfflineManager(log1, vv1, SITE_A, send=lambda m: True)
            mgr1.go_offline()
            for i in range(1, 4):
                mgr1.record_local_op(_make_op(i))
            assert vv1.get(SITE_A) == 3

        vv2 = VersionVector()
        with OpLog(db) as log2:
            mgr2 = OfflineManager(log2, vv2, SITE_A, send=lambda m: sent.append(m) or True)
            replayed = mgr2.reconnect()

            assert replayed == 3
            assert [m.op.op_id.counter for m in sent] == [1, 2, 3]
            assert sent[0].causal_context.get(SITE_A) == 0
            assert sent[2].causal_context.get(SITE_A) == 2

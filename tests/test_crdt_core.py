"""
Unit tests for CRDT core invariants (RGA Engine, Lamport Clock, Commutativity).
"""

from __future__ import annotations

import uuid

from convergence_crdt.core.identifier import LamportClock, OpId
from convergence_crdt.core.operations import DeleteOp, InsertOp
from convergence_crdt.core.rga_engine import RGAEngine

SITE_A = uuid.UUID("00000000-0000-0000-0000-000000000001")
SITE_B = uuid.UUID("00000000-0000-0000-0000-000000000002")
SITE_C = uuid.UUID("00000000-0000-0000-0000-000000000003")


class TestLamportClock:
    def test_tick_is_monotonically_increasing(self) -> None:
        clock = LamportClock(site_id=SITE_A)
        id1 = clock.tick()
        id2 = clock.tick()
        id3 = clock.tick()
        assert id1.counter < id2.counter < id3.counter
        assert id1.site_id == SITE_A

    def test_observe_advances_clock(self) -> None:
        clock = LamportClock(site_id=SITE_A, initial=0)
        clock.observe(100)
        new_id = clock.tick()
        assert new_id.counter == 101

    def test_observe_does_not_regress(self) -> None:
        clock = LamportClock(site_id=SITE_A, initial=50)
        clock.observe(10)
        assert clock.counter == 50

    def test_opid_total_ordering(self) -> None:
        id1 = OpId(counter=1, site_id=SITE_A)
        id2 = OpId(counter=1, site_id=SITE_B)
        id3 = OpId(counter=2, site_id=SITE_A)
        assert id1 < id2 or id2 < id1
        assert id3 > id1
        assert id3 > id2


class TestRGACommutativity:
    def test_concurrent_inserts_same_parent_commutative(self) -> None:
        """Two sites insert after root concurrently in arbitrary delivery order."""
        op_a = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="A", parent_id=None)
        op_b = InsertOp(op_id=OpId(counter=1, site_id=SITE_B), char="B", parent_id=None)

        engine1 = RGAEngine()
        engine1.apply(op_a)
        engine1.apply(op_b)

        engine2 = RGAEngine()
        engine2.apply(op_b)
        engine2.apply(op_a)

        assert engine1.get_text() == engine2.get_text()
        assert len(engine1.get_text()) == 2

    def test_concurrent_inserts_deep_tree_subtree_skipping(self) -> None:
        """
        Tests RGA commutativity when concurrent inserts occur with dependent child trees.
        Root -> [X]
        Site A inserts [Y] after X, then [Z] after Y
        Site B concurrently inserts [W] after X
        """
        op_x = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="X", parent_id=None)
        op_y = InsertOp(op_id=OpId(counter=2, site_id=SITE_A), char="Y", parent_id=op_x.op_id)
        op_z = InsertOp(op_id=OpId(counter=3, site_id=SITE_A), char="Z", parent_id=op_y.op_id)
        op_w = InsertOp(op_id=OpId(counter=2, site_id=SITE_B), char="W", parent_id=op_x.op_id)

        # Delivery Order 1: X -> Y -> Z -> W
        e1 = RGAEngine()
        for op in [op_x, op_y, op_z, op_w]:
            e1.apply(op)

        # Delivery Order 2: X -> W -> Y -> Z
        e2 = RGAEngine()
        for op in [op_x, op_w, op_y, op_z]:
            e2.apply(op)

        assert e1.get_text() == e2.get_text()

    def test_insert_then_delete_commutative(self) -> None:
        """
        Site A inserts, Site B deletes.
        Verifies out-of-order delete buffering (Delete arriving before Insert).
        """
        insert_id = OpId(counter=1, site_id=SITE_A)
        op_insert = InsertOp(op_id=insert_id, char="X", parent_id=None)
        op_delete = DeleteOp(
            op_id=OpId(counter=2, site_id=SITE_B),
            target_id=insert_id,
        )

        # Order 1: Insert then Delete
        engine1 = RGAEngine()
        engine1.apply(op_insert)
        engine1.apply(op_delete)

        # Order 2: Delete then Insert (Out-of-order delivery)
        engine2 = RGAEngine()
        engine2.apply(op_delete)
        engine2.apply(op_insert)

        assert engine1.get_text() == ""
        assert engine2.get_text() == ""


class TestRGADeduplication:
    def test_duplicate_insert_ignored(self) -> None:
        engine = RGAEngine()
        op = InsertOp(
            op_id=OpId(counter=1, site_id=SITE_A),
            char="A",
            parent_id=None,
        )
        assert engine.apply(op) is True
        assert engine.apply(op) is False
        assert engine.get_text() == "A"

    def test_duplicate_delete_ignored(self) -> None:
        engine = RGAEngine()
        insert_id = OpId(counter=1, site_id=SITE_A)
        engine.apply(InsertOp(op_id=insert_id, char="A", parent_id=None))

        delete_op = DeleteOp(
            op_id=OpId(counter=2, site_id=SITE_B),
            target_id=insert_id,
        )
        assert engine.apply(delete_op) is True
        assert engine.apply(delete_op) is False
        assert engine.get_text() == ""


class TestRGATombstone:
    def test_tombstone_preserves_node_count(self) -> None:
        engine = RGAEngine()
        insert_id = OpId(counter=1, site_id=SITE_A)
        engine.apply(InsertOp(op_id=insert_id, char="A", parent_id=None))
        engine.apply(
            DeleteOp(
                op_id=OpId(counter=2, site_id=SITE_B),
                target_id=insert_id,
            )
        )

        assert engine.get_text() == ""
        assert len(engine.nodes) == 1
        assert engine.nodes[0].is_tombstone is True


class TestRGASubtreeSkipping:
    def test_three_siblings_with_children_subtree_skip(self) -> None:
        """
        Exercises the skipped_parents subtree traversal.

        Two concurrent siblings (Y, W) under X, each with a child (y, w).
        W has higher priority (SITE_B > SITE_A).

        Without subtree skipping, delivery order Xâ†’Wâ†’wâ†’Yâ†’y would insert
        Y between W and w, producing "XWYwy" instead of "XWwYy".
        """
        op_x = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="X", parent_id=None)
        op_y = InsertOp(op_id=OpId(counter=2, site_id=SITE_A), char="Y", parent_id=op_x.op_id)
        op_y1 = InsertOp(op_id=OpId(counter=3, site_id=SITE_A), char="y", parent_id=op_y.op_id)
        op_w = InsertOp(op_id=OpId(counter=2, site_id=SITE_B), char="W", parent_id=op_x.op_id)
        op_w1 = InsertOp(op_id=OpId(counter=3, site_id=SITE_B), char="w", parent_id=op_w.op_id)

        # Order 1: A-first delivery
        e1 = RGAEngine()
        for op in [op_x, op_y, op_y1, op_w, op_w1]:
            e1.apply(op)

        # Order 2: B-first delivery (exercises subtree skip)
        e2 = RGAEngine()
        for op in [op_x, op_w, op_w1, op_y, op_y1]:
            e2.apply(op)

        # Order 3: Fully interleaved
        e3 = RGAEngine()
        for op in [op_x, op_y, op_w, op_y1, op_w1]:
            e3.apply(op)

        assert e1.get_text() == e2.get_text() == e3.get_text()
        assert e1.get_text() == "XWwYy"


class TestRGAGarbageCollection:
    """Tests for opt-in tombstone garbage collection."""

    def test_gc_removes_acknowledged_tombstones(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        engine.apply(DeleteOp(op_id=OpId(counter=2, site_id=SITE_A), target_id=a))
        removed = engine.gc_tombstones({str(SITE_A): 10})
        assert removed == 1

    def test_gc_preserves_uncovered_tombstones(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        engine.apply(DeleteOp(op_id=OpId(counter=2, site_id=SITE_A), target_id=a))
        removed = engine.gc_tombstones({str(SITE_B): 10})
        assert removed == 0

    def test_gc_preserves_live_nodes(self) -> None:
        engine = RGAEngine()
        engine.apply(InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="a", parent_id=None))
        engine.apply(InsertOp(op_id=OpId(counter=2, site_id=SITE_A), char="b", parent_id=None))
        before = len(engine._nodes)
        removed = engine.gc_tombstones({str(SITE_A): 10})
        assert removed == 0
        assert len(engine._nodes) == before

    def test_gc_noop_when_empty(self) -> None:
        engine = RGAEngine()
        assert engine.gc_tombstones({str(SITE_A): 10}) == 0

    def test_gc_partial_coverage(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        b = OpId(counter=1, site_id=SITE_B)
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        engine.apply(InsertOp(op_id=b, char="b", parent_id=None))
        engine.apply(DeleteOp(op_id=OpId(counter=2, site_id=SITE_A), target_id=a))
        engine.apply(DeleteOp(op_id=OpId(counter=2, site_id=SITE_B), target_id=b))
        removed = engine.gc_tombstones({str(SITE_A): 5})
        assert removed == 1


class TestRGABufferedDuplicate:
    """Regression: redelivery of a buffered insert must not duplicate it."""

    def test_duplicate_buffered_insert_applied_once(self) -> None:
        engine = RGAEngine()
        parent = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="a", parent_id=None)
        child = InsertOp(op_id=OpId(counter=2, site_id=SITE_A), char="b", parent_id=parent.op_id)

        assert engine.apply(child) is True  # buffered (parent missing)
        assert engine.apply(child) is False  # redelivery: duplicate
        assert engine.apply(parent) is True
        assert engine.get_text() == "ab"


class TestRGAGarbageCollectionSafety:
    """GC must require acknowledgement of the delete, not just the insert."""

    def test_gc_requires_deleter_acknowledgement(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        engine.apply(DeleteOp(op_id=OpId(counter=2, site_id=SITE_B), target_id=a))

        # Author-site ack alone must not collect: B's delete is unacked.
        assert engine.gc_tombstones({str(SITE_A): 10}) == 0
        # Both author and deleter covered -> collectable.
        assert engine.gc_tombstones({str(SITE_A): 10, str(SITE_B): 10}) == 1

    def test_gc_preserves_tombstone_with_child(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        engine.apply(InsertOp(op_id=OpId(counter=2, site_id=SITE_A), char="b", parent_id=a))
        engine.apply(DeleteOp(op_id=OpId(counter=3, site_id=SITE_A), target_id=a))

        assert engine.gc_tombstones({str(SITE_A): 10}) == 0
        assert engine.get_text() == "b"

    def test_gc_preserves_tombstone_with_late_child_insert(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        engine.apply(DeleteOp(op_id=OpId(counter=2, site_id=SITE_A), target_id=a))
        # A child insert referencing the tombstone as parent blocks GC.
        engine.apply(InsertOp(op_id=OpId(counter=9, site_id=SITE_B), char="z", parent_id=a))
        assert engine.gc_tombstones({str(SITE_A): 10, str(SITE_B): 10}) == 0
        assert engine.get_text() == "z"

    def test_redelivered_insert_after_gc_does_not_resurrect(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        insert_a = InsertOp(op_id=a, char="a", parent_id=None)
        engine.apply(insert_a)
        engine.apply(DeleteOp(op_id=OpId(counter=2, site_id=SITE_A), target_id=a))
        assert engine.gc_tombstones({str(SITE_A): 10}) == 1

        assert engine.apply(insert_a) is False
        assert engine.get_text() == ""

    def test_delete_op_id_recorded_on_tombstone(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        delete_id = OpId(counter=2, site_id=SITE_B)
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        engine.apply(DeleteOp(op_id=delete_id, target_id=a))
        assert engine.nodes[0].delete_op_id == delete_id

    def test_out_of_order_delete_records_delete_op_id(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        delete_id = OpId(counter=2, site_id=SITE_B)
        engine.apply(DeleteOp(op_id=delete_id, target_id=a))  # before insert
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        assert engine.nodes[0].is_tombstone is True
        assert engine.nodes[0].delete_op_id == delete_id


class TestVisibleLenMaintenance:
    """visible_len is incremental; it must track inserts/deletes/GC."""

    def test_visible_len_tracks_lifecycle(self) -> None:
        engine = RGAEngine()
        a = OpId(counter=1, site_id=SITE_A)
        b = OpId(counter=2, site_id=SITE_A)
        assert engine.visible_len == 0
        engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
        engine.apply(InsertOp(op_id=b, char="b", parent_id=a))
        assert engine.visible_len == 2
        assert engine.last_visible_op_id() == b

        engine.apply(DeleteOp(op_id=OpId(counter=3, site_id=SITE_A), target_id=a))
        assert engine.visible_len == 1

        # Out-of-order delete: insert arrives already tombstoned.
        c = OpId(counter=4, site_id=SITE_A)
        engine.apply(DeleteOp(op_id=OpId(counter=5, site_id=SITE_A), target_id=c))
        engine.apply(InsertOp(op_id=c, char="c", parent_id=b))
        assert engine.visible_len == 1

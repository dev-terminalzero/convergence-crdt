"""Unit tests for sync protocol: version vectors, wire format, causal buffer."""

from __future__ import annotations

import uuid

from convergence_crdt.core.identifier import OpId
from convergence_crdt.core.operations import DeleteOp, InsertOp
from convergence_crdt.sync.causal_buffer import CausalDeliveryBuffer
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.sync.wire_format import CausalMessage

SITE_A = uuid.UUID("00000000-0000-0000-0000-000000000001")
SITE_B = uuid.UUID("00000000-0000-0000-0000-000000000002")
SITE_C = uuid.UUID("00000000-0000-0000-0000-000000000003")


class TestVersionVector:
    def test_initial_state_is_zero(self) -> None:
        vv = VersionVector()
        assert vv.get(SITE_A) == 0

    def test_increment_and_get(self) -> None:
        vv = VersionVector()
        assert vv.increment(SITE_A) == 1
        assert vv.increment(SITE_A) == 2
        assert vv.get(SITE_A) == 2

    def test_dominance(self) -> None:
        v1 = VersionVector()
        v1.set(SITE_A, 5)
        v1.set(SITE_B, 3)

        v2 = VersionVector()
        v2.set(SITE_A, 3)
        v2.set(SITE_B, 2)

        assert v1.dominates(v2) is True
        assert v2.dominates(v1) is False

    def test_concurrency(self) -> None:
        v1 = VersionVector()
        v1.set(SITE_A, 5)
        v1.set(SITE_B, 1)

        v2 = VersionVector()
        v2.set(SITE_A, 2)
        v2.set(SITE_B, 4)

        assert v1.is_concurrent_with(v2) is True

    def test_merge_is_elementwise_max(self) -> None:
        v1 = VersionVector()
        v1.set(SITE_A, 5)
        v1.set(SITE_B, 1)

        v2 = VersionVector()
        v2.set(SITE_A, 2)
        v2.set(SITE_B, 8)

        v1.merge(v2)
        assert v1.get(SITE_A) == 5
        assert v1.get(SITE_B) == 8

    def test_missing_from(self) -> None:
        local = VersionVector()
        local.set(SITE_A, 3)

        remote = VersionVector()
        remote.set(SITE_A, 5)
        remote.set(SITE_B, 2)

        missing = local.missing_from(remote)
        assert SITE_A in missing
        assert missing[SITE_A] == (3, 5)
        assert SITE_B in missing
        assert missing[SITE_B] == (0, 2)

    def test_serialization_roundtrip(self) -> None:
        vv = VersionVector()
        vv.set(SITE_A, 10)
        vv.set(SITE_B, 5)

        restored = VersionVector.from_dict(vv.to_dict())
        assert restored == vv


class TestWireFormat:
    def test_insert_roundtrip(self) -> None:
        ctx = VersionVector()
        ctx.set(SITE_A, 1)

        op = InsertOp(
            op_id=OpId(counter=1, site_id=SITE_A),
            char="H",
            parent_id=None,
        )
        msg = CausalMessage(op=op, sender_id=SITE_A, causal_context=ctx)

        json_str = msg.to_json()
        restored = CausalMessage.from_json(json_str)

        assert isinstance(restored.op, InsertOp)
        assert restored.op.char == "H"
        assert restored.sender_id == SITE_A
        assert restored.causal_context == ctx

    def test_delete_roundtrip(self) -> None:
        ctx = VersionVector()
        ctx.set(SITE_A, 2)

        target = OpId(counter=1, site_id=SITE_A)
        op = DeleteOp(
            op_id=OpId(counter=2, site_id=SITE_B),
            target_id=target,
        )
        msg = CausalMessage(op=op, sender_id=SITE_B, causal_context=ctx)

        restored = CausalMessage.from_json(msg.to_json())
        assert isinstance(restored.op, DeleteOp)
        assert restored.op.target_id == target

    def test_causal_context_is_defensively_copied(self) -> None:
        """Mutating the original VV after message creation must not affect the message."""
        ctx = VersionVector()
        ctx.set(SITE_A, 1)

        op = InsertOp(
            op_id=OpId(counter=1, site_id=SITE_A),
            char="X",
            parent_id=None,
        )
        msg = CausalMessage(op=op, sender_id=SITE_A, causal_context=ctx)

        # Mutate the original
        ctx.set(SITE_A, 999)

        # Message should still have the original value
        assert msg.causal_context.get(SITE_A) == 1


class TestCausalDeliveryBuffer:
    def test_immediate_delivery_when_causally_ready(self) -> None:
        local_vv = VersionVector()
        buf = CausalDeliveryBuffer(local_vv)

        ctx = VersionVector()
        op = InsertOp(
            op_id=OpId(counter=1, site_id=SITE_A),
            char="A",
            parent_id=None,
        )
        msg = CausalMessage(op=op, sender_id=SITE_A, causal_context=ctx)

        delivered = buf.receive(msg)
        assert len(delivered) == 1
        assert delivered[0] == op

    def test_buffering_out_of_order_ops(self) -> None:
        """Op 2 arrives before Op 1 -> buffered, then delivered on Op 1 arrival."""
        local_vv = VersionVector()
        buf = CausalDeliveryBuffer(local_vv)

        # Op 2 arrives first (causal context says A:1 must be delivered first)
        ctx2 = VersionVector()
        ctx2.set(SITE_A, 1)
        op2 = InsertOp(
            op_id=OpId(counter=2, site_id=SITE_A),
            char="B",
            parent_id=OpId(counter=1, site_id=SITE_A),
        )
        msg2 = CausalMessage(op=op2, sender_id=SITE_A, causal_context=ctx2)

        delivered = buf.receive(msg2)
        assert len(delivered) == 0  # Buffered
        assert buf.buffered_count == 1

        # Op 1 arrives (no dependencies)
        ctx1 = VersionVector()
        op1 = InsertOp(
            op_id=OpId(counter=1, site_id=SITE_A),
            char="A",
            parent_id=None,
        )
        msg1 = CausalMessage(op=op1, sender_id=SITE_A, causal_context=ctx1)

        delivered = buf.receive(msg1)
        assert len(delivered) == 2  # Op1 + cascaded Op2
        assert delivered[0] == op1
        assert delivered[1] == op2
        assert buf.buffered_count == 0

    def test_stale_op_rejection(self) -> None:
        """Ops with permanently missing dependencies are rejected."""
        local_vv = VersionVector()
        buf = CausalDeliveryBuffer(local_vv, stale_threshold=10)

        ctx = VersionVector()
        ctx.set(SITE_C, 100)
        op = InsertOp(
            op_id=OpId(counter=101, site_id=SITE_C),
            char="Z",
            parent_id=None,
        )
        msg = CausalMessage(op=op, sender_id=SITE_C, causal_context=ctx)

        delivered = buf.receive(msg)
        assert len(delivered) == 0
        assert buf.buffered_count == 0  # Rejected, not buffered

    def test_multi_site_causal_ordering(self) -> None:
        """Three-site scenario: C depends on both A and B."""
        local_vv = VersionVector()
        buf = CausalDeliveryBuffer(local_vv)

        # A sends op1
        ctx_a = VersionVector()
        op_a = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="A", parent_id=None)
        msg_a = CausalMessage(op=op_a, sender_id=SITE_A, causal_context=ctx_a)

        # B sends op1 (concurrent with A)
        ctx_b = VersionVector()
        op_b = InsertOp(op_id=OpId(counter=1, site_id=SITE_B), char="B", parent_id=None)
        msg_b = CausalMessage(op=op_b, sender_id=SITE_B, causal_context=ctx_b)

        # C sends op1 that depends on both A:1 and B:1
        ctx_c = VersionVector()
        ctx_c.set(SITE_A, 1)
        ctx_c.set(SITE_B, 1)
        op_c = InsertOp(op_id=OpId(counter=1, site_id=SITE_C), char="C", parent_id=None)
        msg_c = CausalMessage(op=op_c, sender_id=SITE_C, causal_context=ctx_c)

        # Deliver C first (should buffer)
        assert buf.receive(msg_c) == []
        assert buf.buffered_count == 1

        # Deliver A (C still buffered, waiting for B)
        delivered = buf.receive(msg_a)
        assert len(delivered) == 1
        assert delivered[0] == op_a
        assert buf.buffered_count == 1

        # Deliver B (now C is unblocked)
        delivered = buf.receive(msg_b)
        assert len(delivered) == 2  # B + cascaded C
        assert buf.buffered_count == 0

    def test_multi_site_context_blocks_until_all_deps_met(self) -> None:
        """A message whose context spans multiple sites stays buffered
        until every foreign dependency is delivered."""
        local_vv = VersionVector()
        buf = CausalDeliveryBuffer(local_vv)

        # A:2 depends on A:1 AND B:1
        ctx = VersionVector()
        ctx.set(SITE_A, 1)
        ctx.set(SITE_B, 1)
        op_a2 = InsertOp(
            op_id=OpId(counter=2, site_id=SITE_A),
            char="b",
            parent_id=OpId(counter=1, site_id=SITE_A),
        )
        msg_a2 = CausalMessage(op=op_a2, sender_id=SITE_A, causal_context=ctx)

        # Nothing delivered yet
        assert buf.receive(msg_a2) == []
        assert buf.buffered_count == 1

        # Deliver A:1 -> still blocked on B:1
        op_a1 = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="a", parent_id=None)
        msg_a1 = CausalMessage(op=op_a1, sender_id=SITE_A, causal_context=VersionVector())
        assert buf.receive(msg_a1) == [op_a1]
        assert buf.buffered_count == 1

        # Deliver B:1 -> unblocks A:2 via cascade
        op_b1 = InsertOp(op_id=OpId(counter=1, site_id=SITE_B), char="x", parent_id=None)
        msg_b1 = CausalMessage(op=op_b1, sender_id=SITE_B, causal_context=VersionVector())
        delivered = buf.receive(msg_b1)
        assert delivered == [op_b1, op_a2]
        assert buf.buffered_count == 0
        assert local_vv.get(SITE_A) == 2
        assert local_vv.get(SITE_B) == 1

    def test_version_vector_state_after_sequential_delivery(self) -> None:
        """Verify local VV correctly tracks delivered ops across a sequence."""
        local_vv = VersionVector()
        buf = CausalDeliveryBuffer(local_vv)

        # Deliver A:1 (empty context)
        ctx1 = VersionVector()
        op1 = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="A", parent_id=None)
        msg1 = CausalMessage(op=op1, sender_id=SITE_A, causal_context=ctx1)
        buf.receive(msg1)
        assert local_vv.get(SITE_A) == 1

        # Deliver A:2 (context {A:1})
        ctx2 = VersionVector()
        ctx2.set(SITE_A, 1)
        op2 = InsertOp(
            op_id=OpId(counter=2, site_id=SITE_A),
            char="B",
            parent_id=OpId(counter=1, site_id=SITE_A),
        )
        msg2 = CausalMessage(op=op2, sender_id=SITE_A, causal_context=ctx2)
        buf.receive(msg2)
        assert local_vv.get(SITE_A) == 2

        # Deliver B:1 (context {A:2} -- B has seen all of A)
        ctx3 = VersionVector()
        ctx3.set(SITE_A, 2)
        op3 = InsertOp(op_id=OpId(counter=1, site_id=SITE_B), char="C", parent_id=None)
        msg3 = CausalMessage(op=op3, sender_id=SITE_B, causal_context=ctx3)
        buf.receive(msg3)
        assert local_vv.get(SITE_A) == 2
        assert local_vv.get(SITE_B) == 1


class TestCausalBufferDuplicates:
    """Exactly-once delivery: duplicates and spoofed senders are rejected."""

    def test_duplicate_delivery_not_redelivered(self) -> None:
        buf = CausalDeliveryBuffer(VersionVector())
        op = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="A", parent_id=None)
        msg = CausalMessage(op=op, sender_id=SITE_A, causal_context=VersionVector())

        assert buf.receive(msg) == [op]
        assert buf.receive(msg) == []  # network retry: duplicate

    def test_duplicate_buffered_message_delivered_once(self) -> None:
        buf = CausalDeliveryBuffer(VersionVector())
        ctx2 = VersionVector()
        ctx2.set(SITE_A, 1)
        op2 = InsertOp(
            op_id=OpId(counter=2, site_id=SITE_A),
            char="B",
            parent_id=OpId(counter=1, site_id=SITE_A),
        )
        msg2 = CausalMessage(op=op2, sender_id=SITE_A, causal_context=ctx2)
        op1 = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="A", parent_id=None)
        msg1 = CausalMessage(op=op1, sender_id=SITE_A, causal_context=VersionVector())

        assert buf.receive(msg2) == []
        assert buf.receive(msg2) == []  # duplicate while buffered
        assert buf.buffered_count == 1
        assert buf.receive(msg1) == [op1, op2]

    def test_sender_mismatch_rejected(self) -> None:
        import pytest

        # Claims sender A but the op originates from B: construction is
        # rejected (the buffer additionally re-checks at receive()).
        op = InsertOp(op_id=OpId(counter=5, site_id=SITE_B), char="E", parent_id=None)
        with pytest.raises(ValueError, match="does not match op site"):
            CausalMessage(op=op, sender_id=SITE_A, causal_context=VersionVector())


class TestCausalBufferConfig:
    def test_sync_config_drives_buffer_limits(self) -> None:
        from convergence_crdt.config import SyncConfig

        cfg = SyncConfig(max_causal_buffer_size=2, stale_op_threshold_ops=100)
        buf = CausalDeliveryBuffer(VersionVector(), sync_config=cfg)
        assert buf.max_buffer_size == 2
        assert buf.stale_threshold == 100

        # Three messages all waiting on a missing SITE_C:7 dependency;
        # capacity 2 from config means the oldest is dropped.
        for counter in (8, 9, 10):
            ctx = VersionVector()
            ctx.set(SITE_C, 7)
            ctx.set(SITE_A, counter - 1)
            op = InsertOp(
                op_id=OpId(counter=counter, site_id=SITE_A),
                char="x",
                parent_id=None,
            )
            buf.receive(CausalMessage(op=op, sender_id=SITE_A, causal_context=ctx))
        assert buf.buffered_count == 2

    def test_explicit_sizes_override_config(self) -> None:
        from convergence_crdt.config import SyncConfig

        cfg = SyncConfig(max_causal_buffer_size=2, stale_op_threshold_ops=100)
        buf = CausalDeliveryBuffer(
            VersionVector(), max_buffer_size=7, stale_threshold=70, sync_config=cfg
        )
        assert buf.max_buffer_size == 7
        assert buf.stale_threshold == 70

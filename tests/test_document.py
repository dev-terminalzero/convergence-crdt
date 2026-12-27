"""Unit tests for the Document model API."""

from __future__ import annotations

import json
import uuid

from convergence_crdt.model.document import Document

SITE_A = uuid.UUID("00000000-0000-0000-0000-000000000001")
SITE_B = uuid.UUID("00000000-0000-0000-0000-000000000002")


class TestDocumentAPI:
    def test_insert_and_get_text(self) -> None:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "H")
        doc.insert_at(1, "i")
        assert doc.get_text() == "Hi"

    def test_delete_at(self) -> None:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "A")
        doc.insert_at(1, "B")
        doc.insert_at(2, "C")
        doc.delete_at(1)
        assert doc.get_text() == "AC"

    def test_insert_at_end(self) -> None:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "A")
        doc.insert_at(1, "B")
        doc.insert_at(2, "C")
        assert doc.get_text() == "ABC"

    def test_delete_out_of_range_raises(self) -> None:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "A")
        import pytest

        with pytest.raises(IndexError):
            doc.delete_at(5)


class TestDocumentRemoteApply:
    def test_remote_insert_converges(self) -> None:
        """Two documents converge after exchanging operations."""
        doc_a = Document(site_id=SITE_A)
        doc_b = Document(site_id=SITE_B)

        op_a = doc_a.insert_at(0, "A")
        op_b = doc_b.insert_at(0, "B")

        doc_a.apply_remote(op_b)
        doc_b.apply_remote(op_a)

        assert doc_a.get_text() == doc_b.get_text()

    def test_remote_delete_converges(self) -> None:
        doc_a = Document(site_id=SITE_A)
        doc_b = Document(site_id=SITE_B)

        op_ins = doc_a.insert_at(0, "X")
        doc_b.apply_remote(op_ins)

        op_del = doc_a.delete_at(0)
        doc_b.apply_remote(op_del)

        assert doc_a.get_text() == ""
        assert doc_b.get_text() == ""


class TestDocumentCursor:
    def test_cursor_advances_on_local_insert(self) -> None:
        doc = Document(site_id=SITE_A)
        assert doc.get_cursor() == 0
        doc.insert_at(0, "A")
        assert doc.get_cursor() == 1
        doc.insert_at(1, "B")
        assert doc.get_cursor() == 2

    def test_cursor_shifts_on_remote_insert_before(self) -> None:
        doc_a = Document(site_id=SITE_A)
        doc_b = Document(site_id=SITE_B)

        # A types "AB", cursor at 2
        doc_a.insert_at(0, "A")
        doc_a.insert_at(1, "B")
        assert doc_a.get_cursor() == 2

        # B inserts at position 0 remotely
        op = doc_b.insert_at(0, "X")
        doc_a.apply_remote(op)

        # A cursor should shift right to 3
        assert doc_a.get_cursor() == 3

    def test_cursor_matches_for_buffered_remote_insert(self) -> None:
        # A (smaller site id) has "x" with cursor after it. B inserts
        # "a" at 0 then "b" after it; B's ops sort before A's "x", so
        # both remote chars land before A's cursor.
        doc_a = Document(site_id=SITE_A)
        doc_a.insert_at(0, "x")
        assert doc_a.get_cursor() == 1

        doc_b = Document(site_id=SITE_B)
        op_a = doc_b.insert_at(0, "a")
        op_b = doc_b.insert_at(1, "b")

        direct = Document.deserialize(doc_a.serialize())
        direct.apply_remote(op_a)
        direct.apply_remote(op_b)
        assert direct.get_text() == "abx"
        assert direct.get_cursor() == 3

        # Delivering "b" first buffers it; when "a" arrives the engine
        # drains "b" internally. The cursor must end up exactly as in
        # the in-order case (regression: drained inserts used to be
        # missed, leaving the cursor at 2).
        buffered = Document.deserialize(doc_a.serialize())
        assert buffered.apply_remote(op_b) is True
        assert buffered.get_text() == "x"
        assert buffered.get_cursor() == 1
        buffered.apply_remote(op_a)
        assert buffered.get_text() == "abx"
        assert buffered.get_cursor() == 3


class TestDocumentSerialization:
    def test_serialize_deserialize_roundtrip(self) -> None:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "H")
        doc.insert_at(1, "i")

        serialized = doc.serialize()
        data = json.loads(serialized)
        assert data["site_id"] == str(SITE_A)
        assert len(data["nodes"]) == 2

        restored = Document.deserialize(serialized)
        assert restored.get_text() == "Hi"
        assert restored.site_id == SITE_A

    def test_deserialized_doc_rejects_duplicate_ops(self) -> None:
        doc = Document(site_id=SITE_A)
        op = doc.insert_at(0, "A")

        serialized = doc.serialize()
        restored = Document.deserialize(serialized)

        # Applying the same op again should be rejected
        assert restored.apply_remote(op) is False
        assert restored.get_text() == "A"


class TestDocumentCursorAndBounds:
    def test_cursor_shifts_left_on_remote_delete_before_cursor(self) -> None:
        doc_a = Document(site_id=SITE_A)
        ops = [doc_a.insert_at(i, ch) for i, ch in enumerate("abc")]
        assert doc_a.get_cursor() == 3

        doc_b = Document(site_id=SITE_B)
        for op in ops:
            doc_b.apply_remote(op)
        del_op = doc_b.delete_at(0)

        doc_a.apply_remote(del_op)
        assert doc_a.get_text() == "bc"
        assert doc_a.get_cursor() == 2

    def test_insert_at_out_of_range_raises_and_preserves_state(self) -> None:
        import pytest

        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "a")
        with pytest.raises(IndexError):
            doc.insert_at(999, "x")
        with pytest.raises(IndexError):
            doc.insert_at(-1, "x")
        with pytest.raises(IndexError):
            doc.delete_at(-1)
        assert doc.get_text() == "a"
        assert doc.get_cursor() == 1


class TestDocumentSerializationCompleteness:
    def test_pending_delete_survives_roundtrip(self) -> None:
        """Delete-before-insert must still tombstone after restore."""
        from convergence_crdt.core.identifier import OpId
        from convergence_crdt.core.operations import DeleteOp, InsertOp

        doc = Document(site_id=SITE_B)
        insert_id = OpId(counter=4, site_id=SITE_A)
        doc.apply_remote(DeleteOp(op_id=OpId(counter=5, site_id=SITE_A), target_id=insert_id))

        restored = Document.deserialize(doc.serialize())
        restored.apply_remote(InsertOp(op_id=insert_id, char="x", parent_id=None))
        assert restored.get_text() == ""

    def test_pending_insert_survives_roundtrip(self) -> None:
        from convergence_crdt.core.identifier import OpId
        from convergence_crdt.core.operations import InsertOp

        doc = Document(site_id=SITE_B)
        doc.apply_remote(
            InsertOp(
                op_id=OpId(counter=2, site_id=SITE_A),
                char="y",
                parent_id=OpId(counter=1, site_id=SITE_A),
            )
        )

        restored = Document.deserialize(doc.serialize())
        restored.apply_remote(
            InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="x", parent_id=None)
        )
        assert restored.get_text() == "xy"

    def test_clock_cannot_regress_below_existing_ops(self) -> None:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "a")
        doc.insert_at(1, "b")

        data = json.loads(doc.serialize())
        data["clock"] = 0  # tamper/stale clock
        restored = Document.deserialize(json.dumps(data))

        op = restored.insert_at(2, "c")
        assert op.op_id.counter > 2
        assert restored.get_text() == "abc"

    def test_cursor_and_delete_id_survive_roundtrip(self) -> None:
        doc_a = Document(site_id=SITE_A)
        doc_a.insert_at(0, "a")
        doc_a.insert_at(1, "b")
        doc_a.delete_at(0)
        assert doc_a.get_cursor() == 1

        restored = Document.deserialize(doc_a.serialize())
        assert restored.get_text() == "b"
        assert restored.get_cursor() == 1
        tombstone = restored._engine.nodes[0]
        assert tombstone.is_tombstone is True
        assert tombstone.delete_op_id is not None

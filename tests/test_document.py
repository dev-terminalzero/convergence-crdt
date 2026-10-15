"""Unit tests for the Document model API."""

from __future__ import annotations

import json
import uuid

from src.model.document import Document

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

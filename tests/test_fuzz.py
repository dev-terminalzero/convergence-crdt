"""Fuzz tests for RGA convergence under randomized concurrent edits.

WBS 6.1: Random convergence - N sites, random ops, shuffled delivery
WBS 6.2: Partition simulation - offline accumulation + reconnect
WBS 6.3: Edge cases - deep chains, delete-heavy, same-parent inserts

All tests use fixed random seeds for reproducibility.
"""

from __future__ import annotations

import random
import uuid

from convergence_crdt.core.operations import CRDTOp
from convergence_crdt.model.document import Document

SITES = [
    uuid.UUID("00000000-0000-0000-0000-000000000001"),
    uuid.UUID("00000000-0000-0000-0000-000000000002"),
    uuid.UUID("00000000-0000-0000-0000-000000000003"),
]

CHARS = "abcdefghijklmnopqrstuvwxyz "


def _generate_random_ops(
    docs: dict[uuid.UUID, Document],
    ops_per_site: int,
    rng: random.Random,
    delete_ratio: float = 0.3,
) -> list[tuple[uuid.UUID, CRDTOp]]:
    """Generate random insert/delete ops across multiple documents.

    Each op is applied locally to the originating document immediately.
    Returns the full list of (site_id, op) pairs for remote replay.
    """
    all_ops: list[tuple[uuid.UUID, CRDTOp]] = []

    for _ in range(ops_per_site):
        site = rng.choice(list(docs.keys()))
        doc = docs[site]
        text_len = len(doc.get_text())

        if text_len > 0 and rng.random() < delete_ratio:
            pos = rng.randint(0, text_len - 1)
            op = doc.delete_at(pos)
        else:
            pos = rng.randint(0, text_len)
            char = rng.choice(CHARS)
            op = doc.insert_at(pos, char)

        all_ops.append((site, op))

    return all_ops


def _apply_all_ops_to_replica(
    doc: Document,
    ops: list[tuple[uuid.UUID, CRDTOp]],
) -> None:
    """Apply all ops to a fresh replica regardless of originating site."""
    for _site_id, op in ops:
        doc.apply_remote(op)


class TestFuzzConvergence:
    """WBS 6.1: Random concurrent edits converge regardless of delivery order."""

    def test_three_sites_fifty_ops_five_orderings(self) -> None:
        """3 sites, 50 ops each, 5 shuffled delivery orders all converge."""
        rng = random.Random(42)

        # Phase 1: generate ops on independent documents
        origin_docs = {sid: Document(site_id=sid) for sid in SITES}
        all_ops = _generate_random_ops(origin_docs, 50, rng)

        # Phase 2: create fresh replicas and apply ALL ops in different orders
        texts: list[str] = []
        for seed in range(5):
            replicas = {sid: Document(site_id=sid) for sid in SITES}
            shuffled = list(all_ops)
            random.Random(seed).shuffle(shuffled)

            for sid in SITES:
                _apply_all_ops_to_replica(replicas[sid], shuffled)

            # All replicas must agree
            replica_texts = [replicas[sid].get_text() for sid in SITES]
            assert len(set(replica_texts)) == 1, f"Divergence with seed {seed}: {replica_texts}"
            texts.append(replica_texts[0])

        # All orderings must produce the same final text
        assert len(set(texts)) == 1, f"Order-dependent divergence: {texts}"

    def test_two_sites_hundred_ops(self) -> None:
        """2 sites, 100 ops each, high delete ratio."""
        rng = random.Random(99)
        two_sites = SITES[:2]

        origin_docs = {sid: Document(site_id=sid) for sid in two_sites}
        all_ops = _generate_random_ops(origin_docs, 100, rng, delete_ratio=0.5)

        replicas = {sid: Document(site_id=sid) for sid in two_sites}
        shuffled = list(all_ops)
        rng.shuffle(shuffled)

        for sid in two_sites:
            _apply_all_ops_to_replica(replicas[sid], shuffled)

        assert replicas[two_sites[0]].get_text() == replicas[two_sites[1]].get_text()


class TestFuzzPartition:
    """WBS 6.2: Partition simulation - accumulate ops offline, then merge."""

    def test_partition_then_merge(self) -> None:
        """Two sites diverge during partition, converge after merge."""
        rng = random.Random(77)
        site_a, site_b = SITES[0], SITES[1]

        doc_a = Document(site_id=site_a)
        doc_b = Document(site_id=site_b)

        # Shared history: both insert "hi"
        op_a1 = doc_a.insert_at(0, "h")
        doc_b.apply_remote(op_a1)
        op_b1 = doc_b.insert_at(1, "i")
        doc_a.apply_remote(op_b1)

        assert doc_a.get_text() == doc_b.get_text() == "hi"

        # Partition: each site edits independently
        a_ops: list[CRDTOp] = []
        for _ in range(20):
            pos = rng.randint(0, len(doc_a.get_text()))
            a_ops.append(doc_a.insert_at(pos, rng.choice(CHARS)))

        b_ops: list[CRDTOp] = []
        for _ in range(20):
            pos = rng.randint(0, len(doc_b.get_text()))
            b_ops.append(doc_b.insert_at(pos, rng.choice(CHARS)))

        # Merge: exchange all partition ops
        for op in b_ops:
            doc_a.apply_remote(op)
        for op in a_ops:
            doc_b.apply_remote(op)

        assert doc_a.get_text() == doc_b.get_text()
        assert len(doc_a.get_text()) == 2 + 40  # "hi" + 20 + 20


class TestFuzzEdgeCases:
    """WBS 6.3: Targeted edge cases that stress RGA invariants."""

    def test_deep_insert_chain(self) -> None:
        """Each insert appends after the previous, forming a deep tree."""
        site_a, site_b = SITES[0], SITES[1]
        doc_a = Document(site_id=site_a)
        doc_b = Document(site_id=site_b)

        ops: list[CRDTOp] = []
        for i in range(50):
            op = doc_a.insert_at(len(doc_a.get_text()), str(i % 10))
            ops.append(op)

        # Apply in reverse order to doc_b
        for op in reversed(ops):
            doc_b.apply_remote(op)

        assert doc_a.get_text() == doc_b.get_text()

    def test_delete_heavy_workload(self) -> None:
        """Insert then delete most characters, verify convergence."""
        rng = random.Random(123)
        site_a, site_b = SITES[0], SITES[1]

        doc_a = Document(site_id=site_a)
        doc_b = Document(site_id=site_b)

        # Build up a base string
        ops: list[CRDTOp] = []
        for _ in range(30):
            op = doc_a.insert_at(len(doc_a.get_text()), rng.choice("abcde"))
            ops.append(op)

        for op in ops:
            doc_b.apply_remote(op)

        # Delete 80% of characters
        for _ in range(24):
            text_len = len(doc_a.get_text())
            if text_len == 0:
                break
            pos = rng.randint(0, text_len - 1)
            del_op = doc_a.delete_at(pos)
            ops.append(del_op)

        # Apply all ops (inserts + deletes) to doc_b in shuffled order
        doc_b2 = Document(site_id=site_b)
        shuffled = list(ops)
        rng.shuffle(shuffled)
        for op in shuffled:
            doc_b2.apply_remote(op)

        assert doc_a.get_text() == doc_b2.get_text()

    def test_concurrent_same_parent_inserts(self) -> None:
        """Multiple sites insert at the same position simultaneously."""
        site_a, site_b, site_c = SITES

        # All start with "x"
        doc_a = Document(site_id=site_a)
        op_x = doc_a.insert_at(0, "x")

        doc_b = Document(site_id=site_b)
        doc_b.apply_remote(op_x)

        doc_c = Document(site_id=site_c)
        doc_c.apply_remote(op_x)

        # All three insert after "x" concurrently
        op_a = doc_a.insert_at(1, "a")
        op_b = doc_b.insert_at(1, "b")
        op_c = doc_c.insert_at(1, "c")

        # Cross-apply in different orders
        for op in [op_b, op_c]:
            doc_a.apply_remote(op)
        for op in [op_a, op_c]:
            doc_b.apply_remote(op)
        for op in [op_a, op_b]:
            doc_c.apply_remote(op)

        text_a = doc_a.get_text()
        text_b = doc_b.get_text()
        text_c = doc_c.get_text()

        assert text_a == text_b == text_c
        assert len(text_a) == 4  # "x" + "a" + "b" + "c"
        assert text_a[0] == "x"

"""
RGA engine: applies CRDT operations to the replicated sequence.

Implements the canonical Replicated Growable Array (RGA) insertion
traversal and tombstone delete applicator.

KEY INVARIANTS:
1. Commutativity: apply(opA, apply(opB, state)) == apply(opB, apply(opA, state))
   for all concurrent operations opA, opB at arbitrary tree depths.
2. Out-of-Order Delete Tolerance: DeleteOps arriving before their target
   InsertOps are buffered in _pending_deletes and applied upon insert arrival.
3. Idempotency: Duplicate operations are caught and skipped via _applied_ops.
"""

from __future__ import annotations

import logging

from src.core.identifier import OpId
from src.core.operations import CRDTOp, DeleteOp, InsertOp
from src.core.rga_node import RGANode

logger = logging.getLogger(__name__)


class RGAEngine:
    """
    Replicated Growable Array (RGA) state engine.
    """

    def __init__(self) -> None:
        self._nodes: list[RGANode] = []
        self._applied_ops: set[OpId] = set()
        self._node_index: dict[OpId, int] = {}  # op_id -> index in _nodes
        self._pending_deletes: set[OpId] = set()  # target_id -> buffered delete

    @property
    def nodes(self) -> list[RGANode]:
        """Read-only access to internal node list."""
        return list(self._nodes)

    @property
    def applied_ops(self) -> set[OpId]:
        """Read-only access to the deduplication set."""
        return set(self._applied_ops)

    def get_text(self) -> str:
        """Reconstruct visible document text from non-tombstoned nodes."""
        return "".join(n.char for n in self._nodes if n.is_visible)

    def apply(self, op: CRDTOp) -> bool:
        """
        Apply a CRDT operation to the local state.

        Returns True if applied, False if duplicate.
        """
        if op.op_id in self._applied_ops:
            logger.debug("Duplicate op %s skipped", op.op_id)
            return False

        self._applied_ops.add(op.op_id)

        if isinstance(op, InsertOp):
            self._apply_insert(op)
        elif isinstance(op, DeleteOp):
            self._apply_delete(op)
        else:
            raise TypeError(f"Unknown operation type: {type(op)}")

        return True

    def _apply_insert(self, op: InsertOp) -> None:
        """
        Insert a new node using canonical RGA subtree skipping.
        """
        # Determine starting index based on parent node
        if op.parent_id is None:
            insert_pos = 0
        else:
            parent_pos = self._node_index.get(op.parent_id)
            if parent_pos is None:
                logger.warning(
                    "Parent %s not found for op %s, appending to end",
                    op.parent_id,
                    op.op_id,
                )
                insert_pos = len(self._nodes)
            else:
                insert_pos = parent_pos + 1

        # Canonical RGA traversal: Skip higher-priority siblings AND their subtrees
        skipped_parents: set[OpId] = set()
        while insert_pos < len(self._nodes):
            curr = self._nodes[insert_pos]

            if curr.parent_id == op.parent_id:
                if curr.op_id > op.op_id:
                    # Existing sibling has higher priority -> skip it and track its subtree
                    skipped_parents.add(curr.op_id)
                    insert_pos += 1
                else:
                    # Existing sibling has lower priority -> insert before it
                    break
            elif curr.parent_id in skipped_parents:
                # Node belongs to the subtree of a skipped sibling -> skip it
                skipped_parents.add(curr.op_id)
                insert_pos += 1
            else:
                # Reached a node outside of the current parent scope
                break

        # Create and insert node
        new_node = RGANode(
            op_id=op.op_id,
            char=op.char,
            parent_id=op.parent_id,
        )
        self._nodes.insert(insert_pos, new_node)
        self._rebuild_index()

        # Check if an out-of-order delete arrived before this insert
        if op.op_id in self._pending_deletes:
            self._pending_deletes.discard(op.op_id)
            idx = self._node_index[op.op_id]
            self._nodes[idx] = self._nodes[idx].with_tombstone()

    def _apply_delete(self, op: DeleteOp) -> None:
        """
        Mark target node as tombstone, or buffer if target not yet present.
        """
        target_pos = self._node_index.get(op.target_id)
        if target_pos is not None:
            target_node = self._nodes[target_pos]
            if not target_node.is_tombstone:
                self._nodes[target_pos] = target_node.with_tombstone()
        else:
            # Buffer delete for out-of-order delivery
            self._pending_deletes.add(op.target_id)

    def _rebuild_index(self) -> None:
        """Rebuild op_id -> index lookup."""
        self._node_index = {node.op_id: idx for idx, node in enumerate(self._nodes)}

"""
RGA engine: applies CRDT operations to the replicated sequence.

Implements the canonical Replicated Growable Array (RGA) insertion
traversal and tombstone delete applicator.

KEY INVARIANTS:
1. Commutativity: apply(opA, apply(opB, state)) == apply(opB, apply(opA, state))
   for all concurrent operations opA, opB at arbitrary tree depths.
2. Out-of-Order Tolerance: InsertOps arriving before their parent and
   DeleteOps arriving before their target are buffered and applied once
   their dependencies arrive.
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
        self._pending_inserts: list[InsertOp] = []  # buffered out-of-order inserts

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

        Returns True if applied (or buffered), False if duplicate.
        """
        if op.op_id in self._applied_ops:
            logger.debug("Duplicate op %s skipped", op.op_id)
            return False

        if isinstance(op, InsertOp):
            if op.parent_id is not None and op.parent_id not in self._node_index:
                logger.debug(
                    "Buffering insert %s (parent %s not yet present)",
                    op.op_id,
                    op.parent_id,
                )
                self._pending_inserts.append(op)
                return True
            self._applied_ops.add(op.op_id)
            self._apply_insert(op)
            self._drain_pending()
        elif isinstance(op, DeleteOp):
            self._applied_ops.add(op.op_id)
            self._apply_delete(op)
        else:
            raise TypeError(f"Unknown operation type: {type(op)}")

        return True

    def _drain_pending(self) -> None:
        """Apply buffered inserts whose parents have since arrived."""
        progress = True
        while progress:
            progress = False
            still_pending: list[InsertOp] = []
            for op in self._pending_inserts:
                if op.parent_id is None or op.parent_id in self._node_index:
                    self._applied_ops.add(op.op_id)
                    self._apply_insert(op)
                    progress = True
                else:
                    still_pending.append(op)
            self._pending_inserts = still_pending

    def _apply_insert(self, op: InsertOp) -> None:
        """
        Insert a new node using canonical RGA subtree skipping.

        Precondition: op.parent_id is None or present in _node_index.
        """
        if op.parent_id is None:
            insert_pos = 0
        else:
            parent_pos = self._node_index.get(op.parent_id)
            if parent_pos is None:
                raise RuntimeError(f"Parent {op.parent_id} not found for op {op.op_id}")
            insert_pos = parent_pos + 1

        skipped_parents: set[OpId] = set()
        while insert_pos < len(self._nodes):
            curr = self._nodes[insert_pos]

            if curr.parent_id == op.parent_id:
                if curr.op_id > op.op_id:
                    skipped_parents.add(curr.op_id)
                    insert_pos += 1
                else:
                    break
            elif curr.parent_id in skipped_parents:
                skipped_parents.add(curr.op_id)
                insert_pos += 1
            else:
                break

        new_node = RGANode(
            op_id=op.op_id,
            char=op.char,
            parent_id=op.parent_id,
        )
        self._nodes.insert(insert_pos, new_node)
        self._shift_index(insert_pos)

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
            self._pending_deletes.add(op.target_id)

    def _shift_index(self, from_pos: int) -> None:
        """Increment all index entries >= from_pos by 1, then add new entry.

        O(n) in number of nodes but avoids full dict reconstruction.
        The new node at from_pos is added by the caller after list.insert().
        """
        for op_id, idx in self._node_index.items():
            if idx >= from_pos:
                self._node_index[op_id] = idx + 1
        self._node_index[self._nodes[from_pos].op_id] = from_pos

    def _rebuild_index(self) -> None:
        """Rebuild op_id -> index lookup from scratch (for bulk loads)."""
        self._node_index = {node.op_id: idx for idx, node in enumerate(self._nodes)}

    def gc_tombstones(self, min_vv: dict[str, int]) -> int:
        """Remove tombstoned nodes acknowledged by all known sites.

        A tombstone is safe to remove when every site in min_vv has
        a counter >= the tombstone's op_id counter, meaning all sites
        have observed the delete.

        Args:
            min_vv: Minimum version vector across all known peers.
                Keys are str(site_id), values are counters.

        Returns:
            Number of tombstones removed.
        """
        removable: set[OpId] = set()
        for node in self._nodes:
            if not node.is_tombstone:
                continue
            site_key = str(node.op_id.site_id)
            if site_key in min_vv and min_vv[site_key] >= node.op_id.counter:
                removable.add(node.op_id)
        if not removable:
            return 0
        self._nodes = [n for n in self._nodes if n.op_id not in removable]
        self._rebuild_index()
        for op_id in removable:
            self._applied_ops.discard(op_id)
        logger.debug("removed %d acknowledged tombstones", len(removable))
        return len(removable)

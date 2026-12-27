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
import threading

from convergence_crdt.config import CoreConfig
from convergence_crdt.core.identifier import OpId
from convergence_crdt.core.operations import CRDTOp, DeleteOp, InsertOp
from convergence_crdt.core.rga_node import RGANode

logger = logging.getLogger(__name__)


class RGAEngine:
    """
    Replicated Growable Array (RGA) state engine.

    Thread-safe: all public operations are serialized by an internal
    re-entrant lock, so producers and network receivers may share one
    engine instance across threads.
    """

    def __init__(self, config: CoreConfig | None = None) -> None:
        self._lock = threading.RLock()
        self._config = config if config is not None else CoreConfig()
        self._gc_watermark: dict[str, int] = {}
        self._ops_since_gc: int = 0
        self._nodes: list[RGANode] = []
        self._applied_ops: set[OpId] = set()
        # op_id -> node object. Positions are *not* maintained here:
        # locating a node uses _position_of()'s identity scan, far
        # cheaper than shifting a Python dict of indices on every insert.
        self._by_id: dict[OpId, RGANode] = {}
        self._visible_count: int = 0
        # target_id -> delete_op_id for deletes buffered before their insert
        self._pending_deletes: dict[OpId, OpId] = {}
        self._pending_inserts: list[InsertOp] = []  # buffered out-of-order inserts

    @property
    def config(self) -> CoreConfig:
        return self._config

    @staticmethod
    def _validated_watermark(min_vv: dict[str, int]) -> dict[str, int]:
        """Validate and copy a GC watermark.

        Shared by ``set_gc_watermark`` and ``gc_tombstones`` so every
        GC entry point rejects bool/non-int/negative counters the same
        way instead of leaking a raw comparison error (or silently
        treating ``True`` as counter 1).
        """
        if not isinstance(min_vv, dict):
            raise TypeError(f"GC watermark must be a dict, got {type(min_vv).__name__}")
        watermark: dict[str, int] = {}
        for site_key, counter in min_vv.items():
            if isinstance(counter, bool) or not isinstance(counter, int) or counter < 0:
                raise ValueError(
                    f"GC watermark counter for {site_key!r} must be a non-negative int"
                )
            watermark[str(site_key)] = counter
        return watermark

    def set_gc_watermark(self, min_vv: dict[str, int]) -> None:
        """Record the minimum version vector across all known peers.

        Automatic GC passes (``config.gc_interval_ops``) only collect
        tombstones covered by this watermark; the default empty
        watermark collects nothing, so GC stays opt-in until the caller
        supplies peer acknowledgements.
        """
        watermark = self._validated_watermark(min_vv)
        with self._lock:
            self._gc_watermark = watermark

    def _track_op_for_gc(self) -> None:
        """Count an accepted op and run a GC pass when the interval hits."""
        self._ops_since_gc += 1
        if not self._config.enable_tombstone_gc:
            return
        if self._ops_since_gc >= self._config.gc_interval_ops:
            self._ops_since_gc = 0
            self.gc_tombstones(self._gc_watermark)

    @property
    def nodes(self) -> list[RGANode]:
        """Read-only access to internal node list."""
        with self._lock:
            return list(self._nodes)

    @property
    def applied_ops(self) -> set[OpId]:
        """Read-only access to the deduplication set."""
        with self._lock:
            return set(self._applied_ops)

    @property
    def pending_inserts(self) -> list[InsertOp]:
        """Buffered out-of-order inserts awaiting their parent."""
        with self._lock:
            return list(self._pending_inserts)

    @property
    def pending_deletes(self) -> dict[OpId, OpId]:
        """Buffered deletes as target_id -> delete_op_id."""
        with self._lock:
            return dict(self._pending_deletes)

    @property
    def visible_len(self) -> int:
        """Number of visible (non-tombstone) nodes, maintained incrementally."""
        with self._lock:
            return self._visible_count

    def last_visible_op_id(self) -> OpId | None:
        """OpId of the last visible node (reverse scan, no list copy)."""
        with self._lock:
            for node in reversed(self._nodes):
                if node.is_visible:
                    return node.op_id
            return None

    def get_text(self) -> str:
        """Reconstruct visible document text from non-tombstoned nodes."""
        with self._lock:
            return "".join(n.char for n in self._nodes if n.is_visible)

    def apply(self, op: CRDTOp) -> bool:
        """Apply a CRDT operation to the local state.

        Returns True if applied (or buffered), False if duplicate.
        """
        with self._lock:
            return self._apply_locked(op)

    def _apply_locked(self, op: CRDTOp) -> bool:
        if op.op_id in self._applied_ops:
            logger.debug("Duplicate op %s skipped", op.op_id)
            return False

        if isinstance(op, InsertOp):
            if op.parent_id is not None and op.parent_id not in self._by_id:
                logger.debug(
                    "Buffering insert %s (parent %s not yet present)",
                    op.op_id,
                    op.parent_id,
                )
                # Record as seen *now*, not at drain time: a redelivery of
                # the same buffered insert must be a duplicate (False),
                # otherwise _drain_pending would apply it twice.
                self._applied_ops.add(op.op_id)
                self._pending_inserts.append(op)
                self._track_op_for_gc()
                return True
            self._applied_ops.add(op.op_id)
            self._apply_insert(op)
            self._drain_pending()
        elif isinstance(op, DeleteOp):
            self._applied_ops.add(op.op_id)
            self._apply_delete(op)
        else:
            raise TypeError(f"Unknown operation type: {type(op)}")

        self._track_op_for_gc()
        return True

    def _drain_pending(self) -> None:
        """Apply buffered inserts whose parents have since arrived."""
        progress = True
        while progress:
            progress = False
            still_pending: list[InsertOp] = []
            for op in self._pending_inserts:
                if op.parent_id is None or op.parent_id in self._by_id:
                    self._applied_ops.add(op.op_id)
                    self._apply_insert(op)
                    progress = True
                else:
                    still_pending.append(op)
            self._pending_inserts = still_pending

    def _position_of(self, node: RGANode) -> int:
        """Index of *this exact node object* in the sequence.

        Identity scan instead of ``list.index(node)``: the latter runs
        the generated dataclass ``__eq__`` for every candidate, which
        dominates insert cost on long documents.
        """
        # Append/prepend fast paths (check ends before scanning).
        if self._nodes and self._nodes[-1] is node:
            return len(self._nodes) - 1
        if self._nodes and self._nodes[0] is node:
            return 0
        for idx, current in enumerate(self._nodes):
            if current is node:
                return idx
        raise RuntimeError(f"Node {node.op_id} missing from sequence (index corruption)")

    def _apply_insert(self, op: InsertOp) -> None:
        """
        Insert a new node using canonical RGA subtree skipping.

        Precondition: op.parent_id is None or present in _by_id.
        """
        if op.parent_id is None:
            insert_pos = 0
        else:
            parent_node = self._by_id.get(op.parent_id)
            if parent_node is None:
                raise RuntimeError(f"Parent {op.parent_id} not found for op {op.op_id}")
            # C-speed identity scan; no maintained position index to shift.
            insert_pos = self._position_of(parent_node) + 1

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
        self._by_id[op.op_id] = new_node

        if op.op_id in self._pending_deletes:
            delete_op_id = self._pending_deletes.pop(op.op_id)
            tombstone = new_node.with_tombstone(delete_op_id)
            self._nodes[insert_pos] = tombstone
            self._by_id[op.op_id] = tombstone
        elif new_node.is_visible:
            self._visible_count += 1

    def _apply_delete(self, op: DeleteOp) -> None:
        """
        Mark target node as tombstone, or buffer if target not yet present.
        """
        target_node = self._by_id.get(op.target_id)
        if target_node is not None:
            if not target_node.is_tombstone:
                tombstone = target_node.with_tombstone(op.op_id)
                self._nodes[self._position_of(target_node)] = tombstone
                self._by_id[op.target_id] = tombstone
                if target_node.is_visible:
                    self._visible_count -= 1
        else:
            self._pending_deletes[op.target_id] = op.op_id

    def _rebuild_index(self) -> None:
        """Rebuild op_id -> node lookup and visible count (for bulk loads/GC)."""
        self._by_id = {node.op_id: node for node in self._nodes}
        self._visible_count = sum(1 for node in self._nodes if node.is_visible)

    def gc_tombstones(self, min_vv: dict[str, int]) -> int:
        with self._lock:
            return self._gc_tombstones_locked(min_vv)

    def _gc_tombstones_locked(self, min_vv: dict[str, int]) -> int:
        """Remove tombstoned nodes acknowledged by all known sites.

        A tombstone is safe to remove only when *all* of the following
        hold:

        1. The minimum version vector covers the insert counter for the
           author's site (every peer saw the character).
        2. It also covers the *delete* counter for the deleter's site
           (every peer saw the deletion). Acknowledgement of the insert
           alone proves nothing about the delete.
        3. No live node or buffered insert references the tombstone as
           its parent (removing it would orphan that subtree).
        4. No buffered delete still targets it.

        Removed ids are deliberately retained in ``_applied_ops`` so a
        stale redelivery of the GC'd insert is rejected as a duplicate
        instead of resurrecting the character.

        Args:
            min_vv: Minimum version vector across all known peers.
                Keys are str(site_id), values are counters.

        Returns:
            Number of tombstones removed.
        """
        watermark = self._validated_watermark(min_vv)
        referenced_parents: set[OpId] = {
            n.parent_id for n in self._nodes if n.parent_id is not None
        } | {op.parent_id for op in self._pending_inserts if op.parent_id is not None}

        removable: set[OpId] = set()
        for node in self._nodes:
            if not node.is_tombstone or node.delete_op_id is None:
                continue
            if node.op_id in referenced_parents or node.op_id in self._pending_deletes:
                continue
            author_key = str(node.op_id.site_id)
            deleter_key = str(node.delete_op_id.site_id)
            if watermark.get(author_key, 0) < node.op_id.counter:
                continue
            if watermark.get(deleter_key, 0) < node.delete_op_id.counter:
                continue
            removable.add(node.op_id)
        if not removable:
            return 0
        self._nodes = [n for n in self._nodes if n.op_id not in removable]
        self._rebuild_index()
        logger.debug("removed %d acknowledged tombstones", len(removable))
        return len(removable)

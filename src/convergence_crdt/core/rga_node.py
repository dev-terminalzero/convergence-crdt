"""RGA node data structure representing an atomic sequence element."""

from __future__ import annotations

from dataclasses import dataclass

from convergence_crdt.core.identifier import OpId


@dataclass(frozen=True)
class RGANode:
    """Immutable node in the RGA sequence."""

    op_id: OpId
    char: str
    parent_id: OpId | None
    is_tombstone: bool = False
    # Identity of the DeleteOp that tombstoned this node (None for live
    # nodes and for legacy tombstones loaded from old snapshots).
    # GC safety depends on this: acknowledgement of the *insert* does
    # not imply acknowledgement of the *delete*.
    delete_op_id: OpId | None = None

    def with_tombstone(self, delete_op_id: OpId | None = None) -> RGANode:
        return RGANode(
            op_id=self.op_id,
            char=self.char,
            parent_id=self.parent_id,
            is_tombstone=True,
            delete_op_id=delete_op_id if delete_op_id is not None else self.delete_op_id,
        )

    @property
    def is_visible(self) -> bool:
        return not self.is_tombstone and len(self.char) > 0

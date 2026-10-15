"""
Collaborative text document built on the RGA CRDT engine.

Provides a user-facing API that translates integer positions
into RGA parent-ID operations, handles cursor tracking across
concurrent edits, and supports JSON serialization.
"""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass

from src.core.identifier import LamportClock, OpId
from src.core.operations import CRDTOp, DeleteOp, InsertOp
from src.core.rga_engine import RGAEngine

logger = logging.getLogger(__name__)


@dataclass
class Cursor:
    """Tracks a cursor position for a specific site."""

    site_id: uuid.UUID
    position: int = 0


class Document:
    """
    High-level collaborative text document.

    Wraps the RGA engine with:
    - Position-based insert/delete API
    - Automatic Lamport clock management
    - Cursor tracking across concurrent edits
    - JSON serialization for sync
    """

    def __init__(self, site_id: uuid.UUID | None = None) -> None:
        self._site_id = site_id or uuid.uuid4()
        self._clock = LamportClock(site_id=self._site_id)
        self._engine = RGAEngine()
        self._cursors: dict[uuid.UUID, Cursor] = {self._site_id: Cursor(site_id=self._site_id)}

    @property
    def site_id(self) -> uuid.UUID:
        return self._site_id

    @property
    def clock(self) -> LamportClock:
        return self._clock

    def get_text(self) -> str:
        """Return the visible document text."""
        return self._engine.get_text()

    def insert_at(self, position: int, char: str) -> InsertOp:
        """
        Insert a character at the given visible position.

        Args:
            position: 0-based index in the visible text.
            char: Single character to insert.

        Returns:
            The InsertOp that was applied (for broadcasting to peers).
        """
        if len(char) != 1:
            raise ValueError("insert_at requires a single character")

        parent_id = self._resolve_parent(position)
        op_id = self._clock.tick()

        op = InsertOp(op_id=op_id, char=char, parent_id=parent_id)
        self._engine.apply(op)

        # Update local cursor
        self._cursors[self._site_id].position = position + 1

        return op

    def delete_at(self, position: int) -> DeleteOp:
        """
        Delete the character at the given visible position.

        Args:
            position: 0-based index in the visible text.

        Returns:
            The DeleteOp that was applied (for broadcasting to peers).
        """
        target_id = self._resolve_visible_node(position)
        op_id = self._clock.tick()

        op = DeleteOp(op_id=op_id, target_id=target_id)
        self._engine.apply(op)

        # Update local cursor
        cursor = self._cursors[self._site_id]
        if cursor.position > position:
            cursor.position -= 1

        return op

    def apply_remote(self, op: CRDTOp) -> bool:
        """
        Apply a remote operation received from a peer.

        Updates the Lamport clock and adjusts local cursor position.

        Returns:
            True if applied, False if duplicate.
        """
        self._clock.observe(op.op_id.counter)
        applied = self._engine.apply(op)

        if applied:
            self._adjust_cursor_for_remote_op(op)

        return applied

    def get_cursor(self, site_id: uuid.UUID | None = None) -> int:
        """Get cursor position for a site (defaults to local site)."""
        sid = site_id or self._site_id
        cursor = self._cursors.get(sid)
        return cursor.position if cursor else 0

    def serialize(self) -> str:
        """Serialize the full document state to JSON for sync."""
        nodes_data = []
        for node in self._engine.nodes:
            nodes_data.append(
                {
                    "op_id": {
                        "counter": node.op_id.counter,
                        "site_id": str(node.op_id.site_id),
                    },
                    "char": node.char,
                    "parent_id": (
                        {
                            "counter": node.parent_id.counter,
                            "site_id": str(node.parent_id.site_id),
                        }
                        if node.parent_id
                        else None
                    ),
                    "is_tombstone": node.is_tombstone,
                }
            )

        state = {
            "site_id": str(self._site_id),
            "clock": self._clock.counter,
            "nodes": nodes_data,
            "applied_ops": [
                {"counter": oid.counter, "site_id": str(oid.site_id)}
                for oid in self._engine.applied_ops
            ],
        }
        return json.dumps(state)

    @classmethod
    def deserialize(cls, data: str) -> Document:
        """Reconstruct a Document from serialized JSON state."""
        state = json.loads(data)
        site_id = uuid.UUID(state["site_id"])
        doc = cls(site_id=site_id)
        doc._clock._counter = state["clock"]

        for node_data in state["nodes"]:
            op_id = OpId(
                counter=node_data["op_id"]["counter"],
                site_id=uuid.UUID(node_data["op_id"]["site_id"]),
            )
            parent_id = None
            if node_data["parent_id"] is not None:
                parent_id = OpId(
                    counter=node_data["parent_id"]["counter"],
                    site_id=uuid.UUID(node_data["parent_id"]["site_id"]),
                )

            from src.core.rga_node import RGANode

            node = RGANode(
                op_id=op_id,
                char=node_data["char"],
                parent_id=parent_id,
                is_tombstone=node_data["is_tombstone"],
            )
            doc._engine._nodes.append(node)

        doc._engine._rebuild_index()

        for oid_data in state["applied_ops"]:
            doc._engine._applied_ops.add(
                OpId(
                    counter=oid_data["counter"],
                    site_id=uuid.UUID(oid_data["site_id"]),
                )
            )

        return doc

    def _resolve_parent(self, position: int) -> OpId | None:
        """
        Find the OpId of the visible node at position-1.
        Returns None if inserting at the beginning.
        """
        if position == 0:
            return None

        visible_count = 0
        for node in self._engine.nodes:
            if node.is_visible:
                if visible_count == position - 1:
                    return node.op_id
                visible_count += 1

        # Position beyond end: parent is the last visible node
        for node in reversed(self._engine.nodes):
            if node.is_visible:
                return node.op_id
        return None

    def _resolve_visible_node(self, position: int) -> OpId:
        """Find the OpId of the visible node at the given position."""
        visible_count = 0
        for node in self._engine.nodes:
            if node.is_visible:
                if visible_count == position:
                    return node.op_id
                visible_count += 1

        raise IndexError(f"Position {position} out of range")

    def _adjust_cursor_for_remote_op(self, op: CRDTOp) -> None:
        """Adjust local cursor position when a remote op is applied."""
        cursor = self._cursors[self._site_id]

        if isinstance(op, InsertOp):
            # If the remote insert is before our cursor, shift right
            insert_pos = self._get_visible_position(op.op_id)
            if insert_pos is not None and insert_pos < cursor.position:
                cursor.position += 1
        elif isinstance(op, DeleteOp):
            # If the remote delete is before our cursor, shift left
            delete_pos = self._get_visible_position(op.target_id)
            if delete_pos is not None and delete_pos < cursor.position:
                cursor.position = max(0, cursor.position - 1)

    def _get_visible_position(self, op_id: OpId) -> int | None:
        """Get the visible text position of a node by its OpId."""
        visible_count = 0
        for node in self._engine.nodes:
            if node.op_id == op_id:
                return visible_count if node.is_visible else None
            if node.is_visible:
                visible_count += 1
        return None

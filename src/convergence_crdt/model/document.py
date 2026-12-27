"""
Collaborative text document built on the RGA CRDT engine.

Provides a user-facing API that translates integer positions
into RGA parent-ID operations, handles cursor tracking across
concurrent edits, and supports JSON serialization.
"""

from __future__ import annotations

import json
import logging
import threading
import uuid
from dataclasses import dataclass, replace

from convergence_crdt.config import EngineConfig
from convergence_crdt.core.identifier import LamportClock, OpId
from convergence_crdt.core.operations import CRDTOp, DeleteOp, InsertOp
from convergence_crdt.core.rga_engine import RGAEngine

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

    Thread-safe: public methods are serialized by an internal lock, so
    one Document may be edited from one thread while remote ops are
    applied from another.
    """

    def __init__(
        self,
        site_id: uuid.UUID | None = None,
        config: EngineConfig | None = None,
    ) -> None:
        """Create a document bound to ``site_id`` (or ``config.core.site_id``).

        An explicit ``site_id`` takes precedence over the config's; the
        effective config (``Document.config``) always reflects the
        resolved identity and drives engine GC behavior.
        """
        self._lock = threading.RLock()
        base = config if config is not None else EngineConfig()
        effective_core = replace(base.core, site_id=site_id) if site_id is not None else base.core
        self._config = EngineConfig(core=effective_core, sync=base.sync)
        self._site_id = effective_core.site_id
        self._clock = LamportClock(site_id=self._site_id)
        self._engine = RGAEngine(config=effective_core)
        self._cursors: dict[uuid.UUID, Cursor] = {self._site_id: Cursor(site_id=self._site_id)}

    @property
    def site_id(self) -> uuid.UUID:
        return self._site_id

    @property
    def config(self) -> EngineConfig:
        return self._config

    def set_gc_watermark(self, min_vv: dict[str, int]) -> None:
        """Supply the all-peers minimum VV used by automatic tombstone GC."""
        with self._lock:
            self._engine.set_gc_watermark(min_vv)

    def gc_tombstones(self, min_vv: dict[str, int]) -> int:
        """Manually collect acknowledged tombstones; returns count removed."""
        with self._lock:
            return self._engine.gc_tombstones(min_vv)

    @property
    def clock(self) -> LamportClock:
        return self._clock

    def get_text(self) -> str:
        """Return the visible document text."""
        with self._lock:
            return self._engine.get_text()

    def insert_at(self, position: int, char: str) -> InsertOp:
        with self._lock:
            return self._insert_at_locked(position, char)

    def _insert_at_locked(self, position: int, char: str) -> InsertOp:
        """
        Insert a character at the given visible position.

        Args:
            position: 0-based index in the visible text.
            char: Single character to insert.

        Returns:
            The InsertOp that was applied (for broadcasting to peers).
        """
        if not isinstance(char, str):
            raise TypeError(f"insert_at requires a str character, got {type(char).__name__}")
        if len(char) != 1:
            raise ValueError("insert_at requires a single character")
        if isinstance(position, bool) or not isinstance(position, int):
            raise TypeError(f"position must be an int, got {type(position).__name__}")

        visible_len = self._engine.visible_len
        if not 0 <= position <= visible_len:
            raise IndexError(f"Insert position {position} out of range (0..{visible_len})")

        parent_id = self._resolve_parent(position)
        op_id = self._clock.tick()

        op = InsertOp(op_id=op_id, char=char, parent_id=parent_id)
        self._engine.apply(op)

        # Update local cursor
        self._cursors[self._site_id].position = position + 1

        return op

    def delete_at(self, position: int) -> DeleteOp:
        with self._lock:
            return self._delete_at_locked(position)

    def _delete_at_locked(self, position: int) -> DeleteOp:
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
        with self._lock:
            return self._apply_remote_locked(op)

    def _apply_remote_locked(self, op: CRDTOp) -> bool:
        """
        Apply a remote operation received from a peer.

        Updates the Lamport clock and adjusts local cursor position.

        Returns:
            True if applied, False if duplicate.
        """
        # Capture the delete target's visible position *before*
        # applying: afterwards the node is a tombstone and
        # _get_visible_position would always return None.
        pre_delete_pos = (
            self._get_visible_position(op.target_id) if isinstance(op, DeleteOp) else None
        )
        # For inserts, capture the visible node immediately left of the
        # cursor (its anchor). Applying an insert can also drain
        # previously buffered inserts, so adjusting by the single op's
        # position would miss those; re-anchoring after the apply
        # accounts for every newly visible node in one step.
        is_insert = isinstance(op, InsertOp)
        insert_anchor = self._cursor_left_neighbor() if is_insert else None
        insert_cursor_before = self._cursors[self._site_id].position if is_insert else 0
        self._clock.observe(op.op_id.counter)
        applied = self._engine.apply(op)

        if applied:
            if is_insert:
                self._adjust_cursor_for_remote_insert(insert_anchor, insert_cursor_before)
            else:
                self._adjust_cursor_for_remote_op(op, delete_pos=pre_delete_pos)

        return applied

    def get_cursor(self, site_id: uuid.UUID | None = None) -> int:
        """Get cursor position for a site (defaults to local site)."""
        with self._lock:
            sid = site_id or self._site_id
            cursor = self._cursors.get(sid)
            return cursor.position if cursor else 0

    @staticmethod
    def _op_id_to_dict(op_id: OpId | None) -> dict[str, object] | None:
        if op_id is None:
            return None
        return {"counter": op_id.counter, "site_id": str(op_id.site_id)}

    @staticmethod
    def _op_id_from_dict(data: object) -> OpId | None:
        if data is None:
            return None
        if not isinstance(data, dict):
            raise TypeError(f"op_id must be an object, got {type(data).__name__}")
        counter = data.get("counter")
        if isinstance(counter, bool) or not isinstance(counter, int) or counter < 0:
            raise ValueError(f"op_id counter must be a non-negative int, got {counter!r}")
        site_raw = data.get("site_id")
        if site_raw is None:
            raise ValueError("op_id site_id is required")
        if not isinstance(site_raw, str):
            raise TypeError(f"op_id site_id must be a string, got {type(site_raw).__name__}")
        try:
            site_id = uuid.UUID(site_raw)
        except ValueError as exc:
            raise ValueError(f"op_id site_id is not a valid UUID: {site_raw!r}") from exc
        return OpId(counter=counter, site_id=site_id)

    def serialize(self) -> str:
        with self._lock:
            return self._serialize_locked()

    def _serialize_locked(self) -> str:
        """Serialize the full document state to JSON for sync.

        Includes buffered (pending) inserts/deletes and cursors, not
        just applied nodes: dropping pending state would resurrect
        buffered deletes and lose buffered inserts on restore.
        """
        nodes_data = []
        for node in self._engine.nodes:
            nodes_data.append(
                {
                    "op_id": self._op_id_to_dict(node.op_id),
                    "char": node.char,
                    "parent_id": self._op_id_to_dict(node.parent_id),
                    "is_tombstone": node.is_tombstone,
                    "delete_op_id": self._op_id_to_dict(node.delete_op_id),
                }
            )

        state = {
            "format_version": 2,
            "site_id": str(self._site_id),
            "clock": self._clock.counter,
            "nodes": nodes_data,
            "applied_ops": [self._op_id_to_dict(oid) for oid in self._engine.applied_ops],
            "pending_inserts": [
                {
                    "op_id": self._op_id_to_dict(op.op_id),
                    "char": op.char,
                    "parent_id": self._op_id_to_dict(op.parent_id),
                }
                for op in self._engine.pending_inserts
            ],
            "pending_deletes": [
                {
                    "target_id": self._op_id_to_dict(target_id),
                    "delete_op_id": self._op_id_to_dict(delete_op_id),
                }
                for target_id, delete_op_id in self._engine.pending_deletes.items()
            ],
            "cursors": {str(site_id): cursor.position for site_id, cursor in self._cursors.items()},
        }
        return json.dumps(state)

    @classmethod
    def deserialize(cls, data: str) -> Document:
        """Reconstruct a Document from serialized JSON state.

        Accepts legacy payloads without ``format_version`` (pending
        queues/cursors/delete ids simply absent). The Lamport clock is
        never trusted below the highest counter present in the payload,
        so a stale or tampered clock cannot mint colliding OpIds.
        """
        try:
            state = json.loads(data)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid document JSON: {exc}") from exc
        if not isinstance(state, dict):
            raise TypeError("document state must be a JSON object")
        format_version = state.get("format_version", 1)
        if isinstance(format_version, bool) or not isinstance(format_version, int):
            raise TypeError(f"format_version must be an int, got {format_version!r}")
        if format_version not in (1, 2):
            raise ValueError(f"unsupported document format_version: {format_version}")

        site_raw = state.get("site_id")
        if not isinstance(site_raw, str):
            raise TypeError(f"site_id must be a string, got {type(site_raw).__name__}")
        try:
            site_id = uuid.UUID(site_raw)
        except ValueError as exc:
            raise ValueError(f"site_id is not a valid UUID: {site_raw!r}") from exc
        doc = cls(site_id=site_id)

        stored_clock = state.get("clock")
        if isinstance(stored_clock, bool) or not isinstance(stored_clock, int):
            raise TypeError(f"clock must be an int, got {stored_clock!r}")
        if stored_clock < 0:
            raise ValueError(f"clock must be >= 0, got {stored_clock}")

        from convergence_crdt.core.rga_node import RGANode

        nodes_raw = state.get("nodes")
        if not isinstance(nodes_raw, list):
            raise TypeError(f"nodes must be a list, got {type(nodes_raw).__name__}")
        applied_raw = state.get("applied_ops")
        if not isinstance(applied_raw, list):
            raise TypeError(f"applied_ops must be a list, got {type(applied_raw).__name__}")

        max_counter = stored_clock
        seen_node_ids: set[OpId] = set()
        for node_data in nodes_raw:
            if not isinstance(node_data, dict):
                raise TypeError(f"node entries must be objects, got {type(node_data).__name__}")
            char = node_data.get("char")
            if not isinstance(char, str) or len(char) != 1:
                raise ValueError(f"node char must be a single-character string, got {char!r}")
            is_tombstone = node_data.get("is_tombstone")
            if not isinstance(is_tombstone, bool):
                raise TypeError(f"node is_tombstone must be a bool, got {is_tombstone!r}")
            op_id = cls._op_id_from_dict(node_data.get("op_id"))
            if op_id is None:
                raise ValueError("node op_id must not be null")
            if op_id in seen_node_ids:
                raise ValueError(f"duplicate node op_id: {op_id}")
            seen_node_ids.add(op_id)
            parent_id = cls._op_id_from_dict(node_data.get("parent_id"))
            if parent_id is not None and parent_id == op_id:
                raise ValueError(f"node {op_id} must not be its own parent")
            delete_op_id = cls._op_id_from_dict(node_data.get("delete_op_id"))
            max_counter = max(max_counter, op_id.counter)
            node = RGANode(
                op_id=op_id,
                char=char,
                parent_id=parent_id,
                is_tombstone=is_tombstone,
                delete_op_id=delete_op_id,
            )
            doc._engine._nodes.append(node)

        doc._engine._rebuild_index()

        for oid_data in applied_raw:
            oid = cls._op_id_from_dict(oid_data)
            if oid is None:
                raise ValueError("applied_ops entries must not be null")
            doc._engine._applied_ops.add(oid)
            max_counter = max(max_counter, oid.counter)

        pending_inserts_raw = state.get("pending_inserts", [])
        if not isinstance(pending_inserts_raw, list):
            raise TypeError("pending_inserts must be a list")
        seen_pending_ids: set[OpId] = set()
        for pending in pending_inserts_raw:
            if not isinstance(pending, dict):
                raise TypeError("pending_inserts entries must be objects")
            pending_op_id = cls._op_id_from_dict(pending.get("op_id"))
            if pending_op_id is None:
                raise ValueError("pending insert op_id must not be null")
            if pending_op_id in seen_node_ids or pending_op_id in seen_pending_ids:
                raise ValueError(f"duplicate pending insert op_id: {pending_op_id}")
            seen_pending_ids.add(pending_op_id)
            max_counter = max(max_counter, pending_op_id.counter)
            pending_char = pending.get("char")
            if not isinstance(pending_char, str) or len(pending_char) != 1:
                raise ValueError(
                    f"pending insert char must be a single-character string, got {pending_char!r}"
                )
            doc._engine._pending_inserts.append(
                InsertOp(
                    op_id=pending_op_id,
                    char=pending_char,
                    parent_id=cls._op_id_from_dict(pending.get("parent_id")),
                )
            )
            # Buffered ops count as seen (mirrors RGAEngine.apply).
            doc._engine._applied_ops.add(pending_op_id)

        pending_deletes_raw = state.get("pending_deletes", [])
        if not isinstance(pending_deletes_raw, list):
            raise TypeError("pending_deletes must be a list")
        for pending in pending_deletes_raw:
            if not isinstance(pending, dict):
                raise TypeError("pending_deletes entries must be objects")
            target_id = cls._op_id_from_dict(pending.get("target_id"))
            delete_op_id = cls._op_id_from_dict(pending.get("delete_op_id"))
            if target_id is None or delete_op_id is None:
                raise ValueError("pending delete target_id/delete_op_id must not be null")
            if target_id in doc._engine._pending_deletes:
                raise ValueError(f"duplicate pending delete for target: {target_id}")
            max_counter = max(max_counter, delete_op_id.counter)
            doc._engine._pending_deletes[target_id] = delete_op_id
            doc._engine._applied_ops.add(delete_op_id)

        cursors_raw = state.get("cursors", {})
        if not isinstance(cursors_raw, dict):
            raise TypeError("cursors must be an object")
        for site_id_str, position in cursors_raw.items():
            if isinstance(position, bool) or not isinstance(position, int) or position < 0:
                raise ValueError(f"cursor position must be a non-negative int, got {position!r}")
            cursor_site = uuid.UUID(site_id_str)
            doc._cursors[cursor_site] = Cursor(site_id=cursor_site, position=position)

        # Repair legacy/tampered snapshots whose buffered inserts'
        # parents are present in the loaded nodes: drain them now
        # instead of leaving them pending until the next local insert.
        doc._engine._drain_pending()

        # Clamp tampered cursor positions to the restored text bounds.
        visible_len = doc._engine.visible_len
        for cursor in doc._cursors.values():
            cursor.position = min(cursor.position, visible_len)

        doc._clock._counter = max_counter
        return doc

    def _resolve_parent(self, position: int) -> OpId | None:
        """
        Find the OpId of the visible node at position-1.
        Returns None if inserting at the beginning.
        """
        if position == 0:
            return None

        # Fast path for append (the commonest edit): the parent is the
        # last visible node, found by a short reverse scan.
        if position == self._engine.visible_len:
            return self._engine.last_visible_op_id()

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
        if isinstance(position, bool) or not isinstance(position, int):
            raise TypeError(f"position must be an int, got {type(position).__name__}")
        if position < 0:
            raise IndexError(f"Position {position} out of range")
        visible_count = 0
        for node in self._engine.nodes:
            if node.is_visible:
                if visible_count == position:
                    return node.op_id
                visible_count += 1

        raise IndexError(f"Position {position} out of range")

    def _visible_op_ids(self) -> list[OpId]:
        """OpIds of visible nodes, in document order."""
        return [node.op_id for node in self._engine.nodes if node.is_visible]

    def _cursor_left_neighbor(self) -> OpId | None:
        """Visible node immediately left of the local cursor (None at 0)."""
        cursor = self._cursors[self._site_id]
        if cursor.position <= 0:
            return None
        visible = self._visible_op_ids()
        if not visible:
            return None
        return visible[min(cursor.position, len(visible)) - 1]

    def _adjust_cursor_for_remote_insert(self, anchor: OpId | None, cursor_before: int) -> None:
        """Re-anchor the local cursor after a remote insert apply.

        Insert-only applies (including inserts drained from the
        engine's pending buffer) never remove visible nodes, so the
        cursor keeps sitting immediately after its pre-apply left
        neighbor; its new index automatically reflects every newly
        visible node inserted before that neighbor, while nodes
        inserted at/after the cursor correctly stay to its right.
        """
        cursor = self._cursors[self._site_id]
        if cursor_before <= 0:
            cursor.position = 0
            return
        visible_after = self._visible_op_ids()
        if anchor is not None and anchor in visible_after:
            cursor.position = visible_after.index(anchor) + 1
        else:
            # Defensive fallback for a cursor that did not point at a
            # visible node before the apply (invalid pre-state).
            cursor.position = min(cursor_before, len(visible_after))

    def _adjust_cursor_for_remote_op(self, op: CRDTOp, delete_pos: int | None = None) -> None:
        """Adjust local cursor position when a remote delete is applied."""
        cursor = self._cursors[self._site_id]

        if isinstance(op, DeleteOp) and delete_pos is not None and delete_pos < cursor.position:
            # Remote delete before our cursor: shift left. ``delete_pos``
            # is the pre-delete visible position captured by
            # apply_remote (post-delete the node is a tombstone).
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

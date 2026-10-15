"""CRDT operation definitions for Insert and Delete effectors."""

from __future__ import annotations

from dataclasses import dataclass

from src.core.identifier import OpId


@dataclass(frozen=True)
class InsertOp:
    """Insert a character after parent_id (or root if None)."""

    op_id: OpId
    char: str
    parent_id: OpId | None


@dataclass(frozen=True)
class DeleteOp:
    """Logically delete target_id by marking it as a tombstone."""

    op_id: OpId
    target_id: OpId


CRDTOp = InsertOp | DeleteOp

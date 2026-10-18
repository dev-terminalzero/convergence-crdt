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

    def __post_init__(self) -> None:
        if len(self.char) != 1:
            raise ValueError(f"char must be exactly 1 character, got {len(self.char)}")
        if self.op_id.counter < 0:
            raise ValueError(f"counter must be non-negative, got {self.op_id.counter}")


@dataclass(frozen=True)
class DeleteOp:
    """Logically delete target_id by marking it as a tombstone."""

    op_id: OpId
    target_id: OpId

    def __post_init__(self) -> None:
        if self.op_id.counter < 0:
            raise ValueError(f"counter must be non-negative, got {self.op_id.counter}")


CRDTOp = InsertOp | DeleteOp
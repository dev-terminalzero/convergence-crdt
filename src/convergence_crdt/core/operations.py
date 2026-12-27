"""CRDT operation definitions for Insert and Delete effectors."""

from __future__ import annotations

from dataclasses import dataclass

from convergence_crdt.core.identifier import OpId


@dataclass(frozen=True)
class InsertOp:
    """Insert a character after parent_id (or root if None)."""

    op_id: OpId
    char: str
    parent_id: OpId | None

    def __post_init__(self) -> None:
        if not isinstance(self.op_id, OpId):
            raise TypeError(f"op_id must be an OpId, got {type(self.op_id).__name__}")
        if self.parent_id is not None and not isinstance(self.parent_id, OpId):
            raise TypeError(
                f"parent_id must be an OpId or None, got {type(self.parent_id).__name__}"
            )
        if self.parent_id is not None and self.parent_id == self.op_id:
            raise ValueError("parent_id must not equal op_id (self-parent insert)")
        if not isinstance(self.char, str):
            raise TypeError(f"char must be a str, got {type(self.char).__name__}")
        if len(self.char) != 1:
            raise ValueError(f"char must be exactly 1 character, got {len(self.char)}")


@dataclass(frozen=True)
class DeleteOp:
    """Logically delete target_id by marking it as a tombstone."""

    op_id: OpId
    target_id: OpId

    def __post_init__(self) -> None:
        if not isinstance(self.op_id, OpId):
            raise TypeError(f"op_id must be an OpId, got {type(self.op_id).__name__}")
        if not isinstance(self.target_id, OpId):
            raise TypeError(f"target_id must be an OpId, got {type(self.target_id).__name__}")


CRDTOp = InsertOp | DeleteOp

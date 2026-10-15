"""RGA node data structure representing an atomic sequence element."""

from __future__ import annotations

from dataclasses import dataclass

from src.core.identifier import OpId


@dataclass(frozen=True)
class RGANode:
    """Immutable node in the RGA sequence."""

    op_id: OpId
    char: str
    parent_id: OpId | None
    is_tombstone: bool = False

    def with_tombstone(self) -> RGANode:
        return RGANode(
            op_id=self.op_id,
            char=self.char,
            parent_id=self.parent_id,
            is_tombstone=True,
        )

    @property
    def is_visible(self) -> bool:
        return not self.is_tombstone and len(self.char) > 0

"""
Wire format for serializing CRDT operations with causal metadata.

Each operation is wrapped in a CausalMessage containing:
  - The operation itself (InsertOp or DeleteOp)
  - The sender version vector at the time of creation (before the op)
  - The sender site_id

This causal context allows the receiver to determine whether
all predecessors of this operation have been received.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass

from src.core.identifier import OpId
from src.core.operations import CRDTOp, DeleteOp, InsertOp
from src.sync.version_vector import VersionVector


@dataclass(frozen=True)
class CausalMessage:
    """An operation with its causal context for network transmission."""

    op: CRDTOp
    sender_id: uuid.UUID
    causal_context: VersionVector

    def __post_init__(self) -> None:
        """Snapshot causal context so the message is genuinely immutable.

        frozen=True blocks attribute reassignment but not in-place mutation
        of the referenced VersionVector. Defensive copy closes the gap.
        """
        object.__setattr__(self, "causal_context", self.causal_context.copy())

    def to_json(self) -> str:
        """Serialize to JSON wire format."""
        op_data: dict[str, object]
        if isinstance(self.op, InsertOp):
            op_data = {
                "type": "insert",
                "op_id": {"counter": self.op.op_id.counter, "site_id": str(self.op.op_id.site_id)},
                "char": self.op.char,
                "parent_id": (
                    {
                        "counter": self.op.parent_id.counter,
                        "site_id": str(self.op.parent_id.site_id),
                    }
                    if self.op.parent_id
                    else None
                ),
            }
        elif isinstance(self.op, DeleteOp):
            op_data = {
                "type": "delete",
                "op_id": {"counter": self.op.op_id.counter, "site_id": str(self.op.op_id.site_id)},
                "target_id": {
                    "counter": self.op.target_id.counter,
                    "site_id": str(self.op.target_id.site_id),
                },
            }
        else:
            raise TypeError(f"Unknown op type: {type(self.op)}")

        payload = {
            "op": op_data,
            "sender_id": str(self.sender_id),
            "causal_context": self.causal_context.to_dict(),
        }
        return json.dumps(payload)

    @classmethod
    def from_json(cls, data: str) -> CausalMessage:
        """Deserialize from JSON wire format."""
        payload = json.loads(data)

        op_raw = payload["op"]
        op_type = op_raw["type"]
        op_id = OpId(
            counter=op_raw["op_id"]["counter"],
            site_id=uuid.UUID(op_raw["op_id"]["site_id"]),
        )

        op: CRDTOp
        if op_type == "insert":
            parent_id = None
            if op_raw["parent_id"] is not None:
                parent_id = OpId(
                    counter=op_raw["parent_id"]["counter"],
                    site_id=uuid.UUID(op_raw["parent_id"]["site_id"]),
                )
            op = InsertOp(op_id=op_id, char=op_raw["char"], parent_id=parent_id)
        elif op_type == "delete":
            target_id = OpId(
                counter=op_raw["target_id"]["counter"],
                site_id=uuid.UUID(op_raw["target_id"]["site_id"]),
            )
            op = DeleteOp(op_id=op_id, target_id=target_id)
        else:
            raise ValueError(f"Unknown op type: {op_type}")

        return cls(
            op=op,
            sender_id=uuid.UUID(payload["sender_id"]),
            causal_context=VersionVector.from_dict(payload["causal_context"]),
        )

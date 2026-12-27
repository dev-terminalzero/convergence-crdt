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

from convergence_crdt.core.identifier import OpId
from convergence_crdt.core.operations import CRDTOp, DeleteOp, InsertOp
from convergence_crdt.sync.version_vector import VersionVector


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

        Also validates field types and that ``sender_id`` is the op's
        originating site — the causal buffer advances VV entries by
        sender, so a mismatch would corrupt delivery tracking.
        """
        if not isinstance(self.op, (InsertOp, DeleteOp)):
            raise TypeError(f"op must be InsertOp or DeleteOp, got {type(self.op).__name__}")
        if not isinstance(self.sender_id, uuid.UUID):
            raise TypeError(f"sender_id must be a UUID, got {type(self.sender_id).__name__}")
        if not isinstance(self.causal_context, VersionVector):
            raise TypeError(
                f"causal_context must be a VersionVector, got {type(self.causal_context).__name__}"
            )
        if self.sender_id != self.op.op_id.site_id:
            raise ValueError(
                f"sender_id {self.sender_id} does not match op site {self.op.op_id.site_id}"
            )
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

    @staticmethod
    def _require_mapping(value: object, field: str) -> dict[str, object]:
        if not isinstance(value, dict):
            raise ValueError(  # noqa: TRY004 - wire contract: malformed payloads are ValueError
                f"{field} must be a JSON object, got {type(value).__name__}"
            )
        return value

    @staticmethod
    def _parse_uuid(value: object, field: str) -> uuid.UUID:
        if not isinstance(value, str):
            raise ValueError(  # noqa: TRY004 - wire contract: malformed payloads are ValueError
                f"{field} must be a UUID string, got {type(value).__name__}"
            )
        try:
            return uuid.UUID(value)
        except ValueError as exc:
            raise ValueError(f"{field} is not a valid UUID: {value!r}") from exc

    @staticmethod
    def _parse_op_id(value: object, field: str) -> OpId:
        raw = CausalMessage._require_mapping(value, field)
        counter = raw.get("counter")
        if isinstance(counter, bool) or not isinstance(counter, int):
            raise ValueError(  # noqa: TRY004 - wire contract: malformed payloads are ValueError
                f"{field}.counter must be an int, got {counter!r}"
            )
        return OpId(
            counter=counter,
            site_id=CausalMessage._parse_uuid(raw.get("site_id"), f"{field}.site_id"),
        )

    @classmethod
    def from_json(cls, data: str) -> CausalMessage:
        """Deserialize from JSON wire format.

        Raises ValueError (never leaking KeyError/TypeError from the
        parser) for any malformed payload: missing fields, wrong types,
        invalid UUIDs/counters/chars, or unknown op types.
        """
        try:
            payload = json.loads(data)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid CausalMessage JSON: {exc}") from exc

        try:
            root = cls._require_mapping(payload, "payload")
            op_raw = cls._require_mapping(root.get("op"), "op")
            op_type = op_raw.get("type")
            op_id = cls._parse_op_id(op_raw.get("op_id"), "op.op_id")

            op: CRDTOp
            if op_type == "insert":
                char = op_raw.get("char")
                if not isinstance(char, str) or len(char) != 1:
                    raise ValueError(f"op.char must be a single-character string, got {char!r}")
                parent_id = (
                    None
                    if op_raw.get("parent_id") is None
                    else cls._parse_op_id(op_raw.get("parent_id"), "op.parent_id")
                )
                op = InsertOp(op_id=op_id, char=char, parent_id=parent_id)
            elif op_type == "delete":
                target_id = cls._parse_op_id(op_raw.get("target_id"), "op.target_id")
                op = DeleteOp(op_id=op_id, target_id=target_id)
            else:
                raise ValueError(f"Unknown op type: {op_type!r}")

            sender_id = cls._parse_uuid(root.get("sender_id"), "sender_id")
            causal_raw = cls._require_mapping(root.get("causal_context"), "causal_context")
            causal_context = VersionVector.from_dict(causal_raw)  # type: ignore[arg-type]
            return cls(op=op, sender_id=sender_id, causal_context=causal_context)
        except ValueError:
            raise
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError(f"malformed CausalMessage payload: {exc}") from exc

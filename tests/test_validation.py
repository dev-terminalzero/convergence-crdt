"""Input-validation hardening: every untrusted boundary rejects cleanly."""

from __future__ import annotations

import json
import uuid

import pytest

from convergence_crdt.core.identifier import LamportClock, OpId
from convergence_crdt.core.operations import DeleteOp, InsertOp
from convergence_crdt.model.document import Document
from convergence_crdt.sync.op_log import OpLog
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.sync.wire_format import CausalMessage

SITE_A = uuid.UUID(int=1)
SITE_B = uuid.UUID(int=2)


class TestIdentifierValidation:
    def test_opid_rejects_negative_and_bool_counters(self) -> None:
        with pytest.raises(ValueError):
            OpId(counter=-1, site_id=SITE_A)
        with pytest.raises(TypeError):
            OpId(counter=True, site_id=SITE_A)  # type: ignore[arg-type]

    def test_opid_rejects_non_uuid_site(self) -> None:
        with pytest.raises(TypeError):
            OpId(counter=1, site_id=str(SITE_A))  # type: ignore[arg-type]

    def test_lamport_clock_validation(self) -> None:
        with pytest.raises(ValueError):
            LamportClock(site_id=SITE_A, initial=-1)
        clock = LamportClock(site_id=SITE_A)
        with pytest.raises(ValueError):
            clock.observe(-5)
        with pytest.raises(TypeError):
            clock.observe(1.5)  # type: ignore[arg-type]

    def test_ops_reject_wrong_types(self) -> None:
        with pytest.raises(TypeError):
            InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char=65, parent_id=None)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="a", parent_id="x")  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            DeleteOp(op_id=OpId(counter=1, site_id=SITE_A), target_id=None)  # type: ignore[arg-type]


class TestVersionVectorValidation:
    def test_set_is_monotonic(self) -> None:
        vv = VersionVector()
        vv.set(SITE_A, 10)
        vv.set(SITE_A, 10)  # equal is fine
        with pytest.raises(ValueError):
            vv.set(SITE_A, 3)

    def test_set_rejects_negative_and_bool(self) -> None:
        vv = VersionVector()
        with pytest.raises(ValueError):
            vv.set(SITE_A, -1)
        with pytest.raises(TypeError):
            vv.set(SITE_A, True)  # type: ignore[arg-type]

    def test_from_dict_validates_entries(self) -> None:
        with pytest.raises(ValueError):
            VersionVector.from_dict({"not-a-uuid": 1})
        with pytest.raises(ValueError):
            VersionVector.from_dict({str(SITE_A): -1})
        with pytest.raises(TypeError):
            VersionVector.from_dict({str(SITE_A): "3"})  # type: ignore[dict-item]
        with pytest.raises(TypeError):
            VersionVector.from_dict([1, 2])  # type: ignore[arg-type]

    def test_merge_rejects_foreign_type(self) -> None:
        with pytest.raises(TypeError):
            VersionVector().merge({"x": 1})  # type: ignore[arg-type]


def _valid_insert_payload() -> dict:
    return {
        "op": {
            "type": "insert",
            "op_id": {"counter": 1, "site_id": str(SITE_A)},
            "char": "A",
            "parent_id": None,
        },
        "sender_id": str(SITE_A),
        "causal_context": {},
    }


class TestWireFormatValidation:
    @pytest.mark.parametrize(
        "payload",
        [
            "not json",
            "{}",
            "[]",
            '{"op": {"type": "bogus"}}',
            # negative counter
            json.dumps(
                {
                    **_valid_insert_payload(),
                    "op": {
                        **_valid_insert_payload()["op"],
                        "op_id": {"counter": -1, "site_id": str(SITE_A)},
                    },
                }
            ),
            # bool counter
            json.dumps(
                {
                    **_valid_insert_payload(),
                    "op": {
                        **_valid_insert_payload()["op"],
                        "op_id": {"counter": True, "site_id": str(SITE_A)},
                    },
                }
            ),
            # bad uuid
            json.dumps({**_valid_insert_payload(), "sender_id": "nope"}),
            # char too long
            json.dumps(
                {**_valid_insert_payload(), "op": {**_valid_insert_payload()["op"], "char": "ab"}}
            ),
            # missing causal_context
            json.dumps({k: v for k, v in _valid_insert_payload().items() if k != "causal_context"}),
            # invalid causal context counter
            json.dumps({**_valid_insert_payload(), "causal_context": {str(SITE_A): -2}}),
            # sender/op site mismatch
            json.dumps({**_valid_insert_payload(), "sender_id": str(SITE_B)}),
        ],
    )
    def test_malformed_payloads_raise_value_error(self, payload: str) -> None:
        with pytest.raises(ValueError):
            CausalMessage.from_json(payload)

    def test_valid_payload_still_parses(self) -> None:
        msg = CausalMessage.from_json(json.dumps(_valid_insert_payload()))
        assert isinstance(msg.op, InsertOp)


class TestDocumentDeserializeValidation:
    def _state(self, doc: Document) -> dict:
        return json.loads(doc.serialize())

    def test_malformed_states_rejected(self) -> None:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "a")
        good = self._state(doc)

        variants = []
        missing = dict(good)
        del missing["nodes"]
        variants.append(missing)
        variants.append({**good, "format_version": 99})
        variants.append({**good, "clock": -1})
        variants.append({**good, "clock": "soon"})
        variants.append({**good, "nodes": {}})
        bad_char = json.loads(json.dumps(good))
        bad_char["nodes"][0]["char"] = "ab"
        variants.append(bad_char)
        bad_tomb = json.loads(json.dumps(good))
        bad_tomb["nodes"][0]["is_tombstone"] = "yes"
        variants.append(bad_tomb)
        bad_counter = json.loads(json.dumps(good))
        bad_counter["applied_ops"][0]["counter"] = -3
        variants.append(bad_counter)

        for variant in variants:
            with pytest.raises((TypeError, ValueError)):
                Document.deserialize(json.dumps(variant))

    def test_not_json_rejected(self) -> None:
        with pytest.raises(ValueError):
            Document.deserialize("this is not json")

    def test_position_bool_rejected(self) -> None:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "a")
        with pytest.raises(TypeError):
            doc.insert_at(True, "b")  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            doc.delete_at(True)  # type: ignore[arg-type]


class TestOpLogValidation:
    def test_pending_limit_validation(self, tmp_path) -> None:  # type: ignore[no-untyped-def]
        with OpLog(tmp_path / "t.db") as log:
            with pytest.raises(ValueError):
                log.pending(limit=-1)
            with pytest.raises(TypeError):
                log.pending(limit=True)  # type: ignore[arg-type]
            assert log.pending(limit=0) == []

    def test_prune_grace_validation(self, tmp_path) -> None:  # type: ignore[no-untyped-def]
        with OpLog(tmp_path / "t.db") as log, pytest.raises(ValueError):
            log.prune(VersionVector(), grace_ops=-1)

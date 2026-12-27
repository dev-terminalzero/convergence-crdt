"""Regression tests for the Batch A edge-case hardening fixes."""

import asyncio
import copy
import json
import socket
import sqlite3
import uuid
from pathlib import Path

import pytest

from convergence_crdt.config import CoreConfig
from convergence_crdt.core.identifier import OpId
from convergence_crdt.core.operations import DeleteOp, InsertOp
from convergence_crdt.core.rga_engine import RGAEngine
from convergence_crdt.model.document import Document
from convergence_crdt.sync.offline_manager import OfflineManager
from convergence_crdt.sync.op_log import OpLog
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.transport.client import TransportClient
from convergence_crdt.transport.relay import RelayServer

SITE_A = uuid.UUID(int=1001)
SITE_B = uuid.UUID(int=2002)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("localhost", 0))
        return int(sock.getsockname()[1])


class TestOfflineManagerOrdering:
    def test_failed_append_does_not_advance_vv(self, tmp_path: Path) -> None:
        log = OpLog(tmp_path / "t.db")
        log.close()
        vv = VersionVector()
        manager = OfflineManager(log, vv, SITE_A, lambda msg: True, online=False)
        with pytest.raises(sqlite3.ProgrammingError):
            manager.record_local_op(InsertOp(OpId(5, SITE_A), "z", None))
        assert vv.get(SITE_A) == 0

    def test_duplicate_op_rejected_without_resend(self, tmp_path: Path) -> None:
        sent: list = []
        vv = VersionVector()
        with OpLog(tmp_path / "t.db") as log:
            manager = OfflineManager(
                log, vv, SITE_A, lambda msg: sent.append(msg) or True, online=True
            )
            op = InsertOp(OpId(1, SITE_A), "a", None)
            manager.record_local_op(op)
            with pytest.raises(ValueError):
                manager.record_local_op(op)
            assert len(sent) == 1
            assert vv.get(SITE_A) == 1
            assert log.pending_count() == 0


class TestTransportConnectGuard:
    def test_double_connect_rejected_then_reconnect_after_disconnect(self) -> None:
        pytest.importorskip("websockets")
        port = _free_port()
        relay = RelayServer(host="localhost", port=port)
        client = TransportClient(f"ws://localhost:{port}")

        async def run() -> None:
            await relay.start()
            try:
                await client.connect()
                with pytest.raises(RuntimeError):
                    await client.connect()
                await asyncio.sleep(0.05)
                assert relay.client_count == 1
                await client.disconnect()
                await asyncio.sleep(0.05)
                assert relay.client_count == 0
                await client.connect()
                assert relay.client_count == 1
            finally:
                await client.disconnect()
                await relay.stop()

        asyncio.run(run())


class TestGcWatermarkValidation:
    def _engine_with_tombstone(self) -> tuple[RGAEngine, uuid.UUID, uuid.UUID]:
        author, deleter = uuid.UUID(int=3001), uuid.UUID(int=3002)
        engine = RGAEngine(CoreConfig(site_id=author))
        insert = InsertOp(OpId(1, author), "x", None)
        engine.apply(insert)
        engine.apply(DeleteOp(OpId(1, deleter), insert.op_id))
        return engine, author, deleter

    def test_gc_tombstones_rejects_bool_watermark(self) -> None:
        engine, author, deleter = self._engine_with_tombstone()
        with pytest.raises(ValueError):
            engine.gc_tombstones({str(author): True, str(deleter): True})  # type: ignore[dict-item]
        assert len(engine.nodes) == 1

    def test_gc_tombstones_rejects_string_watermark(self) -> None:
        engine, author, deleter = self._engine_with_tombstone()
        with pytest.raises(ValueError):
            engine.gc_tombstones({str(author): "bad", str(deleter): 1})  # type: ignore[dict-item]
        assert len(engine.nodes) == 1


class TestSelfParentInsert:
    def test_insert_op_rejects_self_parent(self) -> None:
        op_id = OpId(1, SITE_A)
        with pytest.raises(ValueError):
            InsertOp(op_id, "a", op_id)


class TestDeserializeStrictness:
    def _good_state(self) -> dict:
        doc = Document(site_id=SITE_A)
        doc.insert_at(0, "a")
        doc.insert_at(1, "b")
        return json.loads(doc.serialize())

    def test_missing_counter_raises_value_error_not_key_error(self) -> None:
        state = copy.deepcopy(self._good_state())
        del state["nodes"][0]["op_id"]["counter"]
        with pytest.raises(ValueError):
            Document.deserialize(json.dumps(state))

    def test_duplicate_node_op_ids_rejected(self) -> None:
        state = copy.deepcopy(self._good_state())
        state["nodes"].append(copy.deepcopy(state["nodes"][0]))
        with pytest.raises(ValueError):
            Document.deserialize(json.dumps(state))

    def test_cursor_beyond_text_is_clamped(self) -> None:
        state = self._good_state()
        state["cursors"] = {str(SITE_A): 999}
        restored = Document.deserialize(json.dumps(state))
        assert restored.get_cursor(SITE_A) == 2

    def test_pending_insert_with_present_parent_is_drained_on_load(self) -> None:
        state = self._good_state()
        state["pending_inserts"].append(
            {
                "op_id": {"counter": 99, "site_id": str(SITE_A)},
                "char": "z",
                "parent_id": state["nodes"][0]["op_id"],
            }
        )
        restored = Document.deserialize(json.dumps(state))
        assert restored.get_text() == "azb"
        assert json.loads(restored.serialize())["pending_inserts"] == []

    def test_self_parent_pending_insert_rejected(self) -> None:
        state = self._good_state()
        self_id = {"counter": 100, "site_id": str(SITE_A)}
        state["pending_inserts"].append({"op_id": self_id, "char": "z", "parent_id": self_id})
        with pytest.raises(ValueError):
            Document.deserialize(json.dumps(state))

"""Concurrency tests: shared instances must not lose or duplicate work."""

from __future__ import annotations

import sqlite3
import threading
import uuid
from collections.abc import Callable
from pathlib import Path

from convergence_crdt.core.identifier import LamportClock, OpId
from convergence_crdt.core.operations import InsertOp
from convergence_crdt.model.document import Document
from convergence_crdt.sync.causal_buffer import CausalDeliveryBuffer
from convergence_crdt.sync.op_log import OpLog
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.sync.wire_format import CausalMessage

SITE_A = uuid.UUID(int=1)


def _run_threads(workers: list[Callable[[], None]]) -> None:
    threads = [threading.Thread(target=w) for w in workers]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    assert all(not t.is_alive() for t in threads)


class TestClockAndVectorConcurrency:
    def test_concurrent_ticks_are_unique(self) -> None:
        clock = LamportClock(site_id=SITE_A)
        seen: list[int] = []
        lock = threading.Lock()

        def tick_many() -> None:
            local = [clock.tick().counter for _ in range(250)]
            with lock:
                seen.extend(local)

        _run_threads([tick_many] * 4)
        assert sorted(seen) == list(range(1, 1001))

    def test_concurrent_vv_increments(self) -> None:
        vv = VersionVector()

        def inc_many() -> None:
            for _ in range(500):
                vv.increment(SITE_A)

        _run_threads([inc_many] * 4)
        assert vv.get(SITE_A) == 2000


class TestDocumentConcurrency:
    def test_concurrent_inserts_at_end_all_land(self) -> None:
        doc = Document(site_id=SITE_A)

        def insert_many() -> None:
            for _ in range(50):
                doc.insert_at(len(doc.get_text()), "x")

        _run_threads([insert_many] * 4)
        assert len(doc.get_text()) == 200


class TestCausalBufferConcurrency:
    def test_concurrent_duplicate_receive_delivers_once(self) -> None:
        buf = CausalDeliveryBuffer(VersionVector())
        op = InsertOp(op_id=OpId(counter=1, site_id=SITE_A), char="A", parent_id=None)
        msg = CausalMessage(op=op, sender_id=SITE_A, causal_context=VersionVector())
        delivered: list[int] = []
        lock = threading.Lock()

        def receive_many() -> None:
            for _ in range(50):
                with lock:
                    delivered.extend(buf.receive(msg))

        _run_threads([receive_many] * 4)
        assert delivered == [op]


class TestOpLogConcurrency:
    def test_concurrent_appends_from_many_threads(self, tmp_path: Path) -> None:
        def make_msg(counter: int) -> CausalMessage:
            return CausalMessage(
                op=InsertOp(op_id=OpId(counter=counter, site_id=SITE_A), char="A", parent_id=None),
                sender_id=SITE_A,
                causal_context=VersionVector(),
            )

        with OpLog(tmp_path / "t.db") as log:

            def append_range(start: int) -> None:
                for counter in range(start, start + 100):
                    log.append(make_msg(counter))

            _run_threads([lambda s=s: append_range(s) for s in (1, 101, 201, 301)])
            assert log.pending_count() == 400

        # Idempotent close + use-after-close error.
        log2 = OpLog(tmp_path / "t2.db")
        log2.close()
        log2.close()
        try:
            log2.pending_count()
        except sqlite3.ProgrammingError as exc:
            assert "closed" in str(exc)
        else:
            raise AssertionError("use after close should raise")

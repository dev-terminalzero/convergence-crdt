"""Tests for WebSocket transport layer."""

import asyncio

import pytest

websockets = pytest.importorskip("websockets")

from convergence_crdt.transport.client import TransportClient
from convergence_crdt.transport.relay import RelayServer


def _find_free_port() -> int:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


def test_relay_broadcasts_between_clients() -> None:
    """Message from client A arrives at client B but not back at A."""
    port = _find_free_port()
    relay = RelayServer(host="localhost", port=port)
    _received_a: list[str] = []
    received_b: list[str] = []

    async def run() -> None:
        await relay.start()
        try:
            ws_a = await websockets.connect(f"ws://localhost:{port}")
            ws_b = await websockets.connect(f"ws://localhost:{port}")
            await asyncio.sleep(0.05)

            await ws_a.send("hello from A")
            msg = await asyncio.wait_for(ws_b.recv(), timeout=1.0)
            received_b.append(msg)

            await asyncio.sleep(0.05)

            await ws_b.close()
            await ws_a.close()
        finally:
            await relay.stop()

    asyncio.run(run())

    assert received_b == ["hello from A"]


def test_relay_client_count() -> None:
    """Relay tracks connected clients accurately."""
    port = _find_free_port()
    relay = RelayServer(host="localhost", port=port)

    async def run() -> None:
        await relay.start()
        try:
            assert relay.client_count == 0
            ws = await websockets.connect(f"ws://localhost:{port}")
            await asyncio.sleep(0.05)
            assert relay.client_count == 1
            await ws.close()
            await asyncio.sleep(0.05)
            assert relay.client_count == 0
        finally:
            await relay.stop()

    asyncio.run(run())


def test_client_send_without_connect_raises() -> None:
    """Sending on a disconnected client raises ConnectionError."""
    client = TransportClient(uri="ws://localhost:1")
    assert not client.connected
    with pytest.raises(ConnectionError):
        asyncio.run(client.send("test"))


def test_transport_client_roundtrip_through_relay() -> None:
    """TransportClient connects, reports connected, sends and receives.

    Regression: ``connected`` used the removed ``ws.open`` attribute and
    raised AttributeError on websockets >= 14 the moment a real client
    connected.
    """
    port = _find_free_port()
    relay = RelayServer(host="localhost", port=port)
    received: list[str] = []

    async def run() -> None:
        await relay.start()
        try:
            client_a = TransportClient(uri=f"ws://localhost:{port}", on_receive=received.append)
            await client_a.connect()
            assert client_a.connected

            ws_b = await websockets.connect(f"ws://localhost:{port}")
            await asyncio.sleep(0.05)

            # A -> relay -> B (raw socket)
            await client_a.send("hello from client A")
            assert await asyncio.wait_for(ws_b.recv(), timeout=1.0) == "hello from client A"

            # B -> relay -> A (TransportClient receive loop)
            await ws_b.send("hello from B")
            deadline = asyncio.get_event_loop().time() + 1.0
            while not received and asyncio.get_event_loop().time() < deadline:
                await asyncio.sleep(0.02)
            assert received == ["hello from B"]

            await ws_b.close()
            await client_a.disconnect()
            assert not client_a.connected
        finally:
            await relay.stop()

    asyncio.run(run())


def test_heartbeat_sends_protocol_pings() -> None:
    """heartbeat_interval_ms drives periodic ws.ping() calls."""

    class FakeWS:
        def __init__(self) -> None:
            self.pings = 0
            self.close_code = None

        async def ping(self) -> None:
            self.pings += 1

        async def close(self) -> None:
            self.close_code = 1000

    async def run() -> None:
        client = TransportClient(uri="ws://unused", heartbeat_interval_ms=10)
        fake = FakeWS()
        client._ws = fake
        task = asyncio.create_task(client._heartbeat_loop())
        await asyncio.sleep(0.055)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert fake.pings >= 2

    asyncio.run(run())


def test_heartbeat_interval_validation() -> None:
    with pytest.raises(ValueError):
        TransportClient(uri="ws://unused", heartbeat_interval_ms=0)
    with pytest.raises(TypeError):
        TransportClient(uri="ws://unused", heartbeat_interval_ms=True)  # type: ignore[arg-type]

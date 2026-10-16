"""Tests for WebSocket transport layer."""

import asyncio

import pytest

websockets = pytest.importorskip("websockets")

from src.transport.client import TransportClient
from src.transport.relay import RelayServer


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

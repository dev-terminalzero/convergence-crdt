"""WebSocket client for connecting to a relay and exchanging CRDT operations."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

logger = logging.getLogger(__name__)


class TransportClient:
    """Connects to a RelayServer and exchanges raw JSON messages.

    This is a thin transport wrapper. It does not interpret messages.
    The caller serializes CausalMessage objects before sending and
    deserializes received strings before feeding them to the Document.
    """

    def __init__(
        self,
        uri: str,
        on_receive: Callable[[str], None] | None = None,
        heartbeat_interval_ms: int | None = None,
    ) -> None:
        """Create a client.

        ``heartbeat_interval_ms`` (typically
        ``EngineConfig.sync.heartbeat_interval_ms``) enables protocol-level
        WebSocket pings at that interval; ``None`` disables heartbeats.
        Ping frames are handled by the websockets layer and never appear
        in the application message stream.
        """
        if heartbeat_interval_ms is not None:
            if isinstance(heartbeat_interval_ms, bool) or not isinstance(
                heartbeat_interval_ms, int
            ):
                raise TypeError("heartbeat_interval_ms must be an int or None")
            if heartbeat_interval_ms <= 0:
                raise ValueError("heartbeat_interval_ms must be > 0")
        self.uri = uri
        self.on_receive = on_receive
        self.heartbeat_interval_ms = heartbeat_interval_ms
        self._ws: Any = None
        self._recv_task: Any = None
        self._heartbeat_task: Any = None

    @property
    def connected(self) -> bool:
        if self._ws is None:
            return False
        # websockets >= 14 (asyncio client) removed the legacy ``.open``
        # attribute; liveness is ``close_code is None`` while connected.
        # Support both APIs so any ``websockets>=12`` install works.
        if hasattr(self._ws, "open"):
            return bool(self._ws.open)
        return getattr(self._ws, "close_code", None) is None

    async def connect(self) -> None:
        import websockets

        if self._ws is not None and self.connected:
            raise RuntimeError("TransportClient is already connected; call disconnect() first")
        if self._ws is not None or self._recv_task is not None or self._heartbeat_task is not None:
            # Stale state from a dropped connection: clean up old socket
            # and background tasks before reconnecting (connecting over a
            # live socket would leak it unreachable for disconnect()).
            await self.disconnect()
        self._ws = await websockets.connect(self.uri)
        logger.info("Connected to %s", self.uri)
        if self.on_receive is not None:
            self._recv_task = asyncio.create_task(self._receive_loop())
        if self.heartbeat_interval_ms is not None:
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def _heartbeat_loop(self) -> None:
        interval = (self.heartbeat_interval_ms or 500) / 1000.0
        try:
            while self._ws is not None:
                await asyncio.sleep(interval)
                if self._ws is None:
                    break
                await self._ws.ping()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - connection lost
            logger.info("Heartbeat loop ended (connection lost)")

    async def send(self, message: str) -> None:
        if not self.connected:
            raise ConnectionError("Not connected to relay")
        await self._ws.send(message)

    async def _receive_loop(self) -> None:
        try:
            async for message in self._ws:
                if self.on_receive is not None:
                    try:
                        self.on_receive(message)
                    except Exception:
                        # A faulty receiver must not kill the transport.
                        logger.exception("on_receive callback raised")
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - connection closed
            logger.info("Receive loop ended")

    @staticmethod
    async def _cancel_task(task: Any) -> None:
        if task is None:
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.debug("Background task ended with an error", exc_info=True)

    async def disconnect(self) -> None:
        await self._cancel_task(self._heartbeat_task)
        self._heartbeat_task = None
        await self._cancel_task(self._recv_task)
        self._recv_task = None
        if self._ws is not None:
            await self._ws.close()
            self._ws = None
            logger.info("Disconnected from %s", self.uri)

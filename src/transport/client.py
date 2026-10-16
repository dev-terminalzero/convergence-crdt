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
    ) -> None:
        self.uri = uri
        self.on_receive = on_receive
        self._ws: Any = None
        self._recv_task: Any = None

    @property
    def connected(self) -> bool:
        return self._ws is not None and self._ws.open

    async def connect(self) -> None:
        import websockets

        self._ws = await websockets.connect(self.uri)
        logger.info("Connected to %s", self.uri)
        if self.on_receive is not None:
            self._recv_task = asyncio.create_task(self._receive_loop())

    async def send(self, message: str) -> None:
        if not self.connected:
            raise ConnectionError("Not connected to relay")
        await self._ws.send(message)

    async def _receive_loop(self) -> None:
        try:
            async for message in self._ws:
                if self.on_receive is not None:
                    self.on_receive(message)
        except Exception:  # noqa: BLE001 - Connection closed
            logger.info("Receive loop ended")

    async def disconnect(self) -> None:
        if self._recv_task is not None:
            self._recv_task.cancel()
            try:
                await self._recv_task
            except asyncio.CancelledError:
                pass
            self._recv_task = None
        if self._ws is not None:
            await self._ws.close()
            self._ws = None
            logger.info("Disconnected from %s", self.uri)

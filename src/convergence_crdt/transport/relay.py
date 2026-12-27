"""WebSocket relay server for broadcasting CRDT operations between sites."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

logger = logging.getLogger(__name__)


class RelayServer:
    """Dumb broadcast hub. Forwards messages from one client to all others.

    No message inspection, no ordering, no persistence. The CRDT layer
    handles causal ordering and convergence.
    """

    def __init__(self, host: str = "localhost", port: int = 8765) -> None:
        self.host = host
        self.port = port
        self._clients: set[Any] = set()
        self._server: Any = None

    @property
    def client_count(self) -> int:
        return len(self._clients)

    async def _handler(self, websocket: Any) -> None:
        self._clients.add(websocket)
        remote = websocket.remote_address
        logger.info("Client connected: %s (total: %d)", remote, len(self._clients))
        try:
            async for message in websocket:
                await self._broadcast(message, sender=websocket)
        except Exception:  # noqa: BLE001 - Connection closed
            logger.debug("Connection closed: %s", remote)
        finally:
            self._clients.discard(websocket)
            logger.info("Client disconnected: %s (total: %d)", remote, len(self._clients))

    async def _broadcast(self, message: str, sender: Any) -> None:
        targets = [c for c in self._clients if c is not sender]
        if targets:
            await asyncio.gather(
                *(c.send(message) for c in targets),
                return_exceptions=True,
            )

    async def start(self) -> None:
        import websockets

        self._server = await websockets.serve(self._handler, self.host, self.port)
        logger.info("Relay listening on ws://%s:%d", self.host, self.port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._clients.clear()
            logger.info("Relay stopped")

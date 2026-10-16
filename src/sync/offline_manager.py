"""Coordinates local op capture with connection state.

While offline, every locally generated op is written to the OpLog.
On reconnect, pending ops are drained in causal order and handed to
the transport callback for delivery.

CAUSAL CONTEXT CONVENTION (Convention 1):
    The causal_context stamped on each message is the local VV BEFORE
    the op counter is advanced. This matches the CausalDeliveryBuffer
    expectation that the context excludes the op itself.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable

from src.core.operations import CRDTOp
from src.sync.op_log import OpLog
from src.sync.version_vector import VersionVector
from src.sync.wire_format import CausalMessage

logger = logging.getLogger(__name__)

SendFn = Callable[[CausalMessage], bool]


class OfflineManager:
    """Captures local ops and replays them once connectivity returns."""

    def __init__(
        self,
        op_log: OpLog,
        local_vv: VersionVector,
        site_id: uuid.UUID,
        send: SendFn,
        online: bool = True,
    ) -> None:
        self._log = op_log
        self._vv = local_vv
        self._site_id = site_id
        self._send = send
        self._online = online

    @property
    def is_online(self) -> bool:
        return self._online

    @property
    def backlog(self) -> int:
        """Number of unflushed ops in the log."""
        return self._log.pending_count()

    def record_local_op(self, op: CRDTOp) -> CausalMessage:
        """Wrap op in causal context, persist, then try immediate send.

        The causal context is a snapshot of the local VV BEFORE advancing
        the sender counter (Convention 1). The VV is then advanced to
        reflect the new op.
        """
        ctx = self._vv.copy()
        msg = CausalMessage(op=op, sender_id=self._site_id, causal_context=ctx)

        op_counter = op.op_id.counter
        if op_counter > self._vv.get(self._site_id):
            self._vv.set(self._site_id, op_counter)

        self._log.append(msg)

        if self._online and self._send(msg):
            self._log.mark_flushed([msg])

        return msg

    def go_offline(self) -> None:
        """Switch to offline mode. Future ops are logged but not sent."""
        self._online = False
        logger.info("Site %s went offline", self._site_id)

    def reconnect(self) -> int:
        """Attempt to drain the backlog. Stops at first send failure.

        Returns the number of ops successfully sent. On partial failure,
        the manager reverts to offline mode to preserve causal order.
        """
        self._online = True
        sent = 0

        for msg in self._log.pending():
            if not self._send(msg):
                self._online = False
                logger.warning("Replay stalled after %d ops", sent)
                break
            self._log.mark_flushed([msg])
            sent += 1

        if sent > 0:
            logger.info("Replayed %d ops for site %s", sent, self._site_id)

        return sent

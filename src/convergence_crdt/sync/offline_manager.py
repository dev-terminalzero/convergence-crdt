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
import threading
import uuid
from collections.abc import Callable

from convergence_crdt.core.operations import CRDTOp
from convergence_crdt.sync.op_log import OpLog
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.sync.wire_format import CausalMessage

logger = logging.getLogger(__name__)

SendFn = Callable[[CausalMessage], bool]


class OfflineManager:
    """Captures local ops and replays them once connectivity returns.

    Thread-safe: public methods are serialized by an internal lock
    (the send callback runs under the lock; it may re-enter manager
    methods on the same thread).
    """

    def __init__(
        self,
        op_log: OpLog,
        local_vv: VersionVector,
        site_id: uuid.UUID,
        send: SendFn,
        online: bool = True,
    ) -> None:
        self._lock = threading.RLock()
        self._log = op_log
        self._vv = local_vv
        self._site_id = site_id
        self._send = send
        self._online = online

    @property
    def is_online(self) -> bool:
        with self._lock:
            return self._online

    @property
    def backlog(self) -> int:
        """Number of unflushed ops in the log."""
        with self._lock:
            return self._log.pending_count()

    def _try_send(self, msg: CausalMessage) -> bool:
        """Attempt delivery; transport exceptions count as a failed send.

        Send callbacks signal failure either by returning False *or* by
        raising (e.g. ConnectionError from a dropped socket). Neither
        may escape into the local edit path.
        """
        try:
            return bool(self._send(msg))
        except Exception:  # noqa: BLE001 - callbacks may raise arbitrary transport errors
            logger.warning("Send failed for op %s; will queue for replay", msg.op.op_id)
            return False

    def record_local_op(self, op: CRDTOp) -> CausalMessage:
        with self._lock:
            return self._record_local_op_locked(op)

    def _record_local_op_locked(self, op: CRDTOp) -> CausalMessage:
        """Wrap op in causal context, persist, then try immediate send.

        The causal context is a snapshot of the local VV BEFORE advancing
        the sender counter (Convention 1). The VV is then advanced to
        reflect the new op.

        If the op belongs to another site it is rejected before any
        state changes. If sending fails (returns False or raises), the
        manager drops to offline mode and the persisted op stays in the
        backlog for ``reconnect()`` — callers never see transport errors.

        Persistence happens before the local VV is advanced, so a
        storage failure cannot strand the VV ahead of the log. A
        duplicate ``op_id`` raises ``ValueError`` before any send or
        state change (re-recording would otherwise stamp a causal
        context that already includes the op itself).
        """
        if op.op_id.site_id != self._site_id:
            raise ValueError(
                f"record_local_op requires ops from site {self._site_id}, "
                f"got op from {op.op_id.site_id}"
            )

        ctx = self._vv.copy()
        msg = CausalMessage(op=op, sender_id=self._site_id, causal_context=ctx)

        # Persist first: if the log is closed/full this raises with the
        # local VV still untouched. append() returning False means the
        # op_id is already logged (duplicate record) — reject it rather
        # than re-sending under a self-inclusive causal context.
        if not self._log.append(msg):
            raise ValueError(f"duplicate local op already logged: {op.op_id}")

        op_counter = op.op_id.counter
        if op_counter > self._vv.get(self._site_id):
            self._vv.set(self._site_id, op_counter)

        if self._online:
            if self._try_send(msg):
                self._log.mark_flushed([msg])
            else:
                self._online = False
                logger.warning("Went offline: op %s queued for replay", msg.op.op_id)

        return msg

    def go_offline(self) -> None:
        """Switch to offline mode. Future ops are logged but not sent."""
        with self._lock:
            self._online = False
        logger.info("Site %s went offline", self._site_id)

    def reconnect(self) -> int:
        with self._lock:
            return self._reconnect_locked()

    def _reconnect_locked(self) -> int:
        """Attempt to drain the backlog. Stops at first send failure.

        Returns the number of ops successfully sent. On partial failure
        (including the send callback raising), the manager reverts to
        offline mode to preserve causal order.
        """
        self._online = True
        sent = 0

        # Drain in batches so a huge backlog is never fully materialized
        # in memory; causal (seq) order is preserved across batches.
        while True:
            batch = self._log.pending(limit=100)
            if not batch:
                break
            stalled = False
            for msg in batch:
                if not self._try_send(msg):
                    self._online = False
                    logger.warning("Replay stalled after %d ops", sent)
                    stalled = True
                    break
                self._log.mark_flushed([msg])
                sent += 1
            if stalled:
                break

        if sent > 0:
            logger.info("Replayed %d ops for site %s", sent, self._site_id)

        return sent

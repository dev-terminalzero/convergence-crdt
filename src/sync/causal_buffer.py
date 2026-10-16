"""
Causal Delivery Buffer for CmRDT operation ordering.

Implements the causal delivery guarantee required by op-based CRDTs:
an operation is only delivered to the application layer when all of
its causal predecessors have already been delivered.

CAUSAL CONTEXT CONVENTION:
    msg.causal_context is the sender version vector BEFORE the op was
    created (it does NOT include the op itself). E.g. op A:2 carries
    causal_context={A:1}. Consequently a message is deliverable iff the
    local version vector dominates its causal context.

ALGORITHM:
1. Incoming message arrives with its causal_context.
2. If local_vv dominates causal_context -> deliver immediately.
   Otherwise buffer it.
3. After each delivery, re-check the buffer for newly deliverable messages.
4. Stale messages are rejected once they exceed stale_threshold.
"""

from __future__ import annotations

import logging

from src.core.operations import CRDTOp
from src.sync.version_vector import VersionVector
from src.sync.wire_format import CausalMessage

logger = logging.getLogger(__name__)


class CausalDeliveryBuffer:
    """Buffers out-of-order operations and delivers them in causal order."""

    def __init__(
        self,
        local_vv: VersionVector,
        max_buffer_size: int = 10000,
        stale_threshold: int = 50000,
    ) -> None:
        self._local_vv = local_vv
        self._buffer: list[CausalMessage] = []
        self._max_buffer_size = max_buffer_size
        self._stale_threshold = stale_threshold
        self._delivered_count: int = 0

    @property
    def local_vv(self) -> VersionVector:
        return self._local_vv

    @property
    def buffered_count(self) -> int:
        return len(self._buffer)

    @property
    def delivered_count(self) -> int:
        return self._delivered_count

    def receive(self, msg: CausalMessage) -> list[CRDTOp]:
        """Process an incoming message; return ops ready to apply (causal order)."""
        delivered: list[CRDTOp] = []

        if self._is_deliverable(msg):
            delivered.append(msg.op)
            self._update_vv(msg)
            self._delivered_count += 1
            delivered.extend(self._drain_buffer())
        elif self._is_stale(msg):
            logger.warning(
                "Stale message from %s rejected (threshold %d)",
                msg.sender_id,
                self._stale_threshold,
            )
        else:
            self._buffer.append(msg)
            if len(self._buffer) > self._max_buffer_size:
                logger.warning(
                    "Causal buffer overflow (%d > %d), dropping oldest",
                    len(self._buffer),
                    self._max_buffer_size,
                )
                self._buffer.pop(0)

        return delivered

    def _is_deliverable(self, msg: CausalMessage) -> bool:
        """Deliverable iff local VV dominates the message causal context.

        No special-casing for the sender: under Convention 1 the context
        already excludes the op, so the sender own predecessor count is
        checked identically to every other site.
        """
        return self._local_vv.dominates(msg.causal_context)

    def _is_stale(self, msg: CausalMessage) -> bool:
        """Reject messages whose dependency gap exceeds the threshold."""
        for site_id, remote_count in msg.causal_context._counts.items():
            local_count = self._local_vv.get(site_id)
            if remote_count - local_count > self._stale_threshold:
                return True
        return False

    def _update_vv(self, msg: CausalMessage) -> None:
        """Advance local VV after delivering a message.

        Two steps, both required under Convention 1:
          1. merge() absorbs any foreign-site knowledge in the context
             (defensive; normally a no-op because _is_deliverable already
             guarantees dominance over non-sender sites).
          2. Explicitly advance the SENDER counter to the delivered op
             counter -- the context excludes the op, so merge alone would
             leave the sender one behind and deadlock later ops.
        """
        self._local_vv.merge(msg.causal_context)
        sender = msg.sender_id
        op_counter = msg.op.op_id.counter
        if op_counter > self._local_vv.get(sender):
            self._local_vv.set(sender, op_counter)

    def _drain_buffer(self) -> list[CRDTOp]:
        """Iteratively deliver buffered messages that are now causally ready."""
        delivered: list[CRDTOp] = []
        changed = True

        while changed:
            changed = False
            remaining: list[CausalMessage] = []
            for msg in self._buffer:
                if self._is_deliverable(msg):
                    delivered.append(msg.op)
                    self._update_vv(msg)
                    self._delivered_count += 1
                    changed = True
                else:
                    remaining.append(msg)
            self._buffer = remaining

        return delivered

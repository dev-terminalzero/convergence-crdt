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
import threading

from convergence_crdt.config import SyncConfig
from convergence_crdt.core.identifier import OpId
from convergence_crdt.core.operations import CRDTOp
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.sync.wire_format import CausalMessage

logger = logging.getLogger(__name__)


class CausalDeliveryBuffer:
    """Buffers out-of-order operations and delivers them in causal order.

    Thread-safe: ``receive()`` and the counters are serialized by an
    internal lock.
    """

    def __init__(
        self,
        local_vv: VersionVector,
        max_buffer_size: int | None = None,
        stale_threshold: int | None = None,
        *,
        sync_config: SyncConfig | None = None,
    ) -> None:
        """Create a buffer; explicit sizes win over ``sync_config`` values."""
        cfg = sync_config if sync_config is not None else SyncConfig()
        resolved_max = (
            max_buffer_size if max_buffer_size is not None else cfg.max_causal_buffer_size
        )
        resolved_stale = (
            stale_threshold if stale_threshold is not None else cfg.stale_op_threshold_ops
        )
        for name, value in (
            ("max_buffer_size", resolved_max),
            ("stale_threshold", resolved_stale),
        ):
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"{name} must be an int, got {type(value).__name__}")
            if value <= 0:
                raise ValueError(f"{name} must be > 0, got {value}")
        self._sync_config = SyncConfig(
            max_causal_buffer_size=resolved_max,
            stale_op_threshold_ops=resolved_stale,
            heartbeat_interval_ms=cfg.heartbeat_interval_ms,
        )
        self._lock = threading.RLock()
        self._local_vv = local_vv
        self._buffer: list[CausalMessage] = []
        self._max_buffer_size = resolved_max
        self._stale_threshold = resolved_stale
        self._delivered_count: int = 0
        # Op ids accepted (delivered or buffered) so far. Retries /
        # duplicate network deliveries must not be delivered twice:
        # CmRDT requires exactly-once causal delivery (ADR-002).
        self._seen_op_ids: set[OpId] = set()

    @property
    def local_vv(self) -> VersionVector:
        return self._local_vv

    @property
    def sync_config(self) -> SyncConfig:
        return self._sync_config

    @property
    def max_buffer_size(self) -> int:
        return self._max_buffer_size

    @property
    def stale_threshold(self) -> int:
        return self._stale_threshold

    @property
    def buffered_count(self) -> int:
        with self._lock:
            return len(self._buffer)

    @property
    def delivered_count(self) -> int:
        with self._lock:
            return self._delivered_count

    def receive(self, msg: CausalMessage) -> list[CRDTOp]:
        with self._lock:
            return self._receive_locked(msg)

    def _receive_locked(self, msg: CausalMessage) -> list[CRDTOp]:
        """Process an incoming message; return ops ready to apply (causal order).

        Duplicates (already delivered or already buffered) return [] and
        are never re-delivered. Messages whose ``sender_id`` does not
        match the op's site are rejected, since the sender counter is
        used to advance the local version vector.
        """
        delivered: list[CRDTOp] = []

        if msg.sender_id != msg.op.op_id.site_id:
            logger.warning(
                "Rejecting message: sender_id %s does not match op site %s",
                msg.sender_id,
                msg.op.op_id.site_id,
            )
            return delivered

        if msg.op.op_id in self._seen_op_ids:
            logger.debug("Duplicate message for op %s skipped", msg.op.op_id)
            return delivered
        self._seen_op_ids.add(msg.op.op_id)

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
            # Not retained: a later redelivery may succeed once the
            # local VV has advanced.
            self._seen_op_ids.discard(msg.op.op_id)
        else:
            self._buffer.append(msg)
            if len(self._buffer) > self._max_buffer_size:
                logger.warning(
                    "Causal buffer overflow (%d > %d), dropping oldest",
                    len(self._buffer),
                    self._max_buffer_size,
                )
                dropped = self._buffer.pop(0)
                # Allow redelivery (e.g. resync) of the dropped op.
                self._seen_op_ids.discard(dropped.op.op_id)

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
        for site_id in msg.causal_context.sites():
            remote_count = msg.causal_context.get(site_id)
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

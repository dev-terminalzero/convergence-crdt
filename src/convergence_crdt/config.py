"""
Centralized immutable configuration for the Convergence CRDT engine.

All tunable parameters (buffer sizes, GC thresholds, timeouts)
are encapsulated in frozen dataclasses.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field


def _require_positive_int(value: object, name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, got {type(value).__name__}")
    if value <= 0:
        raise ValueError(f"{name} must be > 0, got {value}")


@dataclass(frozen=True)
class CoreConfig:
    """CRDT algorithm parameters.

    ``gc_interval_ops`` bounds how often the engine attempts an
    automatic GC pass; collection itself additionally requires a
    watermark (see ``RGAEngine.set_gc_watermark``) proving every peer
    has acknowledged both the insert and its delete.
    """

    site_id: uuid.UUID = field(default_factory=uuid.uuid4)
    enable_tombstone_gc: bool = True
    gc_interval_ops: int = 1000  # Local ops between tombstone GC passes

    def __post_init__(self) -> None:
        if not isinstance(self.site_id, uuid.UUID):
            raise TypeError(f"site_id must be a UUID, got {type(self.site_id).__name__}")
        if not isinstance(self.enable_tombstone_gc, bool):
            raise TypeError("enable_tombstone_gc must be a bool")
        _require_positive_int(self.gc_interval_ops, "gc_interval_ops")


@dataclass(frozen=True)
class SyncConfig:
    """
    Causal broadcast and buffer parameters.

    RATIO RATIONALE: stale_op_threshold_ops (50k) is set to 5x the
    max_causal_buffer_size (10k) to allow extended offline partitions
    before permanently discarding unresolvable causal dependencies.
    """

    max_causal_buffer_size: int = 10000
    stale_op_threshold_ops: int = 50000
    heartbeat_interval_ms: int = 500

    def __post_init__(self) -> None:
        _require_positive_int(self.max_causal_buffer_size, "max_causal_buffer_size")
        _require_positive_int(self.stale_op_threshold_ops, "stale_op_threshold_ops")
        _require_positive_int(self.heartbeat_interval_ms, "heartbeat_interval_ms")
        # Note: stale >= max is the *default* ratio rationale (see class
        # docstring), not a hard invariant — explicit per-instance
        # overrides may legitimately choose smaller thresholds.


@dataclass(frozen=True)
class EngineConfig:
    """Top-level aggregate engine configuration."""

    core: CoreConfig = field(default_factory=CoreConfig)
    sync: SyncConfig = field(default_factory=SyncConfig)

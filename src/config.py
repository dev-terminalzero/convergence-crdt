"""
Centralized immutable configuration for the Convergence CRDT engine.

All tunable parameters (buffer sizes, GC thresholds, timeouts)
are encapsulated in frozen dataclasses.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field


@dataclass(frozen=True)
class CoreConfig:
    """CRDT algorithm parameters."""

    site_id: uuid.UUID = field(default_factory=uuid.uuid4)
    enable_tombstone_gc: bool = True
    gc_interval_ops: int = 1000  # Local ops between tombstone GC passes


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


@dataclass(frozen=True)
class EngineConfig:
    """Top-level aggregate engine configuration."""

    core: CoreConfig = field(default_factory=CoreConfig)
    sync: SyncConfig = field(default_factory=SyncConfig)

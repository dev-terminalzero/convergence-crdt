"""Unit tests for Convergence configuration immutability and invariants."""

from __future__ import annotations

import uuid
from dataclasses import FrozenInstanceError

import pytest

from src.config import CoreConfig, EngineConfig, SyncConfig


def test_engine_config_defaults() -> None:
    config = EngineConfig()
    assert isinstance(config.core, CoreConfig)
    assert isinstance(config.sync, SyncConfig)
    assert isinstance(config.core.site_id, uuid.UUID)
    assert config.core.gc_interval_ops > 0
    assert config.sync.max_causal_buffer_size > 0
    assert config.sync.stale_op_threshold_ops >= config.sync.max_causal_buffer_size


def test_engine_config_immutability_nested() -> None:
    config = EngineConfig()
    with pytest.raises(FrozenInstanceError):
        config.core.gc_interval_ops = 500  # type: ignore[misc]


def test_engine_config_immutability_top_level() -> None:
    config = EngineConfig()
    with pytest.raises(FrozenInstanceError):
        config.core = CoreConfig()  # type: ignore[misc]

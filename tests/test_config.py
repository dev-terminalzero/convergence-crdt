"""Unit tests for Convergence configuration immutability and invariants."""

from __future__ import annotations

import uuid
from dataclasses import FrozenInstanceError

import pytest

from convergence_crdt.config import CoreConfig, EngineConfig, SyncConfig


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


@pytest.mark.parametrize(
    "factory",
    [
        lambda: CoreConfig(gc_interval_ops=0),
        lambda: CoreConfig(gc_interval_ops=True),
        lambda: CoreConfig(site_id="not-a-uuid"),  # type: ignore[arg-type]
        lambda: SyncConfig(max_causal_buffer_size=0),
        lambda: SyncConfig(heartbeat_interval_ms=-1),
    ],
)
def test_invalid_config_values_rejected(factory: object) -> None:
    with pytest.raises((TypeError, ValueError)):
        factory()  # type: ignore[operator]


def test_document_uses_config_identity_and_gc_interval() -> None:
    from convergence_crdt.model.document import Document

    site = uuid.UUID(int=42)
    config = EngineConfig(
        core=CoreConfig(site_id=site, gc_interval_ops=2),
        sync=SyncConfig(max_causal_buffer_size=5, stale_op_threshold_ops=50),
    )
    doc = Document(config=config)
    assert doc.site_id == site
    assert doc.config.sync.max_causal_buffer_size == 5

    doc.set_gc_watermark({str(site): 10})
    doc.insert_at(0, "a")
    assert len(doc.serialize()) > 0
    doc.delete_at(0)  # second op triggers the automatic GC pass
    import json

    state = json.loads(doc.serialize())
    assert state["nodes"] == []
    assert doc.get_text() == ""


def test_engine_gc_disabled_by_config() -> None:
    from convergence_crdt.core.identifier import OpId
    from convergence_crdt.core.operations import DeleteOp, InsertOp
    from convergence_crdt.core.rga_engine import RGAEngine

    site = uuid.UUID(int=7)
    engine = RGAEngine(
        config=CoreConfig(site_id=site, enable_tombstone_gc=False, gc_interval_ops=1)
    )
    engine.set_gc_watermark({str(site): 10})
    a = OpId(counter=1, site_id=site)
    engine.apply(InsertOp(op_id=a, char="a", parent_id=None))
    engine.apply(DeleteOp(op_id=OpId(counter=2, site_id=site), target_id=a))
    assert len(engine.nodes) == 1  # tombstone retained: GC disabled

# Conflict-Free Replicated Data Type Engine (`convergence-crdt`)

[![CI Pipeline](https://github.com/dev-terminalzero/convergence-crdt/actions/workflows/ci.yml/badge.svg)](https://github.com/dev-terminalzero/convergence-crdt/actions/workflows/ci.yml)

Local-first CRDTs that converge deterministically across replicas and
network partitions without a central coordinator. The repository contains
two complementary engines:

| Engine | Entry point | Model |
| --- | --- | --- |
| Python (canonical) | `convergence_crdt` package under `src/` | Op-based (CmRDT) RGA collaborative text with causal delivery, offline op log, and optional WebSocket relay |
| JavaScript | `src/crdt.js` | State-based primitives (`VectorClock`, `LWWRegister`, `PNCounter`, `LWWSet`, `SyncPeer`) |

## Quickstart

```bash
# JavaScript engine
node --test test/crdt.test.js

# Python engine
python -m pip install -e ".[dev,net]"
python -m pytest tests/ -q
python -m ruff check src/ tests/
python -m ruff format --check src/ tests/
python -m mypy src/
```

On Windows PowerShell, `./run.ps1 check` runs lint + format + typecheck +
tests, and `./run.ps1 test|lint|format|typecheck|clean` run individual steps.

## Python usage

```python
import uuid

from convergence_crdt.model.document import Document

site_a = uuid.UUID(int=1)
site_b = uuid.UUID(int=2)

doc_a = Document(site_id=site_a)
doc_b = Document(site_id=site_b)

op = doc_a.insert_at(0, "h")
doc_b.apply_remote(op)
op = doc_b.insert_at(1, "i")
doc_a.apply_remote(op)

assert doc_a.get_text() == doc_b.get_text() == "hi"
```

For networked deployments, compose the sync stack: stamp locally created
ops with `OfflineManager` (persisted via `OpLog`, flushed on send, and
replayed on reconnect; recording the same local op twice raises
`ValueError`), deliver remote ops through `CausalDeliveryBuffer` for
causal ordering, and move `CausalMessage` JSON over
`TransportClient`/`RelayServer` (WebSocket).
The relay is a dumb broadcast hub — no auth, ordering, or persistence —
so run it only on trusted networks or behind TLS/auth termination.

Configuration is centralized in `EngineConfig` (`src/convergence_crdt/config.py`):

```python
from convergence_crdt.config import EngineConfig, SyncConfig
from convergence_crdt.model.document import Document
from convergence_crdt.sync.causal_buffer import CausalDeliveryBuffer
from convergence_crdt.sync.version_vector import VersionVector
from convergence_crdt.transport.client import TransportClient

config = EngineConfig(sync=SyncConfig(max_causal_buffer_size=1000, stale_op_threshold_ops=5000))
doc = Document(config=config)                       # identity from config.core.site_id
buffer = CausalDeliveryBuffer(VersionVector(), sync_config=config.sync)
client = TransportClient("ws://localhost:8765", heartbeat_interval_ms=config.sync.heartbeat_interval_ms)
```

Tombstone GC is watermark-gated: automatic passes every
`config.core.gc_interval_ops` applied ops only collect tombstones that every
peer has acknowledged (insert *and* delete), via
`Document.set_gc_watermark(min_vv)` — see `RGAEngine.gc_tombstones`.

`Document.serialize()` writes format v2 (nodes, pending inserts/deletes,
and cursors); `deserialize()` also accepts legacy v1 payloads.

## JavaScript usage

```js
const { SyncPeer } = require('./src/crdt.js');

const peerA = new SyncPeer('peerA');
const peerB = new SyncPeer('peerB');

peerA.addItem('docA', 100);
peerB.addItem('docB', 105);
peerA.syncWith(peerB);
// both peers now read the set {docA, docB} (array order may differ)
```

`SyncPeer` state exchange is validated and deep-copied; while a peer is
disconnected, `syncWith` queues state for `reconnectAndFlush()` instead of
merging across the partition. `SyncPeer` timestamps and counter amounts
must be non-negative integers, and elements must be primitives (string,
finite number, boolean, or null).

## Guarantees & limitations

- **Convergence:** concurrent inserts/deletes converge under arbitrary
  delivery order (buffered out-of-order inserts/deletes, duplicate-safe
  delivery at both the engine and causal layers).
- **Thread safety:** `Document`, `RGAEngine`, `LamportClock`,
  `VersionVector`, `CausalDeliveryBuffer`, `OfflineManager`, and `OpLog`
  serialize public operations with internal locks and may be shared
  across threads. The WebSocket transport is single-event-loop asyncio.
- **Characters:** one Unicode code point per insert (no grapheme-cluster
  handling); positions are validated against the visible length.
- **Cost:** appends are amortized O(1); prepends and middle inserts shift
  the underlying list (C-speed memmove) and scan to locate position, and
  text reconstruction scans the sequence. The causal buffer's seen-op set
  and the engine's applied-op set grow with delivered ops by design
  (duplicate suppression); there is no public pruning API yet, so
  watermark-based dedup pruning remains future work for long-lived
  deployments.

## Architecture decisions

- [ADR-001](docs/adr/001-rga-crdt-algorithm.md) — RGA sequence algorithm
- [ADR-002](docs/adr/002-cmrdt-op-based-design.md) — op-based (CmRDT) design
- [ADR-003](docs/adr/003-causal-context-convention.md) — causal context convention
- [ADR-004](docs/adr/004-out-of-order-insert-buffering.md) — out-of-order insert buffering

## Governance

- Work Breakdown Structure: [docs/WBS.md](docs/WBS.md) (PMBOK/IEEE-style)
- Maintainer: dev-terminalzero (solo project)
- Project lead: IT Project Manager (Earl John Plaza)

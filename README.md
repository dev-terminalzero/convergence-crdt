# Convergence CRDT

An op-based (CmRDT) collaborative text editor built on the Replicated
Growable Array algorithm. Designed for offline-first workflows with causal
delivery guarantees and provable convergence.

## What It Does

Convergence implements a conflict-free replicated data type for plain text
editing. Multiple users can edit the same document concurrently, go offline,
and merge their changes later -- without conflicts, without a central server,
and without data loss.

The core guarantees:

- **Commutativity**: Concurrent operations commute regardless of delivery order.
- **Causal consistency**: Operations are buffered until their causal
  dependencies are met.
- **Idempotency**: Duplicate deliveries are silently absorbed.
- **Convergence**: Any two replicas that have received the same set of
  operations will have identical state.

## Architecture

```
Document (per-site)
  +-- LamportClock          # Logical timestamp generation
  +-- RGAEngine             # Core CRDT state machine
  |     +-- Node list       # Ordered sequence of RGANode
  |     +-- Pending inserts # Out-of-order buffering
  |     +-- Pending deletes # Tombstone deferral
  +-- CausalDeliveryBuffer  # Reorders ops to respect causality
  +-- VersionVector         # Tracks per-site operation counts
  +-- OpLog (SQLite WAL)    # Durable append-only operation log
  +-- OfflineManager        # Connection state + reconnection replay
```

## Quick Start

```bash
git clone <repo-url>
cd convergence-crdt
python -m venv .venv
source .venv/bin/activate  # Linux/macOS
# .venv\Scripts\Activate.ps1  # Windows
pip install -e ".[dev]"
pytest
```

## Development

All quality checks run through a single entry point:

```powershell
.\run.ps1 check    # lint + format + typecheck + test
.\run.ps1 format   # auto-format with ruff
```

The quality gate enforces:

- Ruff linter (all rules)
- Ruff formatter (black-compatible)
- mypy strict mode
- pytest with coverage

## Project Structure

```
src/
  core/
    identifier.py      # OpId, LamportClock
    operations.py      # InsertOp, DeleteOp
    rga_node.py        # RGANode (frozen dataclass)
    rga_engine.py      # RGA state machine
  model/
    document.py        # High-level Document API
  sync/
    version_vector.py  # Version vector for causal tracking
    wire_format.py     # JSON serialization for CausalMessage
    causal_buffer.py   # Causal delivery reordering
    op_log.py          # SQLite-backed persistent log
    offline_manager.py # Offline/online state machine
tests/
  test_config.py       # Configuration tests
  test_crdt_core.py    # RGA commutativity, dedup, tombstone
  test_document.py     # Document API, serialization
  test_fuzz.py         # Randomized convergence proofs
  test_sync.py         # Version vectors, wire format, causal buffer
  test_op_log.py       # Persistence, pruning
  test_offline_manager.py  # Offline/reconnect lifecycle
docs/
  adr/                 # Architecture Decision Records
```

## Test Coverage

66 tests across 7 test modules. Zero runtime dependencies.

| Category | Tests | What It Proves |
|---|---|---|
| CRDT Core | 11 | Commutativity, deduplication, tombstone invariants |
| Document Model | 10 | Position API, cursor tracking, serialization roundtrip |
| Sync Protocol | 16 | Causal ordering, wire format, version vector algebra |
| Persistence | 13 | OpLog durability, crash recovery, ACK-based pruning |
| Offline | 7 | VV advancement, reconnection replay |
| Fuzz | 6 | Randomized convergence (3 sites, 100+ ops, 5 orderings) |
| Config | 3 | Immutability guarantees |

## Design Decisions

See [docs/adr/](docs/adr/) for Architecture Decision Records covering:

- RGA algorithm selection
- Op-based (CmRDT) vs state-based (CvRDT) tradeoffs
- Causal context convention
- Out-of-order insert buffering strategy

## License

MIT

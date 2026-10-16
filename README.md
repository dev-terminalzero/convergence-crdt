# convergence-crdt

Op-based CRDT (RGA) for collaborative text editing. Causal ordering,
out-of-order delivery, fuzz-tested convergence. Zero runtime dependencies.

## Problem

Collaborative text editing requires resolving concurrent edits across
replicas that may be offline, partitioned, or receiving operations in
different orders. The two established approaches are Operational
Transformation (OT) and Conflict-free Replicated Data Types (CRDTs).

OT requires a central server to serialize and transform operations.
This creates a single point of failure and precludes offline editing.

CRDTs eliminate the server requirement by making operations commute
by construction. The cost is metadata overhead and algorithmic
complexity in the merge logic.

This library implements RGA (Replicated Growable Array), an op-based
CRDT (CmRDT) designed for sequence data. It provides the convergence
guarantee: any two replicas that have received the same set of
operations will have identical document state, regardless of the
order in which those operations were delivered.

## Architecture

An edit flows through the system in four stages:

    Local keystroke
      --> RGAEngine.insert(position, char)
        --> generates InsertOp with Lamport timestamp + causal context
          --> applied to local node list immediately
          --> serialized to CausalMessage
            --> delivered to remote sites (transport not included)

    Remote operation arrives
      --> CausalDeliveryBuffer checks causal context
        --> if deliverable: RGAEngine.apply_remote(op)
        --> if not: buffered until dependencies arrive

    Out-of-order inserts
      --> parent node not yet in local state
        --> buffered in _pending_inserts
        --> drained when parent arrives (cascade)

Each site maintains: a Lamport clock for total ordering with
deterministic tiebreak, a version vector for causal tracking, and
an append-only op log (SQLite WAL) for crash recovery.

## Trade-offs and Limitations

These are deliberate, not oversights:

- O(n) insert cost. The RGA sibling traversal and index shift are
  both linear in document size. Acceptable for documents under
  ~10,000 characters. A tree-based index would be needed beyond that.

- Causal buffer eviction drops oldest messages when the buffer
  exceeds 10,000 entries (configurable). A dropped message creates
  a convergence gap that requires a full state sync to repair.
  Sites that fall far behind should re-sync from a snapshot.

- Tombstone GC is opt-in via gc_tombstones(min_vv). Caller provides the minimum version vector across all known peers; tombstones acknowledged by every site are pruned. No background thread, no automatic scheduling.
  never removed. The node list grows monotonically. This is correct
  but means memory usage is proportional to total edits, not current
  document size.

- Transport is optional. A WebSocket relay and client ship in
  src/transport/ under the [net] extra (pip install -e .[net]).
  The core library has zero runtime dependencies.

- No UI or cursor management. No text editor is included. This library
  operates on character-level insert and delete operations.

- State persistence via checkpoint + op log. OpLog.save_checkpoint()
  stores a serialized document snapshot. On startup, load the
  checkpoint and replay only ops created after it.

## Quick Start

    git clone https://github.com/earljohn-spec/convergence-crdt.git
    cd convergence-crdt
    python -m venv .venv
    .\.venv\Scripts\Activate.ps1
    pip install -e ".[dev]"
    pytest

66 tests, zero runtime dependencies. No GPU, no API keys, no network.

## Layout

    src/
      core/           RGA engine, operations, Lamport clock
      model/          Document API
      sync/           Version vectors, causal buffer, op log, wire format
    tests/            66 tests across 7 modules
    docs/adr/         Architecture Decision Records

## Development

    .\run.ps1 format    # ruff format
    .\run.ps1 check     # ruff + mypy + pytest

## License

MIT
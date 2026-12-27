# ADR 002: Op-Based (CmRDT) over State-Based (CvRDT)

## Status

Accepted

## Context

CRDTs come in two families. State-based (CvRDT) replicas exchange full
state and merge via a join-semilattice. Op-based (CmRDT) replicas exchange
individual operations and require a delivery layer that provides reliable
causal broadcast.

## Decision

Use op-based (CmRDT) design. Each user action produces a single InsertOp
or DeleteOp that is broadcast to all replicas. The sync layer (version
vectors, causal delivery buffer, op log) provides the causal broadcast
guarantee that CmRDTs require.

## Consequences

- Bandwidth is proportional to the number of edits, not the document size.
- The operation log provides a natural audit trail and crash recovery path.
- The causal delivery buffer adds complexity but is well-understood and
  thoroughly tested (WBS §1.3.5, §1.4; see `tests/test_fuzz.py`).

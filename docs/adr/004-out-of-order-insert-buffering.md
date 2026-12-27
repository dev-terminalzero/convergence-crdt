# ADR 004: Out-of-Order Insert Buffering

## Status

Accepted

## Context

RGA requires that a node\x27s parent exists in the tree before the node
can be correctly placed. Under arbitrary delivery order (which CmRDTs
permit), an insert may arrive before its parent. The naive fallback of
appending to the end of the tree corrupts the topology and breaks
convergence.

## Decision

Buffer inserts whose parent is not yet present in `_pending_inserts`.
After every successful insert, run a cascade drain loop that applies any
buffered inserts whose parents have since arrived. Repeat until no
progress is made.

## Consequences

- Convergence is preserved under arbitrary delivery order (verified by
  fuzz tests: 3 sites, 50+ ops, 5 shuffled orderings).
- Memory overhead is O(p) where p is the number of out-of-order inserts
  currently buffered. In practice p is small because causal delivery
  handles most ordering.
- The drain loop rescans the pending list after each successful insert;
  parent lookup itself is O(1) via an id->node map, so a drain makes at
  most O(p) rescans (worst-case O(p²) scanning time) and typical drains
  resolve in a single pass. Buffered ops are marked seen at buffer time,
  so redeliveries are duplicates rather than double-applies. Loading a
  serialized document also drains any buffered inserts whose parents are
  present in the loaded nodes.

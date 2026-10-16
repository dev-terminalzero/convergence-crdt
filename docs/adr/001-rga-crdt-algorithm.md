# ADR 001: RGA Algorithm for Sequence CRDT

## Status

Accepted

## Context

Collaborative text editing requires a sequence CRDT that supports arbitrary
insert and delete operations while guaranteeing convergence across replicas.
The two main candidates are RGA (Replicated Growable Array) and LSEQ/Logoot
(identifier-based approaches).

## Decision

Use the canonical RGA algorithm as described by Shapiro et al. Each insert
carries a reference to its parent node (the node it was inserted after).
Concurrent inserts at the same parent are ordered by a deterministic
(counter, site_id) tiebreak. Deletion uses tombstones to preserve the tree
topology that other inserts depend on.

## Consequences

- Insert traversal is O(n) worst case but O(1) amortized for typical edits.
- Tombstones accumulate over time; garbage collection is deferred to a
  future milestone.
- The parent-reference model maps naturally to the position-based Document
  API (insert_at, delete_at).

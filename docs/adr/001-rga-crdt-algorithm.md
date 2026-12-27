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

- Insert traversal scans the skipped subtree (O(range) worst case;
  appends are amortized O(1), while prepends/middle inserts shift the
  underlying list and scan to locate position); node lookup by id is
  O(1) via an internal map.
- Tombstones are collected only when an all-peers minimum version vector
  acknowledges both the insert and its delete, no live or buffered node
  references the tombstone as parent, and automatic passes run every
  `gc_interval_ops` local ops against a caller-supplied watermark
  (`RGAEngine.set_gc_watermark`). Collected ids stay in the applied-op
  set so stale redeliveries cannot resurrect deleted characters.
- The parent-reference model maps naturally to the position-based Document
  API (insert_at, delete_at).

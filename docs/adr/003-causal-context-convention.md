# ADR 003: Causal Context Convention

## Status

Accepted

## Context

When a replica sends an operation, it attaches a causal context (a version
vector snapshot) so the receiver can determine whether all dependencies
have been met. Two conventions exist:

- Convention 1: The context is the sender VV *before* the op was created
  (excludes the op itself).
- Convention 2: The context includes the op.

## Decision

Use Convention 1. The causal context attached to a CausalMessage is the
sender version vector at the moment before the operation was generated.

Deliverability check: `local_vv.dominates(msg.causal_context)`.
VV update after delivery: `merge(context)` then explicit `set(sender, op_counter)`.

## Consequences

- The deliverability predicate is a single dominance check with no
  special-casing for the sender site.
- The VV update requires an explicit sender bump after merge (advance to
  `max(current, op_counter)`), because merge alone leaves the sender
  counter one behind.
- This convention is consistent throughout the codebase (CausalMessage,
  CausalDeliveryBuffer, OfflineManager).

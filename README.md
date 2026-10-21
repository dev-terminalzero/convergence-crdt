# Conflict-Free Replicated Data Type Engine (`convergence-crdt`)

[![CI Pipeline](https://github.com/earljohn-spec/convergence-crdt/actions/workflows/ci.yml/badge.svg)](https://github.com/earljohn-spec/convergence-crdt/actions/workflows/ci.yml)
[![Tests Passing](https://img.shields.io/badge/Node.js-25%20Passing-emerald?style=flat-square)](https://github.com/earljohn-spec/convergence-crdt)
[![Governance](https://img.shields.io/badge/Governance-PMBOK%20%2F%20IEEE%20WBS-blue?style=flat-square)](docs/WBS.md)
[![Institution](https://img.shields.io/badge/Institution-DNSC%20Panabo-amber?style=flat-square)](https://github.com/earljohn-spec)

High-performance, local-first Distributed Systems engine implementing Conflict-free Replicated Data Types (CRDTs) in Node.js. Guarantees deterministic state convergence across peer-to-peer network partitions without centralized coordination.

---

## Implemented Primitives
- `VectorClock` — Logical timestamp tracking with causality comparison and concurrency detection
- `LWWRegister` — Conflict resolution register with wall-clock timestamps and deterministic node ID tie-breaking
- `PNCounter` — Distributed positive-negative counter map with idempotent state merges
- `LWWSet` — Add/Remove element set with tombstone support and cutoff garbage collection
- `SyncPeer` — Peer-to-peer network transport protocol for offline queuing and partition reconciliation

---

## Quickstart & Testing

```bash
node --test test/crdt.test.js

---

## Governance & Institution
- WBS Governance: Formally documented under PMBOK/IEEE standards in docs/WBS.md.
- Institution: Davao Del Norte State College of Panabo (BSIT 3rd Year)
- Role Authority: IT Project Manager (earljohn-spec)
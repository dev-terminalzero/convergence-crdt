# Work Breakdown Structure (WBS)

**Project:** Conflict-free Replicated Data Type Engine (`convergence-crdt`)  
**IT Project Manager:** Earl John Plaza  
**Maintainer:** dev-terminalzero (solo project)  
**Governance Standard:** PMBOK/IEEE-style systems engineering  

---

## 1.0 convergence-crdt

### 1.1 Project Governance & Management (PM: Earl John Plaza)
- **1.1.1 Project Charter & Scope Baseline:** Define eventual consistency goals, peer-to-peer sync protocols, and state merging constraints.
- **1.1.2 RACI Matrix & Governance Rules:** Define PM (Accountable), Systems Architect, and Distributed Systems Lead responsibilities.
- **1.1.3 Work Breakdown Structure (WBS):** Formally decompose CRDT primitives, vector clock causality, and testing scope.
- **1.1.4 Quality Gate & Release Governance:** Enforce 100% deterministic state convergence across all concurrent network partitions.

### 1.2 Distributed Systems Architecture (Systems Architect)
- **1.2.1 State-Based CRDT Design (JavaScript):** Specify LWW-Element-Set (Last-Write-Wins) and PN-Counter state models in `src/crdt.js`.
- **1.2.2 Op-Based CRDT Design (Python):** Specify the RGA sequence engine, causal delivery buffer, version vectors, offline op log, and WebSocket relay in the `convergence_crdt` package (see ADR-001–004).
- **1.2.3 Causality & Vector Clock Specification:** Design vector clock / version-vector increment, comparison, and concurrency detection rules, including the causal-context convention (ADR-003).
- **1.2.4 Deterministic Convergence Contract:** Ensure algebraic properties (Commutativity, Associativity, Idempotency) across state merges and exactly-once causal delivery under arbitrary delivery order.

### 1.3 Node.js & Python Engines and Synchronization Protocol (Distributed Systems Lead)
- **1.3.1 Vector Clock Engine:** Implement logical timestamp tracking across distributed node IDs.
- **1.3.2 LWW-Register & PN-Counter Implementations:** Build conflict resolution registers with timestamp tie-breakers.
- **1.3.3 LWW-Element-Set & Tombstone GC:** Implement element addition, deletion tombstones, and acknowledgement-gated garbage collection.
- **1.3.4 Python RGA Engine & Document API:** Implement position-based insert/delete, cursor tracking, buffered out-of-order delivery, and JSON state serialization (format v2, with legacy v1 loadable).
- **1.3.5 Sync & Transport:** Implement causal delivery, the persistent offline op log with replay, wire-format validation, and the WebSocket relay/client with protocol-level heartbeats.

### 1.4 Quality Assurance & State Convergence Testing (SRE / QA Lead)
- **1.4.1 Algebraic Verification Tests:** Verify idempotency, commutativity, and associativity of state merges.
- **1.4.2 Concurrent Multi-Node Conflict Tests:** Validate deterministic convergence under out-of-order delta delivery.
- **1.4.3 Tombstone & Memory Management Tests:** Ensure deleted elements are purged without state corruption.
- **1.4.4 Robustness & Concurrency Tests:** Validate malformed-input rejection at every parse boundary and thread safety of shared engine/document/log instances.

### 1.5 Packaging & Release Governance
- **1.5.1 Python Packaging:** Ship the `convergence_crdt` package from the `src/` layout (wheel-verified at packaging time; CI installs editable but does not build a wheel).
- **1.5.2 CI Quality Gate:** Run the Node suite and the Python suite (pytest, ruff check/format, strict mypy) on pushes to `main` and pull requests targeting `main`.
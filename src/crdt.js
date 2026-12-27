/**
 * Convergence CRDT Core Engine with Peer-to-Peer Network Sync Protocol
 */

function isPlainObject(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function assertCountMap(value, name) {
    if (!isPlainObject(value)) {
        throw new TypeError(`SyncPeer state field "${name}" must be an object`);
    }
    for (const [key, count] of Object.entries(value)) {
        if (typeof count !== 'number' || !Number.isFinite(count) || count < 0) {
            throw new TypeError(`SyncPeer state field "${name}.${key}" must be a finite number >= 0`);
        }
    }
}

function assertEntryList(value, name) {
    if (!Array.isArray(value)) {
        throw new TypeError(`SyncPeer state field "${name}" must be an array of [element, timestamp] pairs`);
    }
    for (const entry of value) {
        if (!Array.isArray(entry) || entry.length !== 2) {
            throw new TypeError(`SyncPeer state field "${name}" entries must be [element, timestamp] pairs`);
        }
        const ts = entry[1];
        if (typeof ts !== 'number' || !Number.isFinite(ts) || ts < 0) {
            throw new TypeError(`SyncPeer state field "${name}" timestamps must be finite numbers >= 0`);
        }
    }
}

// Validate a sync state in full and return a deep-copied, normalized
// version. Validation happens before any mutation so a malformed state
// can never partially merge.
function validateSyncState(state) {
    if (!isPlainObject(state)) {
        throw new TypeError('SyncPeer state must be an object');
    }
    for (const field of ['clock', 'lwwAddSet', 'lwwRemoveSet', 'pCounter', 'nCounter']) {
        if (!(field in state)) {
            throw new TypeError(`SyncPeer state is missing field "${field}"`);
        }
    }
    assertCountMap(state.clock, 'clock');
    assertCountMap(state.pCounter, 'pCounter');
    assertCountMap(state.nCounter, 'nCounter');
    assertEntryList(state.lwwAddSet, 'lwwAddSet');
    assertEntryList(state.lwwRemoveSet, 'lwwRemoveSet');
    return {
        nodeId: state.nodeId,
        clock: { ...state.clock },
        lwwAddSet: state.lwwAddSet.map(([el, ts]) => [el, ts]),
        lwwRemoveSet: state.lwwRemoveSet.map(([el, ts]) => [el, ts]),
        pCounter: { ...state.pCounter },
        nCounter: { ...state.nCounter }
    };
}

class VectorClock {
    constructor(clockMap = {}) {
        this.clock = { ...clockMap };
    }

    increment(nodeId) {
        this.clock[nodeId] = (this.clock[nodeId] || 0) + 1;
        return this;
    }

    merge(otherClock) {
        const merged = { ...this.clock };
        for (const [node, time] of Object.entries(otherClock.clock || {})) {
            merged[node] = Math.max(merged[node] || 0, time);
        }
        this.clock = merged;
        return this;
    }

    isConcurrent(otherClock) {
        let greater = false;
        let lesser = false;

        const allNodes = new Set([...Object.keys(this.clock), ...Object.keys(otherClock.clock || {})]);
        for (const node of allNodes) {
            const v1 = this.clock[node] || 0;
            const v2 = otherClock.clock[node] || 0;
            if (v1 > v2) greater = true;
            if (v1 < v2) lesser = true;
        }

        return greater && lesser;
    }
}

class LWWRegister {
    constructor(value = null, timestamp = 0, nodeId = '') {
        this.value = value;
        this.timestamp = timestamp;
        this.nodeId = nodeId;
    }

    set(value, timestamp, nodeId) {
        if (timestamp > this.timestamp || (timestamp === this.timestamp && nodeId > this.nodeId)) {
            this.value = value;
            this.timestamp = timestamp;
            this.nodeId = nodeId;
        }
    }

    merge(other) {
        if (other.timestamp > this.timestamp || (other.timestamp === this.timestamp && other.nodeId > this.nodeId)) {
            this.value = other.value;
            this.timestamp = other.timestamp;
            this.nodeId = other.nodeId;
        }
        return this;
    }
}

class PNCounter {
    constructor() {
        this.p = {};
        this.n = {};
    }

    increment(nodeId, amount = 1) {
        this.p[nodeId] = (this.p[nodeId] || 0) + amount;
    }

    decrement(nodeId, amount = 1) {
        this.n[nodeId] = (this.n[nodeId] || 0) + amount;
    }

    value() {
        const sumP = Object.values(this.p).reduce((a, b) => a + b, 0);
        const sumN = Object.values(this.n).reduce((a, b) => a + b, 0);
        return sumP - sumN;
    }

    merge(other) {
        for (const [node, val] of Object.entries(other.p || {})) {
            this.p[node] = Math.max(this.p[node] || 0, val);
        }
        for (const [node, val] of Object.entries(other.n || {})) {
            this.n[node] = Math.max(this.n[node] || 0, val);
        }
        return this;
    }
}

class LWWSet {
    constructor() {
        this.addSet = new Map();
        this.removeSet = new Map();
    }

    add(element, timestamp) {
        const existing = this.addSet.get(element) || 0;
        this.addSet.set(element, Math.max(existing, timestamp));
    }

    remove(element, timestamp) {
        const existing = this.removeSet.get(element) || 0;
        this.removeSet.set(element, Math.max(existing, timestamp));
    }

    read() {
        const result = new Set();
        for (const [element, addTs] of this.addSet.entries()) {
            const removeTs = this.removeSet.get(element) || 0;
            if (addTs >= removeTs) {
                result.add(element);
            }
        }
        return Array.from(result);
    }

    merge(other) {
        for (const [element, ts] of other.addSet.entries()) {
            this.add(element, ts);
        }
        for (const [element, ts] of other.removeSet.entries()) {
            this.remove(element, ts);
        }
        return this;
    }

    garbageCollectTombstones(cutoffTimestamp) {
        // Only drop the (now unreachable) add entry. The remove
        // tombstone MUST be retained: if a stale replica later merges
        // its old add back in, read() compares against this timestamp
        // and the element stays deleted instead of resurrecting.
        // Callers must only pass a cutoff every peer has acknowledged.
        for (const [element, removeTs] of this.removeSet.entries()) {
            const addTs = this.addSet.get(element) || 0;
            if (removeTs > addTs && removeTs < cutoffTimestamp) {
                this.addSet.delete(element);
            }
        }
    }
}

class SyncPeer {
    constructor(nodeId) {
        this.nodeId = nodeId;
        this.clock = new VectorClock();
        this.lwwSet = new LWWSet();
        this.pnCounter = new PNCounter();
        this.connected = true;
        this.inbox = [];
    }

    addItem(element, timestamp) {
        this.clock.increment(this.nodeId);
        this.lwwSet.add(element, timestamp);
    }

    removeItem(element, timestamp) {
        this.clock.increment(this.nodeId);
        this.lwwSet.remove(element, timestamp);
    }

    incrementCounter(amount = 1) {
        this.clock.increment(this.nodeId);
        this.pnCounter.increment(this.nodeId, amount);
    }

    getSyncState() {
        // Deep copy: callers must never alias (and mutate) live peer state.
        return {
            nodeId: this.nodeId,
            clock: { ...this.clock.clock },
            lwwAddSet: Array.from(this.lwwSet.addSet.entries(), ([el, ts]) => [el, ts]),
            lwwRemoveSet: Array.from(this.lwwSet.removeSet.entries(), ([el, ts]) => [el, ts]),
            pCounter: { ...this.pnCounter.p },
            nCounter: { ...this.pnCounter.n }
        };
    }

    receiveState(state) {
        // Validate (and detach from caller-owned objects) before
        // queueing or merging, so malformed states are rejected with
        // TypeError and never enter the inbox or partially apply.
        const clean = validateSyncState(state);
        if (!this.connected) {
            this.inbox.push(clean);
            return false;
        }
        this.mergeState(clean);
        return true;
    }

    mergeState(state) {
        const clean = validateSyncState(state);
        this.clock.merge(new VectorClock(clean.clock));
        for (const [element, ts] of clean.lwwAddSet) {
            this.lwwSet.add(element, ts);
        }
        for (const [element, ts] of clean.lwwRemoveSet) {
            this.lwwSet.remove(element, ts);
        }
        const otherPNC = new PNCounter();
        otherPNC.p = { ...clean.pCounter };
        otherPNC.n = { ...clean.nCounter };
        this.pnCounter.merge(otherPNC);
    }

    reconnectAndFlush() {
        this.connected = true;
        while (this.inbox.length > 0) {
            // Shift only after a successful merge: a state that fails
            // validation stays queued instead of being silently dropped.
            const pendingState = this.inbox[0];
            this.mergeState(pendingState);
            this.inbox.shift();
        }
    }

    syncWith(otherPeer) {
        if (otherPeer === this) return;
        const stateA = this.getSyncState();
        const stateB = otherPeer.getSyncState();
        if (!this.connected || !otherPeer.connected) {
            // Partition: neither side merges. The disconnected side
            // queues the other's (a)sync state for reconnectAndFlush();
            // a later syncWith() after reconnect reconciles both ways.
            if (!this.connected) this.receiveState(stateB);
            if (!otherPeer.connected) otherPeer.receiveState(stateA);
            return;
        }
        this.receiveState(stateB);
        otherPeer.receiveState(stateA);
    }
}

module.exports = {
    VectorClock,
    LWWRegister,
    PNCounter,
    LWWSet,
    SyncPeer
};
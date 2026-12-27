/**
 * Convergence CRDT Core Engine with Peer-to-Peer Network Sync Protocol
 */

function isPlainObject(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function assertNonNegativeInteger(value, name) {
    if (typeof value !== 'number' || !Number.isInteger(value) || value < 0) {
        throw new TypeError(`${name} must be a non-negative integer`);
    }
}

function assertNodeId(value, name = 'nodeId') {
    if (typeof value !== 'string' || value.length === 0) {
        throw new TypeError(`${name} must be a non-empty string`);
    }
}

function assertPrimitiveElement(value, name = 'element') {
    // SyncPeer elements travel in sync state (often via JSON), so they
    // must be immutable primitives: copying the entry arrays is then a
    // true deep copy and no caller-held object can alias peer state.
    if (value === null) return;
    const type = typeof value;
    if (type === 'string' || type === 'boolean') return;
    if (type === 'number' && Number.isFinite(value)) return;
    throw new TypeError(`${name} must be a string, finite number, boolean, or null`);
}

function copyCountMap(map) {
    // Spread defines own properties (including "__proto__") instead of
    // invoking setters, and keeps the result a plain object.
    return { ...map };
}

function getCount(map, key) {
    // Own-property read: inherited members like "toString" must not be
    // mistaken for a count.
    return Object.prototype.hasOwnProperty.call(map, key) ? map[key] : 0;
}

function setCount(map, key, value) {
    // Plain assignment to "__proto__" would hit the Object.prototype
    // setter (silently ignoring numbers); define an own entry instead.
    if (key === '__proto__') {
        Object.defineProperty(map, key, {
            value,
            writable: true,
            enumerable: true,
            configurable: true,
        });
    } else {
        map[key] = value;
    }
}

function assertCountMap(value, name) {
    if (!isPlainObject(value)) {
        throw new TypeError(`SyncPeer state field "${name}" must be an object`);
    }
    for (const [key, count] of Object.entries(value)) {
        assertNonNegativeInteger(count, `SyncPeer state field "${name}.${key}"`);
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
        const [element, ts] = entry;
        assertPrimitiveElement(element, `SyncPeer state field "${name}" element`);
        assertNonNegativeInteger(ts, `SyncPeer state field "${name}" timestamps`);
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
        assertCountMap(clockMap, 'clock');
        this.clock = copyCountMap(clockMap);
    }

    increment(nodeId) {
        assertNodeId(nodeId);
        setCount(this.clock, nodeId, getCount(this.clock, nodeId) + 1);
        return this;
    }

    merge(otherClock) {
        if (otherClock === null || typeof otherClock !== 'object') {
            throw new TypeError('otherClock must be a VectorClock-like object');
        }
        const otherCounts = otherClock.clock || {};
        assertCountMap(otherCounts, 'clock');
        const merged = copyCountMap(this.clock);
        for (const [node, time] of Object.entries(otherCounts)) {
            setCount(merged, node, Math.max(getCount(merged, node), time));
        }
        this.clock = merged;
        return this;
    }

    isConcurrent(otherClock) {
        if (otherClock === null || typeof otherClock !== 'object') {
            throw new TypeError('otherClock must be a VectorClock-like object');
        }
        const otherCounts = otherClock.clock || {};
        assertCountMap(otherCounts, 'clock');

        let greater = false;
        let lesser = false;

        const allNodes = new Set([...Object.keys(this.clock), ...Object.keys(otherCounts)]);
        for (const node of allNodes) {
            const v1 = getCount(this.clock, node);
            const v2 = getCount(otherCounts, node);
            if (v1 > v2) greater = true;
            if (v1 < v2) lesser = true;
        }

        return greater && lesser;
    }
}

class LWWRegister {
    constructor(value = null, timestamp = 0, nodeId = '') {
        assertNonNegativeInteger(timestamp, 'timestamp');
        if (typeof nodeId !== 'string') {
            throw new TypeError('nodeId must be a string');
        }
        this.value = value;
        this.timestamp = timestamp;
        this.nodeId = nodeId;
    }

    set(value, timestamp, nodeId) {
        assertNonNegativeInteger(timestamp, 'timestamp');
        if (typeof nodeId !== 'string') {
            throw new TypeError('nodeId must be a string');
        }
        if (timestamp > this.timestamp || (timestamp === this.timestamp && nodeId > this.nodeId)) {
            this.value = value;
            this.timestamp = timestamp;
            this.nodeId = nodeId;
        }
    }

    merge(other) {
        if (other === null || typeof other !== 'object') {
            throw new TypeError('other must be an LWWRegister-like object');
        }
        assertNonNegativeInteger(other.timestamp, 'timestamp');
        if (typeof other.nodeId !== 'string') {
            throw new TypeError('nodeId must be a string');
        }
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
        assertNodeId(nodeId);
        assertNonNegativeInteger(amount, 'amount');
        setCount(this.p, nodeId, getCount(this.p, nodeId) + amount);
    }

    decrement(nodeId, amount = 1) {
        assertNodeId(nodeId);
        assertNonNegativeInteger(amount, 'amount');
        setCount(this.n, nodeId, getCount(this.n, nodeId) + amount);
    }

    value() {
        const sumP = Object.values(this.p).reduce((a, b) => a + b, 0);
        const sumN = Object.values(this.n).reduce((a, b) => a + b, 0);
        return sumP - sumN;
    }

    merge(other) {
        if (other === null || typeof other !== 'object') {
            throw new TypeError('other must be a PNCounter-like object');
        }
        const otherP = other.p || {};
        const otherN = other.n || {};
        assertCountMap(otherP, 'pCounter');
        assertCountMap(otherN, 'nCounter');
        for (const [node, val] of Object.entries(otherP)) {
            setCount(this.p, node, Math.max(getCount(this.p, node), val));
        }
        for (const [node, val] of Object.entries(otherN)) {
            setCount(this.n, node, Math.max(getCount(this.n, node), val));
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
        assertNonNegativeInteger(timestamp, 'timestamp');
        const existing = this.addSet.get(element) || 0;
        this.addSet.set(element, Math.max(existing, timestamp));
    }

    remove(element, timestamp) {
        assertNonNegativeInteger(timestamp, 'timestamp');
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
        if (!other || !(other.addSet instanceof Map) || !(other.removeSet instanceof Map)) {
            throw new TypeError('other must be an LWWSet');
        }
        // Validate every timestamp before mutating, so a corrupt entry
        // cannot leave a half-merged set behind.
        for (const [, ts] of other.addSet.entries()) {
            assertNonNegativeInteger(ts, 'timestamp');
        }
        for (const [, ts] of other.removeSet.entries()) {
            assertNonNegativeInteger(ts, 'timestamp');
        }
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
        assertNodeId(nodeId);
        this.nodeId = nodeId;
        this.clock = new VectorClock();
        this.lwwSet = new LWWSet();
        this.pnCounter = new PNCounter();
        this.connected = true;
        this.inbox = [];
    }

    addItem(element, timestamp) {
        assertPrimitiveElement(element);
        assertNonNegativeInteger(timestamp, 'timestamp');
        this.clock.increment(this.nodeId);
        this.lwwSet.add(element, timestamp);
    }

    removeItem(element, timestamp) {
        assertPrimitiveElement(element);
        assertNonNegativeInteger(timestamp, 'timestamp');
        this.clock.increment(this.nodeId);
        this.lwwSet.remove(element, timestamp);
    }

    incrementCounter(amount = 1) {
        assertNonNegativeInteger(amount, 'amount');
        this.clock.increment(this.nodeId);
        this.pnCounter.increment(this.nodeId, amount);
    }

    getSyncState() {
        // Deep copy: callers must never alias (and mutate) live peer
        // state. Maps and entry arrays are rebuilt; elements are
        // immutable primitives by contract, so copying entries suffices.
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
        otherPNC.p = copyCountMap(clean.pCounter);
        otherPNC.n = copyCountMap(clean.nCounter);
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
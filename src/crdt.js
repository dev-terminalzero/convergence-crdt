/**
 * Convergence CRDT Core Engine
 * Implements Vector Clocks, LWW-Registers, PN-Counters, and LWW-Element-Sets.
 */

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
        for (const [node, time] of Object.entries(otherClock.clock)) {
            merged[node] = Math.max(merged[node] || 0, time);
        }
        this.clock = merged;
        return this;
    }

    isConcurrent(otherClock) {
        let greater = false;
        let lesser = false;

        const allNodes = new Set([...Object.keys(this.clock), ...Object.keys(otherClock.clock)]);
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
        this.p = {}; // Increment counter map
        this.n = {}; // Decrement counter map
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
        for (const [node, val] of Object.entries(other.p)) {
            this.p[node] = Math.max(this.p[node] || 0, val);
        }
        for (const [node, val] of Object.entries(other.n)) {
            this.n[node] = Math.max(this.n[node] || 0, val);
        }
        return this;
    }
}

class LWWSet {
    constructor() {
        this.addSet = new Map();    // element -> timestamp
        this.removeSet = new Map(); // element -> timestamp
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
        for (const [element, removeTs] of this.removeSet.entries()) {
            const addTs = this.addSet.get(element) || 0;
            if (removeTs > addTs && removeTs < cutoffTimestamp) {
                this.addSet.delete(element);
                this.removeSet.delete(element);
            }
        }
    }
}

module.exports = {
    VectorClock,
    LWWRegister,
    PNCounter,
    LWWSet
};
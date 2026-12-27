const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');

const { VectorClock, LWWRegister, PNCounter, LWWSet, SyncPeer } = require('../src/crdt.js');

test('VectorClock - Initialization', () => {
    const vc = new VectorClock();
    assert.deepStrictEqual(vc.clock, {});
});

test('VectorClock - Increment Node Clock', () => {
    const vc = new VectorClock();
    vc.increment('nodeA');
    vc.increment('nodeA');
    assert.strictEqual(vc.clock.nodeA, 2);
});

test('VectorClock - Merge Two Clocks', () => {
    const vc1 = new VectorClock({ nodeA: 2, nodeB: 1 });
    const vc2 = new VectorClock({ nodeA: 1, nodeB: 3, nodeC: 4 });
    vc1.merge(vc2);
    assert.deepStrictEqual(vc1.clock, { nodeA: 2, nodeB: 3, nodeC: 4 });
});

test('VectorClock - Concurrency Detection', () => {
    const vc1 = new VectorClock({ nodeA: 2, nodeB: 1 });
    const vc2 = new VectorClock({ nodeA: 1, nodeB: 2 });
    assert.strictEqual(vc1.isConcurrent(vc2), true);
});

test('LWWRegister - Initial State', () => {
    const reg = new LWWRegister('init', 100, 'nodeA');
    assert.strictEqual(reg.value, 'init');
    assert.strictEqual(reg.timestamp, 100);
});

test('LWWRegister - Update with Higher Timestamp', () => {
    const reg = new LWWRegister('v1', 100, 'nodeA');
    reg.set('v2', 200, 'nodeB');
    assert.strictEqual(reg.value, 'v2');
});

test('LWWRegister - Ignore Stale Timestamp Update', () => {
    const reg = new LWWRegister('v2', 200, 'nodeB');
    reg.set('v1', 100, 'nodeA');
    assert.strictEqual(reg.value, 'v2');
});

test('LWWRegister - Tie-breaker using Node ID', () => {
    const reg = new LWWRegister('v1', 100, 'nodeA');
    reg.set('v2', 100, 'nodeB');
    assert.strictEqual(reg.value, 'v2');
});

test('PNCounter - Increment and Value Calculation', () => {
    const pnc = new PNCounter();
    pnc.increment('nodeA', 5);
    pnc.increment('nodeB', 3);
    assert.strictEqual(pnc.value(), 8);
});

test('PNCounter - Decrement and Net Value', () => {
    const pnc = new PNCounter();
    pnc.increment('nodeA', 10);
    pnc.decrement('nodeA', 3);
    pnc.decrement('nodeB', 2);
    assert.strictEqual(pnc.value(), 5);
});

test('PNCounter - Merge Idempotency', () => {
    const pnc1 = new PNCounter();
    pnc1.increment('nodeA', 5);

    const pnc2 = new PNCounter();
    pnc2.increment('nodeA', 5);

    pnc1.merge(pnc2);
    assert.strictEqual(pnc1.value(), 5);
});

test('PNCounter - Merge Commutativity', () => {
    const pnc1 = new PNCounter();
    pnc1.increment('nodeA', 5);

    const pnc2 = new PNCounter();
    pnc2.increment('nodeB', 8);

    const merged1 = new PNCounter().merge(pnc1).merge(pnc2);
    const merged2 = new PNCounter().merge(pnc2).merge(pnc1);

    assert.strictEqual(merged1.value(), merged2.value());
});

test('LWWSet - Add Element', () => {
    const set = new LWWSet();
    set.add('item1', 100);
    assert.deepStrictEqual(set.read(), ['item1']);
});

test('LWWSet - Remove Element with Higher Timestamp', () => {
    const set = new LWWSet();
    set.add('item1', 100);
    set.remove('item1', 105);
    assert.deepStrictEqual(set.read(), []);
});

test('LWWSet - Add Wins on Equal Timestamp', () => {
    const set = new LWWSet();
    set.add('item1', 100);
    set.remove('item1', 100);
    assert.deepStrictEqual(set.read(), ['item1']);
});

test('LWWSet - Merge Two Replicas Deterministically', () => {
    const replicaA = new LWWSet();
    replicaA.add('doc1', 100);
    replicaA.add('doc2', 110);

    const replicaB = new LWWSet();
    replicaB.remove('doc1', 120);
    replicaB.add('doc3', 130);

    replicaA.merge(replicaB);
    const result = replicaA.read().sort();
    assert.deepStrictEqual(result, ['doc2', 'doc3']);
});

test('LWWSet - Merge Associativity Property', () => {
    const r1 = new LWWSet(); r1.add('a', 10);
    const r2 = new LWWSet(); r2.add('b', 20);
    const r3 = new LWWSet(); r3.remove('a', 30);

    const left = new LWWSet().merge(r1).merge(r2).merge(r3);
    const right = new LWWSet().merge(r1).merge(new LWWSet().merge(r2).merge(r3));

    assert.deepStrictEqual(left.read().sort(), right.read().sort());
});

test('LWWSet - Garbage Collection of Deleted Tombstones', () => {
    const set = new LWWSet();
    set.add('item1', 100);
    set.remove('item1', 150);
    set.garbageCollectTombstones(200);

    // The add entry is collected; the remove tombstone is retained as a
    // resurrection guard against stale replicas merging the old add back.
    assert.strictEqual(set.addSet.has('item1'), false);
    assert.strictEqual(set.removeSet.has('item1'), true);
    assert.deepStrictEqual(set.read(), []);

    const stale = new LWWSet();
    stale.add('item1', 100);
    set.merge(stale);
    assert.deepStrictEqual(set.read(), []); // must not resurrect

    set.add('item1', 300); // a genuinely newer add still wins
    assert.deepStrictEqual(set.read(), ['item1']);
});

test('PM Governance - WBS Document Verification', () => {
    const wbsPath = path.join(__dirname, '../docs/WBS.md');
    assert.strictEqual(fs.existsSync(wbsPath), true);
    const content = fs.readFileSync(wbsPath, 'utf8');
    assert.ok(content.includes('Work Breakdown Structure'));
    assert.ok(content.includes('convergence-crdt'));
});

test('Module Interface Contract Verification', () => {
    const crdtModule = require('../src/crdt.js');
    assert.ok(crdtModule.VectorClock);
    assert.ok(crdtModule.LWWRegister);
    assert.ok(crdtModule.PNCounter);
    assert.ok(crdtModule.LWWSet);
    assert.ok(crdtModule.SyncPeer);
});

test('SyncPeer - Initialization & Local State', () => {
    const peer = new SyncPeer('peerA');
    peer.addItem('doc1', 100);
    peer.incrementCounter(5);
    assert.strictEqual(peer.nodeId, 'peerA');
    assert.deepStrictEqual(peer.lwwSet.read(), ['doc1']);
    assert.strictEqual(peer.pnCounter.value(), 5);
});

test('SyncPeer - Bi-directional Peer Synchronization', () => {
    const peerA = new SyncPeer('peerA');
    const peerB = new SyncPeer('peerB');

    peerA.addItem('docA', 100);
    peerB.addItem('docB', 105);

    peerA.syncWith(peerB);

    assert.deepStrictEqual(peerA.lwwSet.read().sort(), ['docA', 'docB']);
    assert.deepStrictEqual(peerB.lwwSet.read().sort(), ['docA', 'docB']);
});

test('SyncPeer - Network Partition Simulation & Inbox Queuing', () => {
    const peerA = new SyncPeer('peerA');
    const peerB = new SyncPeer('peerB');

    peerB.connected = false; // Simulate offline network partition
    peerA.addItem('docA', 100);

    peerA.syncWith(peerB);

    assert.strictEqual(peerB.lwwSet.read().length, 0); // Peer B still offline
    assert.strictEqual(peerB.inbox.length, 1);          // Message queued

    peerB.reconnectAndFlush();                          // Reconnect and reconcile
    assert.deepStrictEqual(peerB.lwwSet.read(), ['docA']);
});

test('SyncPeer - Multi-Peer Cluster Convergence', () => {
    const peerA = new SyncPeer('peerA');
    const peerB = new SyncPeer('peerB');
    const peerC = new SyncPeer('peerC');

    peerA.addItem('task1', 100);
    peerB.addItem('task2', 110);
    peerC.removeItem('task1', 120);

    peerA.syncWith(peerB);
    peerB.syncWith(peerC);
    peerC.syncWith(peerA);

    const stateA = peerA.lwwSet.read().sort();
    const stateB = peerB.lwwSet.read().sort();
    const stateC = peerC.lwwSet.read().sort();

    assert.deepStrictEqual(stateA, ['task2']);
    assert.deepStrictEqual(stateB, ['task2']);
    assert.deepStrictEqual(stateC, ['task2']);
});

test('SyncPeer - Vector Clock Causality Sync Tracking', () => {
    const peerA = new SyncPeer('peerA');
    const peerB = new SyncPeer('peerB');

    peerA.incrementCounter(3);
    peerB.incrementCounter(2);

    peerA.syncWith(peerB);

    assert.strictEqual(peerA.clock.clock.peerA, 1);
    assert.strictEqual(peerA.clock.clock.peerB, 1);
    assert.strictEqual(peerA.pnCounter.value(), 5);
});

test('SyncPeer - getSyncState returns a deep copy', () => {
    const peer = new SyncPeer('peerA');
    peer.addItem('doc1', 100);
    peer.incrementCounter(2);

    const state = peer.getSyncState();
    state.clock.peerA = 999;
    state.pCounter.peerA = 999;
    state.lwwAddSet.push(['evil', 1]);

    assert.strictEqual(peer.clock.clock.peerA, 2);
    assert.strictEqual(peer.pnCounter.value(), 2);
    assert.deepStrictEqual(peer.lwwSet.read(), ['doc1']);
});

test('SyncPeer - mergeState rejects malformed state without partial merge', () => {
    const peer = new SyncPeer('peerA');
    peer.addItem('doc1', 100);

    const badStates = [
        null,
        {},
        { clock: { peerB: 5 } }, // missing fields
        { clock: { peerB: -1 }, lwwAddSet: [], lwwRemoveSet: [], pCounter: {}, nCounter: {} },
        { clock: { peerB: 5 }, lwwAddSet: [['evil', 'soon']], lwwRemoveSet: [], pCounter: {}, nCounter: {} },
        { clock: { peerB: 5 }, lwwAddSet: [], lwwRemoveSet: [], pCounter: { peerB: -3 }, nCounter: {} }
    ];
    for (const bad of badStates) {
        assert.throws(() => peer.mergeState(bad), TypeError);
    }

    // Nothing from the invalid states leaked in (not even the clock).
    assert.strictEqual(peer.clock.clock.peerB, undefined);
    assert.deepStrictEqual(peer.lwwSet.read(), ['doc1']);
    assert.strictEqual(peer.pnCounter.value(), 0);
});

test('SyncPeer - syncWith is symmetric during a partition', () => {
    const peerA = new SyncPeer('peerA');
    const peerB = new SyncPeer('peerB');
    peerB.connected = false;

    peerA.addItem('onlyA', 100);
    peerB.addItem('onlyB', 110);

    peerA.syncWith(peerB);

    // Neither side merges across the partition; B queues A's state.
    assert.deepStrictEqual(peerA.lwwSet.read(), ['onlyA']);
    assert.deepStrictEqual(peerB.lwwSet.read(), ['onlyB']);
    assert.strictEqual(peerB.inbox.length, 1);

    peerB.reconnectAndFlush();
    assert.deepStrictEqual(peerB.lwwSet.read().sort(), ['onlyA', 'onlyB']);

    peerA.syncWith(peerB);
    assert.deepStrictEqual(peerA.lwwSet.read().sort(), ['onlyA', 'onlyB']);
});

test('Batch C - SyncPeer rejects NaN/fractional amounts and timestamps without poisoning state', () => {
    const peer = new SyncPeer('peerA');

    assert.throws(() => peer.incrementCounter(NaN), TypeError);
    assert.throws(() => peer.incrementCounter(1.5), TypeError);
    assert.throws(() => peer.incrementCounter(-1), TypeError);
    assert.throws(() => peer.addItem('doc1', NaN), TypeError);
    assert.throws(() => peer.addItem('doc1', 1.5), TypeError);
    assert.throws(() => peer.addItem({ id: 1 }, 100), TypeError);

    // Rejected calls must not partially apply (not even the clock tick).
    assert.strictEqual(peer.pnCounter.value(), 0);
    assert.strictEqual(peer.clock.clock.peerA, undefined);
    assert.deepStrictEqual(peer.lwwSet.read(), []);

    peer.incrementCounter(2);
    assert.strictEqual(peer.pnCounter.value(), 2);
});

test('Batch C - mergeState rejects fractional counts and non-primitive elements', () => {
    const peer = new SyncPeer('peerA');
    const base = { nodeId: 'peerB', clock: {}, lwwAddSet: [], lwwRemoveSet: [], pCounter: {}, nCounter: {} };

    assert.throws(() => peer.mergeState({ ...base, clock: { peerB: 1.5 } }), TypeError);
    assert.throws(() => peer.mergeState({ ...base, pCounter: { peerB: 2.5 } }), TypeError);
    assert.throws(() => peer.mergeState({ ...base, lwwAddSet: [[{ id: 1 }, 1]] }), TypeError);

    assert.strictEqual(peer.clock.clock.peerB, undefined);
    assert.strictEqual(peer.pnCounter.value(), 0);
    assert.deepStrictEqual(peer.lwwSet.read(), []);
});

test('Batch C - "__proto__" node id works via proto-safe count handling', () => {
    const vc = new VectorClock();
    vc.increment('__proto__');
    vc.increment('__proto__');
    assert.strictEqual(vc.clock['__proto__'], 2);
    // Inherited Object.prototype members must not be read as counts.
    vc.increment('toString');
    assert.strictEqual(vc.clock['toString'], 1);

    const pc = new PNCounter();
    pc.increment('__proto__', 3);
    pc.decrement('__proto__', 1);
    assert.strictEqual(pc.value(), 2);

    const peer = new SyncPeer('__proto__');
    peer.incrementCounter(2);
    const wire = JSON.parse(JSON.stringify(peer.getSyncState()));
    const other = new SyncPeer('peerB');
    other.receiveState(wire);
    assert.strictEqual(other.pnCounter.value(), 2);
    assert.strictEqual(other.clock.clock['__proto__'], 1);
});

test('Batch C - standalone primitives reject fractional/NaN inputs', () => {
    assert.throws(() => new VectorClock({ nodeA: 1.5 }), TypeError);

    const set = new LWWSet();
    assert.throws(() => set.add('item', 1.5), TypeError);
    assert.throws(() => set.add('item', NaN), TypeError);
    assert.deepStrictEqual(set.read(), []);

    const reg = new LWWRegister('v', 100, 'nodeA');
    assert.throws(() => reg.set('v2', NaN, 'nodeB'), TypeError);
    assert.strictEqual(reg.value, 'v');
});
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');

const { VectorClock, LWWRegister, PNCounter, LWWSet } = require('../src/crdt.js');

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
    reg.set('v2', 100, 'nodeB'); // nodeB > nodeA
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

    assert.strictEqual(set.addSet.has('item1'), false);
    assert.strictEqual(set.removeSet.has('item1'), false);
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
});
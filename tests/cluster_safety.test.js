import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { ClusterSimulator } from '../src/cluster/simulator.js';


test('5-node cluster survives leader crash, partition and 20% packet drops with full safety', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftsim-'));
  const sim = new ClusterSimulator(5, { dataDir: dir, dropRate: 0.2, seed: 99 });
  try {
    const l1 = sim.waitForLeader(160);
    assert.ok(l1);
    const r1 = await sim.submitAndWait({ op: 'set', key: 'phase', value: 'before-crash' }, 100);
    assert.equal(r1.ok, true);

    const deadId = l1.id;
    sim.crashNode(deadId);
    const l2 = sim.waitForLeader(200);
    assert.ok(l2);
    assert.notEqual(l2.id, deadId);

    const minorId = sim.nodeIds.find((id) => id !== deadId && id !== l2.id);
    const termBeforeIsolation = l2.currentTerm;
    sim.isolateNode(minorId);
    sim.step(40);
    assert.equal(l2.currentTerm, termBeforeIsolation);

    const r2 = await sim.submitAndWait({ op: 'cas', key: 'phase', expected: 'before-crash', value: 'after-failover' }, 100);
    assert.equal(r2.ok, true);

    sim.healNetwork();
    sim.restartNode(deadId);
    sim.step(30);
    assert.equal(sim.checkLogMatching().ok, true);
    assert.equal(sim.checkStateMachineSafety().ok, true);
    assert.equal(sim.nodes.get(deadId).fsm.get('phase'), 'after-failover');
  } finally {
    sim.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

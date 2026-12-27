import test from 'node:test';
import assert from 'node:assert/strict';
import { ClusterSimulator } from '../src/cluster/simulator.js';


test('ClusterSimulator elects single leader and replicates writes cleanly', async () => {
  const sim = new ClusterSimulator(5);
  const leader = sim.waitForLeader(100);
  assert.ok(leader);

  const res = await sim.submitAndWait({ op: 'set', key: 'alpha', value: 123 }, 60);
  assert.equal(res.ok, true);
  sim.step(6);
  assert.equal(sim.checkLogMatching().ok, true);
});

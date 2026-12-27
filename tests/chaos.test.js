import test from 'node:test';
import assert from 'node:assert/strict';
import { ClusterSimulator } from '../src/cluster/simulator.js';
import { ChaosRunner } from '../src/cluster/chaos.js';


test('ChaosRunner injects crashes, isolations and compactions without breaking Raft safety', async () => {
  const sim = new ClusterSimulator(5, { dropRate: 0.1, seed: 123 });
  sim.waitForLeader(140);
  const runner = new ChaosRunner(sim, 123);
  const res = await runner.runRounds(6);
  assert.equal(res.safetyOk, true);

  const sim2 = new ClusterSimulator(3, { seed: 55 });
  sim2.waitForLeader(100);
  const runner2 = new ChaosRunner(sim2, 55);
  assert.equal(runner2.events.length, 0);
});

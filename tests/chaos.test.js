import test from 'node:test';
import assert from 'node:assert/strict';
import { ClusterSimulator } from '../src/cluster/simulator.js';
import { ChaosRunner, runChaosSmoke } from '../src/cluster/chaos.js';


test('ChaosRunner injects crashes, isolations and compactions without breaking Raft safety', async () => {
  const res = await runChaosSmoke(ClusterSimulator, 5, 8, 123);
  assert.equal(res.safetyOk, true);
  assert.equal(res.rounds, 8);

  const sim2 = new ClusterSimulator(3, { seed: 55 });
  sim2.waitForLeader(100);
  const runner2 = new ChaosRunner(sim2, 55);
  assert.equal(runner2.verifyAllInvariants().ok, true);
  assert.equal(runner2.events.length, 0);
});

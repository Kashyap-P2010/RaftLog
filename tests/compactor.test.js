import test from 'node:test';
import assert from 'node:assert/strict';
import { CompactionPolicy, runCompactionPass, summarizeLogRetention } from '../src/storage/compactor.js';
import { ClusterSimulator } from '../src/cluster/simulator.js';


test('CompactionPolicy triggers WAL snapshot truncation when applied entries exceed budget', async () => {
  const sim = new ClusterSimulator(3);
  const leader = sim.waitForLeader(100);
  assert.ok(leader);
  for (let i = 0; i < 12; i++) {
    await sim.submitAndWait({ op: 'set', key: `c${i}`, value: i }, 40);
  }
  sim.step(6);

  const policy = new CompactionPolicy({ maxPendingEntries: 6, minRetainEntries: 2 });
  assert.equal(policy.shouldCompact(leader), true);
  const out = runCompactionPass(leader, policy);
  assert.equal(out.compacted, true);
  assert.ok(leader.log.baseIndex >= 4);
  const ret = summarizeLogRetention(sim.findLeader().log);
  assert.ok(ret.bufferedEntries >= 1);

});

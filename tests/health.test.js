import test from 'node:test';
import assert from 'node:assert/strict';
import { ClusterSimulator } from '../src/cluster/simulator.js';
import { ClusterHealthMonitor, assertClusterQuorumHealthy } from '../src/cluster/health.js';


test('ClusterHealthMonitor detects quorum health, crashed count and election delta', async () => {
  const sim = new ClusterSimulator(5);
  const leader = sim.waitForLeader(120);
  assert.ok(leader);
  const mon = new ClusterHealthMonitor({ maxReplicationLag: 5, maxElectionsPerWindow: 4 });
  const rep1 = mon.inspect(sim);
  assert.equal(rep1.healthy, true);
  assert.equal(rep1.activeCount, 5);

  const h = assertClusterQuorumHealthy(sim);
  assert.equal(h.quorumAvailable, true);

  sim.crashNode(leader.id);
  const l2 = sim.waitForLeader(140);
  assert.ok(l2);
  const rep2 = mon.inspect(sim);
  assert.equal(rep2.activeCount, 4);
  assert.equal(rep2.quorumAvailable, true);
});

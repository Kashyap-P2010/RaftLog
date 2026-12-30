import test from 'node:test';
import assert from 'node:assert/strict';
import { DEFAULT_CLUSTER_CONFIG, validateClusterConfig } from '../src/raft/cluster_config.js';


test('validateClusterConfig enforces heartbeat-to-election stability ratio', () => {
  const valid = validateClusterConfig(DEFAULT_CLUSTER_CONFIG);
  assert.equal(valid.ok, true);
  assert.deepEqual(valid.errors, []);

  const bad = validateClusterConfig({ nodeCount: 5, heartbeatIntervalTicks: 6, baseElectionTicks: 8 });
  assert.equal(bad.ok, false);
  assert.ok(bad.errors.some((e) => e.includes('baseElectionTicks')));
});

import test from 'node:test';
import assert from 'node:assert/strict';
import { DEFAULT_CLUSTER_CONFIG, validateClusterConfig, createElectionSchedule, calculateReplicationWindow, formatConfigSummary } from '../src/raft/cluster_config.js';


test('validateClusterConfig enforces heartbeat-to-election stability ratio', () => {
  const valid = validateClusterConfig(DEFAULT_CLUSTER_CONFIG);
  assert.equal(valid.ok, true);
  assert.deepEqual(valid.errors, []);

  const bad = validateClusterConfig({ nodeCount: 5, heartbeatIntervalTicks: 6, baseElectionTicks: 8 });
  assert.equal(bad.ok, false);
  assert.ok(bad.errors.some((e) => e.includes('baseElectionTicks')));
});


test('createElectionSchedule and calculateReplicationWindow derive non-overlapping deadlines', () => {
  const sched = createElectionSchedule(['node-1', 'node-2', 'node-3'], 10, 4);
  assert.equal(sched.get('node-1'), 10);
  assert.equal(sched.get('node-3'), 18);

  const win = calculateReplicationWindow(DEFAULT_CLUSTER_CONFIG, 20);
  assert.equal(win.quorumSize, 3);
  assert.equal(win.heartbeatIntervalMs, 40);
  assert.equal(win.minElectionTimeoutMs, 200);

  const line = formatConfigSummary(DEFAULT_CLUSTER_CONFIG);
  assert.match(line, /quorum=3/);
});

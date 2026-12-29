import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { ClusterSimulator } from '../src/cluster/simulator.js';
import { ClusterCheckpointStore } from '../src/cluster/checkpoint.js';


test('ClusterCheckpointStore exports sealed JSON checkpoint and detects tampering', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftckpt-'));
  try {
    const sim = new ClusterSimulator(3);
    const leader = sim.waitForLeader(100);
    assert.ok(leader);
    await sim.submitAndWait({ op: 'set', key: 'epoch', value: 42 }, 40);

    const store = new ClusterCheckpointStore(dir);
    const exported = store.exportCluster(sim, 'baseline-1');
    assert.equal(exported.nodeCount, 3);

    const verified = store.verifyCheckpointFile(exported.path);
    assert.equal(verified.valid, true);
    assert.equal(verified.checkpoint.leaderId, leader.id);

    const raw = fs.readFileSync(exported.path, 'utf8');
    fs.writeFileSync(exported.path, raw.replace('baseline-1', 'tampered-x'), 'utf8');
    const bad = store.verifyCheckpointFile(exported.path);
    assert.equal(bad.valid, false);
    assert.equal(bad.reason, 'checksum-mismatch');
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

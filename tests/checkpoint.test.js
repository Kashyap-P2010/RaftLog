import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { ClusterSimulator } from '../src/cluster/simulator.js';
import { ClusterCheckpointStore, summarizeCheckpointDiff } from '../src/cluster/checkpoint.js';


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


test('ClusterCheckpointStore lists files and summarizeCheckpointDiff tracks progress', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftckpt2-'));
  try {
    const sim = new ClusterSimulator(3);
    sim.waitForLeader(100);
    const store = new ClusterCheckpointStore(dir);
    const c1 = store.exportCluster(sim, 'step-1');

    await sim.submitAndWait({ op: 'set', key: 'k1', value: 'v1' }, 40);
    await sim.submitAndWait({ op: 'set', key: 'k2', value: 'v2' }, 40);
    const c2 = store.exportCluster(sim, 'step-2');

    const listed = store.listCheckpoints();
    assert.equal(listed.length, 2);

    const diff = summarizeCheckpointDiff(store.loadCheckpoint(c1.path), store.loadCheckpoint(c2.path));
    assert.ok(diff.deltas.length >= 1);
    assert.ok(diff.deltas.every((d) => d.commitDelta >= 2));
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

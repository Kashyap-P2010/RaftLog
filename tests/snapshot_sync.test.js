import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { sliceSnapshotChunks, SnapshotStore } from '../src/storage/snapshot.js';
import { SnapshotTransferSession } from '../src/raft/snapshot_sync.js';


test('SnapshotTransferSession reassembles chunks and ignores duplicate offsets safely', () => {
  const payload = Buffer.from('raft-snapshot-state-payload-'.repeat(7), 'utf8');
  const chunks = sliceSnapshotChunks(payload, 64);
  const sess = new SnapshotTransferSession({ lastIncludedIndex: 14, lastIncludedTerm: 3 });

  const first = sess.receiveChunk(chunks[0]);
  assert.equal(first.accepted, true);
  assert.equal(first.duplicate, false);

  const dup = sess.receiveChunk(chunks[0]);
  assert.equal(dup.accepted, true);
  assert.equal(dup.duplicate, true);

  const outOfOrder = sess.receiveChunk(chunks[chunks.length - 1]);
  assert.equal(outOfOrder.accepted, false);
  assert.equal(outOfOrder.reason, 'offset-gap');

  for (let i = 1; i < chunks.length; i++) {
    const r = sess.receiveChunk(chunks[i]);
    assert.equal(r.accepted, true);
  }

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftsnapsync-'));
  try {
    const res = sess.commitToStore(dir);
    assert.ok(res.writtenBytes > payload.length);
    const loaded = new SnapshotStore(dir).load();
    assert.equal(loaded.data.toString('utf8'), payload.toString('utf8'));
    assert.equal(loaded.meta.lastIncludedIndex, 14);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

import { SnapshotTransferManager } from '../src/raft/snapshot_sync.js';


test('SnapshotTransferManager advances peer cursors and handles retry exhaustion', () => {
  const payload = Buffer.alloc(192, 7);
  const chunks = sliceSnapshotChunks(payload, 64);
  const mgr = new SnapshotTransferManager({ chunkSize: 64, maxRetries: 2 });

  mgr.beginForPeer('node-3', 20, payload.length);
  assert.deepEqual(mgr.activePeers(), ['node-3']);

  const c0 = mgr.nextChunkFor('node-3', chunks);
  assert.equal(c0.offset, 0);
  mgr.ackChunk('node-3', c0.data.length, c0.done);

  const r1 = mgr.recordRetry('node-3');
  assert.equal(r1.exhausted, false);
  const r2 = mgr.recordRetry('node-3');
  assert.equal(r2.exhausted, false);
  const r3 = mgr.recordRetry('node-3');
  assert.equal(r3.exhausted, true);
  assert.deepEqual(mgr.activePeers(), []);
});

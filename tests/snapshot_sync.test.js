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

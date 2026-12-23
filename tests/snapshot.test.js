import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { SnapshotStore, sliceSnapshotChunks } from '../src/storage/snapshot.js';


test('SnapshotStore verifies CRC and slices large snapshots into bounded chunks', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftsnap2-'));
  try {
    const store = new SnapshotStore(dir);
    assert.equal(store.hasSnapshot(), false);
    const data = Buffer.alloc(300, 0x61);
    store.save({ lastIncludedIndex: 50, lastIncludedTerm: 7 }, data);
    assert.equal(store.hasSnapshot(), true);

    const loaded = store.load();
    assert.equal(loaded.meta.lastIncludedIndex, 50);

    const chunks = sliceSnapshotChunks(loaded.data, 128);
    assert.equal(chunks.length, 3);
    assert.equal(chunks[0].done, false);
    assert.equal(chunks[2].done, true);
    assert.equal(Buffer.concat(chunks.map((c) => c.data)).length, 300);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

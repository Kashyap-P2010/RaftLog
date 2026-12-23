import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { KIND_COMMAND } from '../src/storage/codec.js';
import { WriteAheadLog } from '../src/storage/wal.js';
import { SnapshotStore } from '../src/storage/snapshot.js';
import { LogStore } from '../src/storage/log_store.js';


test('LogStore truncates conflicts, compacts to snapshot and recovers across restarts', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftlog-store-'));
  try {
    const wal = new WriteAheadLog(dir);
    const snap = new SnapshotStore(dir);
    try {
      const store = new LogStore(wal, snap);
      store.append([
        { index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'a', value: 1 } },
        { index: 2, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'b', value: 2 } },
        { index: 3, term: 2, kind: KIND_COMMAND, command: { op: 'set', key: 'c', value: 3 } },
        { index: 4, term: 2, kind: KIND_COMMAND, command: { op: 'set', key: 'd', value: 4 } }
      ]);
      store.truncateFrom(4);
      assert.equal(store.lastIndex(), 3);

      const okCompact = store.compactTo(2, Buffer.from('{"a":1,"b":2}'));
      assert.equal(okCompact, true);
      assert.equal(store.compactTo(99, Buffer.from('{}')), false);
      assert.equal(store.baseIndex, 2);
      assert.equal(store.baseTerm, 1);
      assert.equal(store.sliceFrom(1), null);
      assert.equal(store.sliceFrom(3).length, 1);
    } finally {
      wal.close();
    }

    const wal2 = new WriteAheadLog(dir);
    try {
      const store2 = new LogStore(wal2, new SnapshotStore(dir));
      store2.recover();
      assert.equal(store2.baseIndex, 2);
      assert.equal(store2.lastIndex(), 3);
      assert.equal(store2.entryAt(3).command.key, 'c');
    } finally {
      wal2.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

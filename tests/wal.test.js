import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { KIND_COMMAND } from '../src/storage/codec.js';
import { WriteAheadLog } from '../src/storage/wal.js';


test('WriteAheadLog persists hardstate and recovers appended records after tail tear', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftwal-'));
  try {
    const wal = new WriteAheadLog(dir);
    try {
      assert.deepEqual(wal.readHardState(), { currentTerm: 0, votedFor: null });
      wal.saveHardState(4, 'node-2');
      wal.appendEntries([
        { index: 1, term: 4, kind: KIND_COMMAND, command: { op: 'set', key: 'a', value: 10 } },
        { index: 2, term: 4, kind: KIND_COMMAND, command: { op: 'set', key: 'b', value: 20 } }
      ]);
    } finally {
      wal.close();
    }

    // Append torn half-frame bytes simulating crash during write
    fs.appendFileSync(path.join(dir, 'raft.wal'), Buffer.from([0, 0, 0, 99, 1, 2, 3]));
    const wal2 = new WriteAheadLog(dir);
    try {
      assert.deepEqual(wal2.readHardState(), { currentTerm: 4, votedFor: 'node-2' });
      const rec = wal2.recoverAll();
      assert.equal(rec.entries.length, 2);
      assert.equal(rec.truncated, true);
      assert.equal(wal2.recoverAll().truncated, false);
    } finally {
      wal2.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});


test('WriteAheadLog rewriteSegment atomically replaces compacted entries', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftwal-rw-'));
  try {
    const wal = new WriteAheadLog(dir);
    try {
      wal.appendEntries([
        { index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'k1', value: 1 } },
        { index: 2, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'k2', value: 2 } },
        { index: 3, term: 2, kind: KIND_COMMAND, command: { op: 'set', key: 'k3', value: 3 } }
      ]);
      wal.rewriteSegment([{ index: 3, term: 2, kind: KIND_COMMAND, command: { op: 'set', key: 'k3', value: 3 } }]);
      const after = wal.recoverAll();
      assert.equal(after.entries.length, 1);
      assert.equal(after.entries[0].index, 3);
      assert.ok(wal.stats().bytesWritten > 0);
    } finally {
      wal.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

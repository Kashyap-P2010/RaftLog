import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { KIND_COMMAND } from '../src/storage/codec.js';
import { WriteAheadLog } from '../src/storage/wal.js';
import { inspectWalDirectory, detectWalAnomalies, formatWalReport } from '../src/storage/wal_inspector.js';


test('inspectWalDirectory reads hardstate, log bounds and snapshot metadata safely', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftinsp-'));
  try {
    const wal = new WriteAheadLog(dir);
    wal.saveHardState(3, 'n2');
    wal.appendEntries([
      { index: 1, term: 2, kind: KIND_COMMAND, command: { op: 'set', key: 'a', value: 1 } },
      { index: 2, term: 3, kind: KIND_COMMAND, command: { op: 'set', key: 'b', value: 2 } }
    ]);
    wal.close();

    const summary = inspectWalDirectory(dir);
    assert.equal(summary.currentTerm, 3);
    assert.equal(summary.votedFor, 'n2');
    assert.equal(summary.entryCount, 2);
    assert.equal(summary.lastIndex, 2);
  const issues = detectWalAnomalies([
    { index: 1, term: 2 },
    { index: 3, term: 1 }
  ]);
  assert.equal(issues.length, 2);
  assert.match(formatWalReport(summary, issues), /Anomalies\s+: 2/);

  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

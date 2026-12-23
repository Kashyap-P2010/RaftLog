import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { SnapshotStore } from '../src/storage/snapshot.js';


test('SnapshotStore writes CRC-protected image and detects bit corruption', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftsnap-'));
  try {
    const store = new SnapshotStore(dir);
    assert.equal(store.load(), null);
    const meta = { lastIncludedIndex: 12, lastIncludedTerm: 3 };
    const payload = Buffer.from(JSON.stringify({ x: 99 }));
    store.save(meta, payload);

    const loaded = store.load();
    assert.deepEqual(loaded.meta, meta);
    assert.equal(loaded.data.toString('utf8'), '{"x":99}');

    const raw = fs.readFileSync(path.join(dir, 'snapshot.bin'));
    raw[10] ^= 0x04;
    fs.writeFileSync(path.join(dir, 'snapshot.bin'), raw);
    assert.throws(() => store.load(), /CRC32/);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

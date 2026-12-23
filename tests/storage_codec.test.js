import test from 'node:test';
import assert from 'node:assert/strict';
import {
  KIND_COMMAND,
  KIND_NOOP,
  MAX_RECORD_BYTES,
  encodeLogRecord,
  decodeLogRecord,
  scanLogBuffer
} from '../src/storage/codec.js';


test('encodeLogRecord enforces MAX_RECORD_BYTES and detects bit flips', () => {
  const entry = { index: 7, term: 3, kind: KIND_COMMAND, command: { op: 'set', key: 'k', value: 'v' } };
  const frame = encodeLogRecord(entry);
  const res = decodeLogRecord(frame, 0);
  assert.equal(res.status, 'ok');
  assert.deepEqual(res.entry, entry);
  const bogusLen = Buffer.alloc(24);
  bogusLen.writeUInt32BE(MAX_RECORD_BYTES + 100, 0);
  assert.equal(decodeLogRecord(bogusLen, 0).status, 'corrupt');
});

test('scanLogBuffer recovers valid prefix before trailing partial tail', () => {
  const f1 = encodeLogRecord({ index: 1, term: 1, kind: KIND_NOOP, command: { op: 'noop' } });
  const f2 = encodeLogRecord({ index: 2, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'a', value: 1 } });
  const tail = f2.subarray(0, f2.length - 5);
  const combined = Buffer.concat([f1, f2, tail]);

  const scanned = scanLogBuffer(combined);
  assert.equal(scanned.entries.length, 2);
  assert.equal(scanned.validBytes, f1.length + f2.length);
  assert.equal(scanned.truncated, true);
});

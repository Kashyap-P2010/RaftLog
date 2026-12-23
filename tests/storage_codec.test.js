import test from 'node:test';
import assert from 'node:assert/strict';
import { KIND_COMMAND, encodeLogRecord, decodeLogRecord } from '../src/storage/codec.js';


test('encodeLogRecord and decodeLogRecord roundtrip binary WAL frames', () => {
  const entry = { index: 7, term: 3, kind: KIND_COMMAND, command: { op: 'set', key: 'x', value: 42 } };
  const frame = encodeLogRecord(entry);
  const res = decodeLogRecord(frame, 0);
  assert.equal(res.status, 'ok');
  assert.equal(res.bytesRead, frame.length);
  assert.deepEqual(res.entry, entry);

  frame[frame.length - 1] ^= 0xff;
  assert.equal(decodeLogRecord(frame, 0).status, 'corrupt');
  assert.equal(decodeLogRecord(frame.subarray(0, 8), 0).status, 'truncated');
});

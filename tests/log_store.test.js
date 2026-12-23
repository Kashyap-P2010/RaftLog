import test from 'node:test';
import assert from 'node:assert/strict';
import { KIND_COMMAND } from '../src/storage/codec.js';
import { LogStore } from '../src/storage/log_store.js';


test('LogStore tracks indices, terms and bounded entry slices', () => {
  const log = new LogStore();
  assert.equal(log.lastIndex(), 0);
  assert.equal(log.termAt(0), 0);

  log.append([
    { index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'a', value: 1 } },
    { index: 2, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'b', value: 2 } },
    { index: 3, term: 2, kind: KIND_COMMAND, command: { op: 'set', key: 'c', value: 3 } }
  ]);
  assert.equal(log.lastIndex(), 3);
  assert.equal(log.lastTerm(), 2);
  assert.equal(log.termAt(2), 1);
  assert.equal(log.sliceFrom(2, 2).length, 2);
});

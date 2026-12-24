import test from 'node:test';
import assert from 'node:assert/strict';
import { KvStateMachine } from '../src/raft/state_machine.js';


test('KvStateMachine supports cas/incr, client deduplication and snapshot restore', () => {
  const sm = new KvStateMachine();
  const c1 = sm.apply({ index: 1, command: { op: 'cas', key: 'lock', expected: undefined, value: 'owner-1', clientId: 'c1', seq: 1 } });
  assert.equal(c1.value.ok, true);

  const dup = sm.apply({ index: 2, command: { op: 'cas', key: 'lock', expected: 'wrong', value: 'bad', clientId: 'c1', seq: 1 } });
  assert.equal(dup.duplicate, true);
  assert.equal(sm.apply({ index: 2, command: { op: 'set', key: 'lock', value: 'stale' } }).applied, false);
  assert.equal(sm.get('lock'), 'owner-1');

  sm.apply({ index: 3, command: { op: 'incr', key: 'hits', delta: 5 } });
  const bytes = sm.snapshot();
  const sm2 = new KvStateMachine();
  sm2.restore(bytes);
  assert.equal(sm2.get('lock'), 'owner-1');
  assert.equal(sm2.get('hits'), 5);
  assert.equal(sm2.lastApplied, 3);
});

import test from 'node:test';
import assert from 'node:assert/strict';
import { KvStateMachine } from '../src/raft/state_machine.js';


test('KvStateMachine applies set/del commands strictly once per index', () => {
  const sm = new KvStateMachine();
  assert.equal(sm.apply({ index: 1, command: { op: 'set', key: 'mode', value: 'raft' } }).applied, true);
  assert.equal(sm.apply({ index: 1, command: { op: 'set', key: 'mode', value: 'dup' } }).applied, false);
  assert.equal(sm.get('mode'), 'raft');
  sm.apply({ index: 2, command: { op: 'del', key: 'mode' } });
  assert.equal(sm.get('mode'), undefined);
});

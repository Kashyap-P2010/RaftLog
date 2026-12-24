import test from 'node:test';
import assert from 'node:assert/strict';
import { KIND_COMMAND } from '../src/storage/codec.js';
import { LogStore } from '../src/storage/log_store.js';
import { initLeaderReplication, advanceCommitIndex, handleAppendEntries } from '../src/raft/replication.js';


test('advanceCommitIndex commits majority entries only from currentTerm (§5.4.2)', () => {
  const log = new LogStore();
  log.append([
    { index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'a', value: 1 } },
    { index: 2, term: 2, kind: KIND_COMMAND, command: { op: 'set', key: 'b', value: 2 } }
  ]);
  const { matchIndex } = initLeaderReplication(['n2', 'n3'], 2);
  matchIndex.set('n2', 1);

  // At term 2, index 1 belongs to term 1 so must NOT advance commitIndex directly
  assert.equal(advanceCommitIndex(matchIndex, 'n1', ['n1', 'n2', 'n3'], 2, log, 0), 0);

  matchIndex.set('n2', 2);
  assert.equal(advanceCommitIndex(matchIndex, 'n1', ['n1', 'n2', 'n3'], 2, log, 0), 2);
});

test('handleAppendEntries overwrites conflicting suffix and advances follower commit', () => {
  const log = new LogStore();
  log.append([
    { index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'k', value: 'old' } },
    { index: 2, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'stale', value: 1 } }
  ]);
  const res = handleAppendEntries({ currentTerm: 2, commitIndex: 0 }, log, {
    term: 2,
    leaderId: 'n1',
    prevLogIndex: 1,
    prevLogTerm: 1,
    entries: [{ index: 2, term: 2, kind: KIND_COMMAND, command: { op: 'set', key: 'fresh', value: 2 } }],
    leaderCommit: 2
  });
  assert.equal(res.reply.success, true);
  assert.equal(res.newCommitIndex, 2);
  assert.equal(log.entryAt(2).command.key, 'fresh');
});

import { resolveConflictNextIndex } from '../src/raft/replication.js';

test('handleAppendEntries emits conflictTerm/conflictIndex for fast leader backtrack', () => {
  const log = new LogStore();
  log.append([
    { index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'a', value: 1 } },
    { index: 2, term: 3, kind: KIND_COMMAND, command: { op: 'set', key: 'b', value: 2 } },
    { index: 3, term: 3, kind: KIND_COMMAND, command: { op: 'set', key: 'c', value: 3 } }
  ]);
  const res = handleAppendEntries({ currentTerm: 4, commitIndex: 0 }, log, {
    term: 4,
    leaderId: 'n1',
    prevLogIndex: 3,
    prevLogTerm: 2,
    entries: [],
    leaderCommit: 0
  });
  assert.equal(res.reply.success, false);
  assert.equal(res.reply.conflictTerm, 3);
  assert.equal(res.reply.conflictIndex, 2);

  const leaderLog = new LogStore();
  leaderLog.append([{ index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'a', value: 1 } }]);
  assert.equal(resolveConflictNextIndex(leaderLog, 4, res.reply), 2);
});

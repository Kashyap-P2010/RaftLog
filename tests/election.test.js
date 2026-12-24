import test from 'node:test';
import assert from 'node:assert/strict';
import { KIND_COMMAND } from '../src/storage/codec.js';
import { LogStore } from '../src/storage/log_store.js';
import { isLogUpToDate, evaluateVoteRequest, buildVoteRequest } from '../src/raft/election.js';


test('isLogUpToDate prioritizes higher lastLogTerm then longer index (§5.4.1)', () => {
  assert.equal(isLogUpToDate(3, 1, 2, 10), true);
  assert.equal(isLogUpToDate(2, 10, 3, 1), false);
  assert.equal(isLogUpToDate(2, 5, 2, 5), true);
  assert.equal(isLogUpToDate(2, 4, 2, 5), false);
});

test('evaluateVoteRequest enforces single vote per term and steps down on newer term', () => {
  const log = new LogStore();
  log.append([{ index: 1, term: 2, kind: KIND_COMMAND, command: { op: 'noop' } }]);
  const state = { currentTerm: 2, votedFor: 'n1' };

  const stale = evaluateVoteRequest(state, log, buildVoteRequest('n2', 1, log));
  assert.equal(stale.voteGranted, false);

  const dup = evaluateVoteRequest(state, log, buildVoteRequest('n2', 2, log));
  assert.equal(dup.voteGranted, false);

  const newer = evaluateVoteRequest(state, log, buildVoteRequest('n3', 3, log));
  assert.equal(newer.stepDown, true);
  assert.equal(newer.voteGranted, true);
  assert.equal(newer.newVotedFor, 'n3');
});

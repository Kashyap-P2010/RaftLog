import test from 'node:test';
import assert from 'node:assert/strict';
import { ClusterMembership } from '../src/raft/membership.js';


test('ClusterMembership requires dual quorum during joint C_old,new transition', () => {
  const m = new ClusterMembership(['n1', 'n2', 'n3']);
  assert.equal(m.hasQuorum(new Set(['n1', 'n2'])), true);

  m.beginJoint(['n3', 'n4', 'n5']);
  assert.equal(m.isJoint(), true);
  assert.equal(m.hasQuorum(new Set(['n1', 'n2'])), false);
  assert.equal(m.hasQuorum(new Set(['n4', 'n5'])), false);
  assert.equal(m.hasQuorum(new Set(['n2', 'n3', 'n4'])), true);
  assert.equal(m.commitJoint(), true);
  assert.equal(m.isJoint(), false);
  assert.deepEqual(m.voters, ['n3', 'n4', 'n5']);
});

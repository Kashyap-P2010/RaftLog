import test from 'node:test';
import assert from 'node:assert/strict';
import { ClusterMembership, isLearnerCaughtUp, promoteReadyLearner } from '../src/raft/membership.js';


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

test('promoteReadyLearner promotes learner only once lag is within threshold', () => {
  const m = new ClusterMembership(['n1', 'n2', 'n3']);
  assert.equal(m.addLearner('n4'), true);
  assert.equal(m.allReplicationTargets('n1').includes('n4'), true);
  assert.equal(isLearnerCaughtUp(5, 20, 5), false);
  assert.equal(promoteReadyLearner(m, 'n4', 5, 20, 5), false);
  assert.equal(promoteReadyLearner(m, 'n4', 18, 20, 5), true);
  assert.equal(m.voters.includes('n4'), true);
});

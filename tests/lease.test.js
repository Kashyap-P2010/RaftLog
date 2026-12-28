import test from 'node:test';
import assert from 'node:assert/strict';
import { LeaderLease, remainingLeaseTicks, createAdaptiveLease } from '../src/raft/lease.js';


test('LeaderLease renews on quorum acks and expires across clock skew bounds', () => {
  const lease = new LeaderLease({ leaseDurationTicks: 5, clockSkewTolerance: 1 });
  assert.equal(lease.renew(10, 1, 1, 2), false);
  assert.equal(lease.renew(10, 1, 2, 2), true);
  assert.equal(lease.isValid(13, 1), true);
  assert.equal(lease.isValid(14, 1), false);
  assert.equal(lease.isValid(11, 2), false);
  lease.invalidate();
  assert.equal(lease.isValid(11, 1), false);
  const ad = createAdaptiveLease(10);
  assert.equal(ad.leaseDurationTicks, 5);
  assert.equal(ad.renew(1, 2, 3, 2), true);
  assert.equal(remainingLeaseTicks(ad, 2, 2), 3);

});

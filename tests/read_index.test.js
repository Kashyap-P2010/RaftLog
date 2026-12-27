import test from 'node:test';
import assert from 'node:assert/strict';
import { ReadIndexTracker } from '../src/raft/read_index.js';


test('ReadIndexTracker grants single-node immediate reads and blocks multi-node until quorum', async () => {
  const tracker = new ReadIndexTracker();
  const single = tracker.enqueue(5, ['n1'], 'n1');
  assert.equal(single.immediate, true);
  assert.deepEqual(await single.promise, { ok: true, readIndex: 5, reqId: 1 });

  const multi = tracker.enqueue(10, ['n1', 'n2', 'n3'], 'n1');
  assert.equal(multi.immediate, false);
  assert.equal(tracker.recordHeartbeatAck('n2', multi.reqId, 4, 3), 0);
  assert.equal(tracker.recordHeartbeatAck('n2', multi.reqId, 4, 4, 12), 1);
  assert.equal((await multi.promise).readIndex, 10);
});

test('ReadIndexTracker aborts queued reads on step-down', async () => {
  const tracker = new ReadIndexTracker();
  const pending = tracker.enqueue(8, ['n1', 'n2', 'n3'], 'n1');
  tracker.abortAll('step-down');
  const res = await pending.promise;
  assert.equal(res.ok, false);
  assert.equal(res.error, 'step-down');
});

test('ReadIndexTracker holds quorum-acked read until lastApplied reaches readIndex', async () => {
  const tracker = new ReadIndexTracker(16);
  const q = tracker.enqueue(20, ['n1', 'n2', 'n3'], 'n1');
  assert.equal(tracker.recordHeartbeatAck('n2', q.reqId, 5, 5, 10), 0);
  assert.equal(tracker.size(), 1);
  assert.equal(tracker.advanceApplied(20), 1);
  assert.equal((await q.promise).readIndex, 20);
});

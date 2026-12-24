import test from 'node:test';
import assert from 'node:assert/strict';
import { RPC_TYPES, createRpc, encodeRpcFrame, FrameDecoder } from '../src/rpc/codec.js';
import { InMemoryNetwork } from '../src/rpc/transport.js';


test('FrameDecoder handles split chunks and batched frames cleanly', () => {
  const f1 = encodeRpcFrame(createRpc(RPC_TYPES.REQUEST_VOTE, { term: 2, candidateId: 'n1' }));
  const f2 = encodeRpcFrame(createRpc(RPC_TYPES.APPEND_ENTRIES, { term: 2, entries: [] }));
  const stream = Buffer.concat([f1, f2]);
  const dec = new FrameDecoder();

  const part1 = dec.push(stream.subarray(0, 7));
  const part2 = dec.push(stream.subarray(7));
  assert.equal(part1.length, 0);
  assert.equal(part2.length, 2);
  assert.equal(part2[0].type, RPC_TYPES.REQUEST_VOTE);
  assert.equal(part2[1].type, RPC_TYPES.APPEND_ENTRIES);
});

test('InMemoryNetwork blocks partitioned links until heal() runs', () => {
  const net = new InMemoryNetwork();
  const inboxB = [];
  net.register('A', () => {});
  net.register('B', (from, m) => inboxB.push({ from, m }));
  net.partition(['A'], ['B']);
  assert.equal(net.send('A', 'B', { ping: 1 }), false);
  net.step();
  assert.equal(inboxB.length, 0);

  net.heal();
  assert.equal(net.send('A', 'B', { ping: 2 }), true);
  net.step();
  assert.equal(inboxB.length, 1);
  assert.equal(inboxB[0].m.ping, 2);
});

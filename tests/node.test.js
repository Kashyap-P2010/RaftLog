import test from 'node:test';
import assert from 'node:assert/strict';
import { InMemoryNetwork } from '../src/rpc/transport.js';
import { RaftNode, ROLES } from '../src/raft/node.js';


test('3-node RaftNode cluster elects a leader and commits proposed entries', async () => {
  const net = new InMemoryNetwork();
  const peers = ['n1', 'n2', 'n3'];
  const n1 = new RaftNode('n1', peers, net, { electionTimeoutTicks: 6 });
  const n2 = new RaftNode('n2', peers, net, { electionTimeoutTicks: 10 });
  const n3 = new RaftNode('n3', peers, net, { electionTimeoutTicks: 14 });
  const nodes = [n1, n2, n3];

  let leader = null;
  for (let i = 0; i < 60 && !leader; i++) {
    for (const n of nodes) n.tick();
    net.step();
    leader = nodes.find((n) => n.role === ROLES.LEADER) || null;
  }
  assert.ok(leader);

  let settled = null;
  leader.propose({ op: 'set', key: 'env', value: 'prod' }).then((r) => { settled = r; });
  for (let i = 0; i < 30 && !settled; i++) {
    await Promise.resolve();
    for (const n of nodes) n.tick();
    net.step();
  }
  for (let i = 0; i < 6; i++) {
    for (const n of nodes) n.tick();
    net.step();
  }
  assert.equal(settled.ok, true);
  assert.equal(n1.fsm.get('env'), 'prod');
  assert.equal(n2.fsm.get('env'), 'prod');
});

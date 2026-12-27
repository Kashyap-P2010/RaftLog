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

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { WriteAheadLog } from '../src/storage/wal.js';
import { SnapshotStore } from '../src/storage/snapshot.js';

test('RaftNode replicates snapshot catch-up to lagged follower and supports membership changes', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftnode-'));
  const net = new InMemoryNetwork();
  const ids = ['n1', 'n2', 'n3'];
  const wals = [];
  try {
    const nodes = ids.map((id, idx) => {
      const nd = path.join(dir, id);
      const w = new WriteAheadLog(nd, { syncOnWrite: false });
      wals.push(w);
      return new RaftNode(id, ids, net, {
        wal: w,
        snapshotStore: new SnapshotStore(nd),
        electionTimeoutTicks: 6 + idx * 4
      });
    });

    const stepAll = (cnt = 1) => {
      for (let t = 0; t < cnt; t++) {
        for (const n of nodes) n.tick();
        net.step();
      }
    };

    let leader = null;
    for (let i = 0; i < 80 && !leader; i++) {
      stepAll(1);
      leader = nodes.find((n) => n.role === ROLES.LEADER) || null;
    }
    assert.ok(leader);

    const lagNode = nodes.find((n) => n.id !== leader.id);
    net.isolate(lagNode.id);

    for (let i = 0; i < 4; i++) {
      let done = false;
      leader.propose({ op: 'set', key: `k${i}`, value: i }).then(() => { done = true; });
      for (let s = 0; s < 30 && !done; s++) { await Promise.resolve(); stepAll(1); }
    }
    assert.equal(leader.compactState(), true);
    net.heal();
    stepAll(25);
    assert.equal(lagNode.fsm.get('k3'), 3);
    assert.equal(lagNode.metrics.snapshotsInstalled >= 1, true);

    let cfgDone = null;
    leader.proposeMembershipChange('add', 'n4').then((r) => { cfgDone = r; });
    for (let s = 0; s < 30 && !cfgDone; s++) { await Promise.resolve(); stepAll(1); }
    assert.equal(cfgDone.ok, true);
    assert.equal(leader.members.includes('n4'), true);
  } finally {
    for (const w of wals) w.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});


test('RaftNode readLinearizable verifies quorum and getDiagnostics reports live state', async () => {
  const net = new InMemoryNetwork();
  const ids = ['r1', 'r2', 'r3'];
  const nodes = ids.map((id, i) => new RaftNode(id, ids, net, { electionTimeoutTicks: 6 + i * 4 }));

  let leader = null;
  for (let t = 0; t < 80 && !leader; t++) {
    for (const n of nodes) n.tick();
    net.step();
    leader = nodes.find((n) => n.role === ROLES.LEADER) || null;
  }
  assert.ok(leader);

  let writeRes = null;
  leader.propose({ op: 'set', key: 'cfg', value: 'v2' }).then((r) => { writeRes = r; });
  for (let t = 0; t < 30 && !writeRes; t++) {
    await Promise.resolve();
    for (const n of nodes) n.tick();
    net.step();
  }
  assert.equal(writeRes.ok, true);

  let readRes = null;
  leader.readLinearizable('cfg').then((r) => { readRes = r; });
  for (let t = 0; t < 20 && !readRes; t++) {
    await Promise.resolve();
    for (const n of nodes) n.tick();
    net.step();
  }
  assert.equal(readRes.ok, true);
  assert.equal(readRes.value, 'v2');
  assert.equal(leader.getDiagnostics().role, ROLES.LEADER);
});

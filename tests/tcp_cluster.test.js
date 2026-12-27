import test from 'node:test';
import assert from 'node:assert/strict';
import { LiveTcpCluster, verifyTcpClusterQuorum } from '../src/cluster/tcp_cluster.js';


test('LiveTcpCluster elects leader and replicates KV state over OS loopback sockets', async () => {
  const cluster = new LiveTcpCluster(3);
  try {
    await cluster.start();
    const leader = await cluster.waitForLeader(80, 6);
    assert.ok(leader);
    const res = await cluster.submitAndWait({ op: 'set', key: 'mode', value: 'tcp-live' }, 60, 6);
    assert.equal(res.ok, true);
    for (let i = 0; i < 6; i++) {
      for (const n of cluster.nodes.values()) n.tick();
      await new Promise((r) => setTimeout(r, 5));
    }
    for (const node of cluster.nodes.values()) {
      assert.equal(node.fsm.get('mode'), 'tcp-live');
    }
    assert.equal(cluster.statusSummary().length, 3);
  } finally {
    await cluster.close();
  }
});

test('verifyTcpClusterQuorum boots 3-port TCP cluster and commits entries cleanly', async () => {
  const out = await verifyTcpClusterQuorum(3);
  assert.equal(out.ok, true);
  assert.equal(out.nodes.length, 3);
  assert.ok(out.leaderId.startsWith('tcp-'));
});

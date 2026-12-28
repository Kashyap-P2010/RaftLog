import { TcpTransport } from '../rpc/transport.js';
import { RaftNode, ROLES } from '../raft/node.js';


export class LiveTcpCluster {
  constructor(nodeCount = 3, opts = {}) {
    this.nodeIds = Array.from({ length: nodeCount }, (_, i) => `tcp-${i + 1}`);
    this.baseTimeout = opts.baseTimeout || 8;
    this.heartbeatTicks = opts.heartbeatTicks || 2;
    this.transports = new Map();
    this.nodes = new Map();
    this.peerAddrs = {};
  }

  async start() {
    for (const id of this.nodeIds) {
      const tp = new TcpTransport(id, {}, { timeoutMs: 1500 });
      const addr = await tp.listen(0, '127.0.0.1');
      this.transports.set(id, tp);
      this.peerAddrs[id] = { host: '127.0.0.1', port: addr.port };
    }
    for (let i = 0; i < this.nodeIds.length; i++) {
      const id = this.nodeIds[i];
      const tp = this.transports.get(id);
      tp.peerMap = new Map(Object.entries(this.peerAddrs));
      const node = new RaftNode(id, this.nodeIds, tp, {
        electionTimeoutTicks: this.baseTimeout + i * 4,
        heartbeatIntervalTicks: this.heartbeatTicks
      });
      tp.handler = (fromId, msg) => node.handleMessage(fromId, msg);
      this.nodes.set(id, node);
    }
    return this.peerAddrs;
  }

  findLeader() {
    for (const n of this.nodes.values()) {
      if (!n.crashed && n.role === ROLES.LEADER) return n;
    }
    return null;
  }

  async waitForLeader(maxTicks = 60, tickWaitMs = 6) {
    for (let t = 0; t < maxTicks; t++) {
      for (const n of this.nodes.values()) n.tick();
      await new Promise((r) => setTimeout(r, tickWaitMs));
      const ldr = this.findLeader();
      if (ldr) return ldr;
    }
    return null;
  }

  async submitAndWait(command, maxTicks = 50, tickWaitMs = 6) {
    const ldr = this.findLeader() || await this.waitForLeader(maxTicks, tickWaitMs);
    if (!ldr) throw new Error('No live TCP Raft leader available');
    let settled = null;
    const prom = ldr.propose(command).then((r) => { settled = r; });
    for (let t = 0; t < maxTicks; t++) {
      await Promise.resolve();
      if (settled) return settled;
      for (const n of this.nodes.values()) n.tick();
      await new Promise((r) => setTimeout(r, tickWaitMs));
    }
    await prom;
    return settled;
  }

  statusSummary() {
    return this.nodeIds.map((id) => {
      const n = this.nodes.get(id);
      return {
        id: n.id,
        port: this.peerAddrs[id]?.port || 0,
        role: n.role,
        term: n.currentTerm,
        commitIndex: n.commitIndex,
        lastApplied: n.lastApplied
      };
    });
  }

  async close() {
    for (const tp of this.transports.values()) {
      await tp.close();
    }
    this.transports.clear();
  }
}


export async function verifyTcpClusterQuorum(nodeCount = 3) {
  const cluster = new LiveTcpCluster(nodeCount);
  try {
    await cluster.start();
    const leader = await cluster.waitForLeader(80, 6);
    if (!leader) return { ok: false, error: 'no-leader-elected' };
    const res = await cluster.submitAndWait({ op: 'set', key: 'tcp_probe', value: 'ok' }, 60, 6);
    for (let t = 0; t < 6; t++) {
      for (const n of cluster.nodes.values()) n.tick();
      await new Promise((r) => setTimeout(r, 5));
    }
    return {
      ok: Boolean(res && res.ok),
      leaderId: leader.id,
      term: leader.currentTerm,
      nodes: cluster.statusSummary()
    };
  } finally {
    await cluster.close();
  }
}

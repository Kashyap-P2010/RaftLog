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

  async close() {
    for (const tp of this.transports.values()) {
      await tp.close();
    }
    this.transports.clear();
  }
}

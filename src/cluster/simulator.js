import { InMemoryNetwork } from '../rpc/transport.js';
import { RaftNode, ROLES } from '../raft/node.js';


export class ClusterSimulator {
  constructor(nodeCount = 5, opts = {}) {
    this.net = new InMemoryNetwork({
      dropRate: opts.dropRate || 0,
      minDelayTicks: opts.minDelayTicks ?? 1,
      maxDelayTicks: opts.maxDelayTicks ?? 1,
      seed: opts.seed ?? 1337
    });
    this.nodeIds = Array.from({ length: nodeCount }, (_, i) => `node-${i + 1}`);
    this.nodes = new Map();
    this.leadersElectedByTerm = new Map();

    for (let i = 0; i < this.nodeIds.length; i++) {
      const id = this.nodeIds[i];
      const timeout = opts.baseTimeout ? opts.baseTimeout + i * 3 : 6 + i * 3;
      const node = new RaftNode(id, this.nodeIds, this.net, {
        electionTimeoutTicks: timeout,
        heartbeatIntervalTicks: opts.heartbeatTicks || 2,
        preVote: opts.preVote ?? true
      });
      this.nodes.set(id, node);
    }
  }

  step(ticks = 1) {
    for (let t = 0; t < ticks; t++) {
      for (const node of this.nodes.values()) {
        node.tick();
        if (node.role === ROLES.LEADER) {
          const prev = this.leadersElectedByTerm.get(node.currentTerm);
          if (prev && prev !== node.id) {
            throw new Error(`Election safety violation in term ${node.currentTerm}: ${prev} vs ${node.id}`);
          }
          this.leadersElectedByTerm.set(node.currentTerm, node.id);
        }
      }
      this.net.step();
    }
  }

  findLeader() {
    for (const node of this.nodes.values()) {
      if (!node.crashed && node.role === ROLES.LEADER) return node;
    }
    return null;
  }

  waitForLeader(maxTicks = 120) {
    for (let i = 0; i < maxTicks; i++) {
      this.step(1);
      const leader = this.findLeader();
      if (leader) return leader;
    }
    return null;
  }
}

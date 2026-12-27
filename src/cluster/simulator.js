import path from 'node:path';
import { InMemoryNetwork } from '../rpc/transport.js';
import { WriteAheadLog } from '../storage/wal.js';
import { SnapshotStore } from '../storage/snapshot.js';
import { RaftNode, ROLES } from '../raft/node.js';


export class ClusterSimulator {
  constructor(nodeCount = 5, opts = {}) {
    this.net = new InMemoryNetwork({
      dropRate: opts.dropRate || 0,
      minDelayTicks: opts.minDelayTicks ?? 1,
      maxDelayTicks: opts.maxDelayTicks ?? 1,
      seed: opts.seed ?? 1337
    });
    this.dataDir = opts.dataDir || null;
    this.nodeIds = Array.from({ length: nodeCount }, (_, i) => `node-${i + 1}`);
    this.nodes = new Map();
    this.wals = new Map();
    this.leadersElectedByTerm = new Map();

    for (let i = 0; i < this.nodeIds.length; i++) {
      const id = this.nodeIds[i];
      let wal = null;
      let snapStore = null;
      if (this.dataDir) {
        const nodeDir = path.join(this.dataDir, id);
        wal = new WriteAheadLog(nodeDir, { syncOnWrite: false });
        snapStore = new SnapshotStore(nodeDir);
        this.wals.set(id, wal);
      }
      const timeout = opts.baseTimeout ? opts.baseTimeout + i * 3 : 6 + i * 3;
      const node = new RaftNode(id, this.nodeIds, this.net, {
        wal,
        snapshotStore: snapStore,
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
        if (!node.crashed && node.role === ROLES.LEADER) {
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

  async submitAndWait(command, maxTicks = 80) {
    const leader = this.findLeader() || this.waitForLeader(maxTicks);
    if (!leader) throw new Error('No Raft leader available to accept proposal');
    let settled = null;
    const prom = leader.propose(command).then((res) => { settled = res; });
    for (let i = 0; i < maxTicks; i++) {
      await Promise.resolve();
      if (settled) return settled;
      this.step(1);
    }
    await prom;
    return settled;
  }

  checkLogMatching() {
    const allNodes = Array.from(this.nodes.values());
    for (let i = 0; i < allNodes.length; i++) {
      for (let j = i + 1; j < allNodes.length; j++) {
        const a = allNodes[i].log;
        const b = allNodes[j].log;
        const startIdx = Math.max(a.baseIndex, b.baseIndex) + 1;
        const endIdx = Math.min(a.lastIndex(), b.lastIndex());
        for (let idx = startIdx; idx <= endIdx; idx++) {
          const tA = a.termAt(idx);
          const tB = b.termAt(idx);
          if (tA === tB && idx > startIdx) {
            if (a.termAt(idx - 1) !== b.termAt(idx - 1)) {
              return { ok: false, error: `Log mismatch between ${allNodes[i].id} and ${allNodes[j].id} at ${idx - 1}` };
            }
          }
        }
      }
    }
    return { ok: true };
  }


  close() {
    for (const wal of this.wals.values()) {
      wal.close();
    }
    this.wals.clear();
  }
}

// Telemetry collector for Raft cluster elections, proposals and commit latencies
export class ClusterMetrics {
  constructor() {
    this.proposals = 0;
    this.failures = 0;
    this.latenciesMs = [];
  }

  recordProposal(ok, elapsedMs) {
    this.proposals += 1;
    if (!ok) this.failures += 1;
    this.latenciesMs.push(elapsedMs);
  }

  percentile(p) {
    if (this.latenciesMs.length === 0) return 0;
    const sorted = [...this.latenciesMs].sort((a, b) => a - b);
    const pos = Math.min(sorted.length - 1, Math.floor((p / 100) * (sorted.length - 1)));
    return sorted[pos];
  }

  totalElections(sim) {
    if (!sim) return 0;
    let total = 0;
    for (const node of sim.nodes.values()) {
      total += (node.metrics?.electionsStarted || 0);
    }
    return total;
  }

  summary(sim) {
    const netStats = sim ? sim.net.stats : { sent: 0, delivered: 0, dropped: 0, partitioned: 0 };
    return {
      proposals: this.proposals,
      failures: this.failures,
      p50Ms: Number(this.percentile(50).toFixed(3)),
      p95Ms: Number(this.percentile(95).toFixed(3)),
      rpcSent: netStats.sent,
      rpcDelivered: netStats.delivered,
      rpcDropped: netStats.dropped,
      rpcPartitioned: netStats.partitioned,
      elections: this.totalElections(sim)
    };
  }
}


export function computeThroughput(count, elapsedMs) {
  const sec = Math.max(0.0001, elapsedMs / 1000);
  return Number((count / sec).toFixed(1));
}

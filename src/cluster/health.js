// Monitors election stability, replication lag and quorum readiness across nodes
export class ClusterHealthMonitor {
  constructor(opts = {}) {
    this.maxReplicationLag = opts.maxReplicationLag ?? 16;
    this.maxElectionsPerWindow = opts.maxElectionsPerWindow ?? 6;
    this._prevElections = 0;
  }

  inspect(sim) {
    const statuses = sim.snapshotStatus();
    const leader = statuses.find((s) => s.role === 'LEADER') || null;
    const activeNodes = statuses.filter((s) => s.role !== 'CRASHED');
    const quorumNeeded = Math.floor(statuses.length / 2) + 1;
    const leaderCommit = leader ? leader.commitIndex : 0;

    const laggingNodes = activeNodes
      .filter((s) => (leaderCommit - s.lastIndex) > this.maxReplicationLag)
      .map((s) => s.id);

    let electionsNow = 0;
    for (const node of sim.nodes.values()) {
      electionsNow += (node.metrics?.electionsStarted || 0);
    }
    const electionDelta = Math.max(0, electionsNow - this._prevElections);
    this._prevElections = electionsNow;
    const stormDetected = electionDelta > this.maxElectionsPerWindow;

    return {
      healthy: Boolean(leader) && activeNodes.length >= quorumNeeded,
      quorumAvailable: activeNodes.length >= quorumNeeded,
      leaderId: leader ? leader.id : null,
      leaderTerm: leader ? leader.term : 0,
      activeCount: activeNodes.length,
      totalCount: statuses.length,
      laggingNodes,
      electionDelta,
      stormDetected
    };
  }
}


export function assertClusterQuorumHealthy(sim) {
  const mon = new ClusterHealthMonitor();
  const report = mon.inspect(sim);
  if (!report.healthy) {
    throw new Error(`Cluster unhealthy: leader=${report.leaderId}, active=${report.activeCount}/${report.totalCount}`);
  }
  return report;
}

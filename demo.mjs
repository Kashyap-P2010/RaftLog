// RaftLog standalone demo: automated fault-tolerance scenario runner
import { ClusterSimulator } from './src/cluster/simulator.js';
import { ClusterMetrics } from './src/cluster/metrics.js';
import { formatClusterTable, formatMetricsLine } from './src/cli/format.js';


export async function runAllScenarios() {
  const sim = new ClusterSimulator(5);
  const metrics = new ClusterMetrics();
  const out = [];

  // 1. Initial Leader Election & Replicated Commands
  const leader1 = sim.waitForLeader(120);
  if (!leader1) throw new Error('No initial leader elected');
  for (const cmd of [
    { op: 'set', key: 'cluster', value: 'raftlog-v1' },
    { op: 'set', key: 'quorum', value: 3 },
    { op: 'cas', key: 'quorum', expected: 3, value: 5 },
    { op: 'incr', key: 'epoch', delta: 10 }
  ]) {
    const t0 = performance.now();
    const res = await sim.submitAndWait(cmd, 60);
    metrics.recordProposal(Boolean(res && res.ok), performance.now() - t0);
  }
  sim.step(8);
  out.push(`=== 1. Election & Quorum Replication (Leader: ${leader1.id}, Term ${leader1.currentTerm}) ===`);
  out.push(formatClusterTable(sim.snapshotStatus()));

  // 2. Sudden Leader Crash & Automatic Failover
  const crashedId = leader1.id;
  sim.crashNode(crashedId);
  const leader2 = sim.waitForLeader(140);
  if (!leader2 || leader2.id === crashedId) throw new Error('Failover election did not complete');
  const postCrash = await sim.submitAndWait({ op: 'set', key: 'leader2', value: leader2.id }, 60);
  metrics.recordProposal(Boolean(postCrash && postCrash.ok), 1.0);
  sim.step(8);
  out.push(`\n=== 2. Crash Failover (${crashedId} killed -> ${leader2.id} elected at Term ${leader2.currentTerm}) ===`);
  out.push(formatClusterTable(sim.snapshotStatus()));

  // 3. Minority Partition Isolation + Pre-Vote + Heal
  const isolatedId = sim.nodeIds.find((id) => id !== leader2.id && id !== crashedId);
  sim.isolateNode(isolatedId);
  sim.step(35);
  await sim.submitAndWait({ op: 'set', key: 'during_split', value: 'committed' }, 60);
  sim.healNetwork();
  sim.restartNode(crashedId);
  sim.step(16);
  out.push(`\n=== 3. Network Partition & Recovery (isolated ${isolatedId}, restarted ${crashedId}) ===`);
  out.push(formatClusterTable(sim.snapshotStatus()));

  // 4. Snapshot Compaction & Safety Verification
  for (const node of sim.nodes.values()) {
    node.compactState();
  }
  sim.step(4);
  const lm = sim.checkLogMatching();
  const sm = sim.checkStateMachineSafety();
  out.push(`\n=== 4. Log Compaction & Safety Verification ===`);
  out.push(formatClusterTable(sim.snapshotStatus()));
  out.push(`Invariants: logMatching=${lm.ok}, stateMachineSafety=${sm.ok}`);
  out.push(`Metrics   : ${formatMetricsLine(metrics.summary(sim))}`);
  return out.join('\n');
}

if (process.argv.includes('--all')) {
  process.stdout.write(await runAllScenarios() + '\n');
}

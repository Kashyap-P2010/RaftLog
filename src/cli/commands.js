import fs from 'node:fs';
import { WriteAheadLog } from '../storage/wal.js';
import { inspectWalDirectory, detectWalAnomalies, formatWalReport } from '../storage/wal_inspector.js';
import { SnapshotStore } from '../storage/snapshot.js';
import { ClusterSimulator } from '../cluster/simulator.js';
import { ClusterMetrics, computeThroughput } from '../cluster/metrics.js';
import { ChaosRunner } from '../cluster/chaos.js';
import { parseCliArgs, parseIntFlag, hasFlag } from './args.js';
import { formatClusterTable, formatMetricsLine, formatScenarioBanner } from './format.js';


export function formatHelpText() {
  return [
    'RaftLog - Embedded Raft Consensus & Replicated Log Engine',
    '',
    'Commands:',
    '  demo [--nodes=5]        Run leader failover & replication demonstration',
    '  bench [--count=200]     Benchmark committed KV writes across cluster',
    '  verify <dir>            Validate WAL CRC32 frames and snapshot integrity',
    '  inspect <dir>           Audit WAL index continuity and print anomaly report',
    '  chaos [--rounds=6]      Run seeded fault-injection chaos rounds and safety checks',
    '  help                    Show command reference'
  ].join('\n');
}

export async function runVerifyCommand(dirPath) {
  if (!dirPath || !fs.existsSync(dirPath)) {
    return { ok: false, output: `Directory does not exist: ${dirPath || '(missing)'}` };
  }
  const wal = new WriteAheadLog(dirPath);
  const snapStore = new SnapshotStore(dirPath);
  try {
    const hs = wal.readHardState();
    const scanned = wal.recoverAll();
    const snap = snapStore.load();
    return {
      ok: true,
      output: JSON.stringify({
        dir: dirPath,
        currentTerm: hs.currentTerm,
        votedFor: hs.votedFor,
        walEntries: scanned.entries.length,
        walTruncated: scanned.truncated,
        snapshotIndex: snap ? snap.meta.lastIncludedIndex : null
      }, null, 2)
    };
  } finally {
    wal.close();
  }
}

export async function runChaosCommand(flags = {}) {
  const nodes = parseIntFlag(flags, 'nodes', 5, 3, 9);
  const rounds = parseIntFlag(flags, 'rounds', 6, 1, 50);
  const seed = parseIntFlag(flags, 'seed', 42, 1, 1000000);
  const sim = new ClusterSimulator(nodes);
  const runner = new ChaosRunner(sim, seed);
  const report = await runner.runRounds(rounds);
  if (hasFlag(flags, 'json')) {
    return { ok: report.safetyOk, output: JSON.stringify(report, null, 2) };
  }
  return {
    ok: report.safetyOk,
    output: [
      formatScenarioBanner('RaftLog Fault-Injection Chaos Suite'),
      `Nodes=${nodes} Rounds=${report.rounds} Committed=${report.committed} FaultEvents=${report.events}`,
      `Safety invariants: ${report.safetyOk}`
    ].join('\n')
  };
}

export async function runBenchCommand(flags = {}) {
  const nodes = parseIntFlag(flags, 'nodes', 5, 3, 9);
  const count = parseIntFlag(flags, 'count', 150, 10, 5000);
  const sim = new ClusterSimulator(nodes);
  const metrics = new ClusterMetrics();
  const leader = sim.waitForLeader(100);
  if (!leader) return { ok: false, output: 'Failed to elect initial Raft leader' };

  const startMs = performance.now();
  for (let i = 0; i < count; i++) {
    const t0 = performance.now();
    const res = await sim.submitAndWait({ op: 'set', key: `k${i % 32}`, value: i, clientId: 'bench', seq: i + 1 }, 40);
    metrics.recordProposal(Boolean(res && res.ok), performance.now() - t0);
  }
  const totalMs = Math.max(0.1, performance.now() - startMs);
  const opsSec = computeThroughput(count, totalMs);
  const safety = sim.checkLogMatching();
  return {
    ok: safety.ok,
    output: [
      `Benchmark completed: ${count} ops across ${nodes} nodes in ${totalMs.toFixed(1)}ms (${opsSec} ops/sec)`,
      formatMetricsLine(metrics.summary(sim)),
      `Log matching invariant: ${safety.ok}`
    ].join('\n')
  };
}

export async function runCli(argv = []) {
  const { command, rest, flags } = parseCliArgs(argv);
  if (flags.help || command === 'help') {
    return { ok: true, output: formatHelpText() };
  }
  if (command === 'verify') {
    return runVerifyCommand(rest[0]);
  }
  if (command === 'inspect') {
    if (!rest[0]) return { ok: false, output: 'Usage: raftlog inspect <wal-dir>' };
    const summary = inspectWalDirectory(rest[0]);
    const wal = new WriteAheadLog(rest[0]);
    try {
      const { entries } = wal.recoverAll();
      const issues = detectWalAnomalies(entries);
      return { ok: issues.length === 0, output: formatWalReport(summary, issues) };
    } finally {
      wal.close();
    }
  }
  if (command === 'bench') {
    return runBenchCommand(flags);
  }
  if (command === 'chaos') {
    return runChaosCommand(flags);
  }
  if (command === 'demo') {
    const nodes = parseIntFlag(flags, 'nodes', 5, 3, 9);
    const sim = new ClusterSimulator(nodes);
    const leader = sim.waitForLeader(100);
    if (!leader) return { ok: false, output: 'Cluster failed to elect leader' };
    await sim.submitAndWait({ op: 'set', key: 'service', value: 'auth-gw' });
    await sim.submitAndWait({ op: 'cas', key: 'epoch', expected: undefined, value: 1 });
    await sim.submitAndWait({ op: 'incr', key: 'epoch', delta: 4 });
    sim.step(8);
    const deadId = leader.id;
    sim.crashNode(deadId);
    const nextLeader = sim.waitForLeader(120);
    if (nextLeader) await sim.submitAndWait({ op: 'set', key: 'failover', value: nextLeader.id });
    sim.step(8);
    const safety = sim.checkLogMatching();
    const smSafety = sim.checkStateMachineSafety();
    const rows = sim.snapshotStatus();
    if (hasFlag(flags, 'json')) {
      return {
        ok: safety.ok && smSafety.ok && Boolean(nextLeader),
        output: JSON.stringify({ crashedLeader: deadId, newLeader: nextLeader ? nextLeader.id : null, nodes: rows, logMatching: safety.ok, stateMachineSafety: smSafety.ok }, null, 2)
      };
    }
    return {
      ok: safety.ok && smSafety.ok && Boolean(nextLeader),
      output: [
        formatScenarioBanner('RaftLog Leader Failover & Consensus Demo'),
        `Initial leader: ${deadId} -> crashed -> failover leader: ${nextLeader ? nextLeader.id : 'none'}`,
        formatClusterTable(rows),
        `Safety invariants: logMatching=${safety.ok}, stateMachine=${smSafety.ok}`
      ].join('\n')
    };
  }
  return { ok: false, output: `Unknown command '${command}'. Run 'raftlog help'.` };
}

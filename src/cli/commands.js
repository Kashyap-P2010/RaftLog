import fs from 'node:fs';
import { WriteAheadLog } from '../storage/wal.js';
import { SnapshotStore } from '../storage/snapshot.js';
import { ClusterSimulator } from '../cluster/simulator.js';
import { ClusterMetrics } from '../cluster/metrics.js';
import { parseCliArgs, parseIntFlag } from './args.js';
import { formatClusterTable, formatMetricsLine } from './format.js';


export function formatHelpText() {
  return [
    'RaftLog - Embedded Raft Consensus & Replicated Log Engine',
    '',
    'Commands:',
    '  demo [--nodes=5]        Run multi-scenario Raft cluster demonstration',
    '  bench [--count=200]     Benchmark committed KV writes across a 5-node cluster',
    '  verify <dir>            Validate WAL CRC32 frames and snapshot integrity',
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
  const summary = metrics.summary(sim);
  const safety = sim.checkLogMatching();
  return {
    ok: safety.ok,
    output: [
      `Benchmark completed: ${count} ops across ${nodes} nodes in ${totalMs.toFixed(1)}ms`,
      formatMetricsLine(summary),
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
  if (command === 'bench') {
    return runBenchCommand(flags);
  }
  if (command === 'demo') {
    const nodes = parseIntFlag(flags, 'nodes', 5, 3, 9);
    const sim = new ClusterSimulator(nodes);
    const leader = sim.waitForLeader(100);
    await sim.submitAndWait({ op: 'set', key: 'cluster', value: 'raftlog-ready' });
    await sim.submitAndWait({ op: 'incr', key: 'visits', delta: 1 });
    sim.step(8);
    return {
      ok: sim.checkLogMatching().ok,
      output: [
        `Elected leader: ${leader ? leader.id : 'none'} (term ${leader ? leader.currentTerm : 0})`,
        formatClusterTable(sim.snapshotStatus())
      ].join('\n')
    };
  }
  return { ok: false, output: `Unknown command '${command}'. Run 'raftlog help'.` };
}

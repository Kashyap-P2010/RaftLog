// RaftLog standalone demo: automated fault-tolerance suite + interactive REPL
import readline from 'node:readline';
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


export async function runInteractiveRepl() {
  const sim = new ClusterSimulator(5);
  const l = sim.waitForLeader(120);
  process.stdout.write(`RaftLog Interactive Cluster (Leader: ${l ? l.id : 'none'}, Term ${l ? l.currentTerm : 0})\n`);
  process.stdout.write('Commands: status | set <k> <v> | get <k> | kill <id> | restart <id> | isolate <id> | heal | compact | auto | exit\n');

  const rl = readline.createInterface({ input: process.stdin, output: process.stdout, prompt: 'raftlog> ' });
  rl.prompt();
  for await (const rawLine of rl) {
    const parts = rawLine.trim().split(/\s+/).filter(Boolean);
    const cmd = parts[0];
    if (!cmd) { rl.prompt(); continue; }
    if (cmd === 'exit' || cmd === 'quit') break;
    if (cmd === 'status') {
      sim.step(2);
      process.stdout.write(formatClusterTable(sim.snapshotStatus()) + '\n');
    } else if (cmd === 'set' && parts[1]) {
      const res = await sim.submitAndWait({ op: 'set', key: parts[1], value: parts.slice(2).join(' ') || '' }, 60);
      sim.step(4);
      process.stdout.write(JSON.stringify(res) + '\n');
    } else if (cmd === 'get' && parts[1]) {
      const ldr = sim.findLeader();
      process.stdout.write(`${parts[1]} = ${JSON.stringify(ldr ? ldr.fsm.get(parts[1]) : null)}\n`);
    } else if (cmd === 'kill' && parts[1]) {
      sim.crashNode(parts[1]);
      const nxt = sim.waitForLeader(120);
      process.stdout.write(`Killed ${parts[1]}. Current leader: ${nxt ? nxt.id : 'none'}\n`);
    } else if (cmd === 'restart' && parts[1]) {
      sim.restartNode(parts[1]);
      sim.step(12);
      process.stdout.write(`Restarted ${parts[1]} and caught up log.\n`);
    } else if (cmd === 'isolate' && parts[1]) {
      sim.isolateNode(parts[1]);
      process.stdout.write(`Isolated ${parts[1]} from cluster.\n`);
    } else if (cmd === 'heal') {
      sim.healNetwork();
      sim.step(12);
      process.stdout.write('Healed all network partitions.\n');
    } else if (cmd === 'compact') {
      for (const n of sim.nodes.values()) n.compactState();
      process.stdout.write('Compacted logs to current applied snapshot.\n');
    } else if (cmd === 'auto') {
      process.stdout.write(await runAllScenarios() + '\n');
    } else {
      process.stdout.write('Unknown command. Try: status, set k v, get k, kill node-1, restart node-1, isolate node-2, heal, compact, auto, exit\n');
    }
    rl.prompt();
  }
  rl.close();
}

const isMain = process.argv[1] && process.argv[1].endsWith('demo.mjs');
if (isMain) {
  if (process.argv.includes('--all') || !process.stdin.isTTY) {
    process.stdout.write(await runAllScenarios() + '\n');
  } else {
    await runInteractiveRepl();
  }
}

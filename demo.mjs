// RaftLog quick tour & interactive terminal workbench
import { ClusterSimulator } from './src/cluster/simulator.js';
import { formatClusterTable } from './src/cli/format.js';


export async function runAllScenarios() {
  const sim = new ClusterSimulator(5);
  const leader = sim.waitForLeader(120);
  if (!leader) throw new Error('Failed to elect initial leader');

  await sim.submitAndWait({ op: 'set', key: 'mode', value: 'consensus' });
  await sim.submitAndWait({ op: 'set', key: 'replicas', value: 5 });
  await sim.submitAndWait({ op: 'incr', key: 'replicas', delta: 2 });
  sim.step(8);

  const lines = [
    `[Scenario 1] Leader elected: ${leader.id} at term ${leader.currentTerm}`,
    formatClusterTable(sim.snapshotStatus()),
    `FSM replicas=${leader.fsm.get('replicas')} | logMatching=${sim.checkLogMatching().ok}`
  ];
  return lines.join('\n');
}

if (process.argv.includes('--all')) {
  process.stdout.write(await runAllScenarios() + '\n');
}

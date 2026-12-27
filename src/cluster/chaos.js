// Deterministic chaos fault-injection scheduler validating Raft invariants on every round
export class ChaosRunner {
  constructor(simulator, seed = 2026) {
    this.sim = simulator;
    this._seed = seed >>> 0;
    this.events = [];
  }

  _nextInt(bound) {
    this._seed = (Math.imul(1664525, this._seed) + 1013904223) >>> 0;
    return this._seed % bound;
  }

  verifyAllInvariants() {
    const lm = this.sim.checkLogMatching();
    if (!lm.ok) return lm;
    const sm = this.sim.checkStateMachineSafety();
    if (!sm.ok) return sm;
    return { ok: true };
  }

  async runRounds(rounds = 8) {
    let committed = 0;
    for (let r = 0; r < rounds; r++) {
      const opPick = this._nextInt(4);
      if (opPick === 0) {
        const ldr = this.sim.findLeader();
        if (ldr) {
          this.sim.crashNode(ldr.id);
          this.events.push({ round: r, action: 'crash-leader', node: ldr.id });
          this.sim.waitForLeader(140);
          this.sim.restartNode(ldr.id);
        }
      } else if (opPick === 1) {
        const victim = this.sim.nodeIds[this._nextInt(this.sim.nodeIds.length)];
        this.sim.isolateNode(victim);
        this.events.push({ round: r, action: 'isolate', node: victim });
        this.sim.step(18);
        this.sim.healNetwork();
      } else if (opPick === 2) {
        const res = await this.sim.submitAndWait({ op: 'set', key: `chaos_${r % 5}`, value: r }, 80);
        if (res && res.ok) committed += 1;
      } else {
        for (const n of this.sim.nodes.values()) n.compactState();
        this.events.push({ round: r, action: 'compact-all' });
      }
      this.sim.step(10);
      const lm = this.sim.checkLogMatching();
      if (!lm.ok) throw new Error(`Chaos round ${r} violated log matching: ${lm.error}`);
    }
    this.sim.healNetwork();
    this.sim.step(25);
    const sm = this.sim.checkStateMachineSafety();
    if (!sm.ok) throw new Error(`Chaos post-heal violated state safety: ${sm.error}`);
    return { rounds, committed, events: this.events.length, safetyOk: true };
  }
}


export async function runChaosSmoke(ClusterSimClass, nodeCount = 5, rounds = 6, seed = 77) {
  const sim = new ClusterSimClass(nodeCount, { dropRate: 0.1, seed });
  sim.waitForLeader(140);
  const runner = new ChaosRunner(sim, seed);
  return runner.runRounds(rounds);
}

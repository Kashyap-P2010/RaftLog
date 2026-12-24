// Deterministic key-value state machine applied strictly in commitIndex order
export class KvStateMachine {
  constructor() {
    this.data = new Map();
    this.lastApplied = 0;
  }

  apply(entry) {
    if (!entry || entry.index <= this.lastApplied) {
      return { applied: false, reason: 'already-applied' };
    }
    this.lastApplied = entry.index;
    const cmd = entry.command;
    if (!cmd || cmd.op === 'noop' || cmd.op === 'config') {
      return { applied: true, value: null };
    }
    if (cmd.op === 'set') {
      this.data.set(String(cmd.key), cmd.value);
      return { applied: true, value: cmd.value };
    }
    if (cmd.op === 'del') {
      const existed = this.data.delete(String(cmd.key));
      return { applied: true, value: existed };
    }
    return { applied: true, value: null };
  }

  get(key) {
    return this.data.get(String(key));
  }

  keys() {
    return Array.from(this.data.keys()).sort();
  }
}

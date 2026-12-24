// Deterministic KV/CAS state machine with client idempotency and binary snapshots
export class KvStateMachine {
  constructor() {
    this.data = new Map();
    this.lastApplied = 0;
    this.clientSessions = new Map();
  }

  apply(entry) {
    if (!entry || entry.index <= this.lastApplied) {
      return { applied: false, reason: 'already-applied' };
    }
    this.lastApplied = entry.index;
    const cmd = entry.command;
    if (cmd && cmd.clientId && typeof cmd.seq === 'number') {
      const prev = this.clientSessions.get(cmd.clientId);
      if (prev && cmd.seq <= prev.seq) {
        return { applied: true, duplicate: true, value: prev.result };
      }
    }

    let result = null;
    if (!cmd || cmd.op === 'noop' || cmd.op === 'config') {
      result = null;
    } else if (cmd.op === 'set') {
      this.data.set(String(cmd.key), cmd.value);
      result = cmd.value;
    } else if (cmd.op === 'del') {
      result = this.data.delete(String(cmd.key));
    } else if (cmd.op === 'incr') {
      const cur = Number(this.data.get(String(cmd.key)) || 0);
      const next = cur + Number(cmd.delta ?? 1);
      this.data.set(String(cmd.key), next);
      result = next;
    } else if (cmd.op === 'cas') {
      const k = String(cmd.key);
      const cur = this.data.get(k);
      if (cur === cmd.expected) {
        this.data.set(k, cmd.value);
        result = { ok: true, value: cmd.value };
      } else {
        result = { ok: false, current: cur };
      }
    }
    if (cmd && cmd.clientId && typeof cmd.seq === 'number') {
      this.clientSessions.set(cmd.clientId, { seq: cmd.seq, result });
    }

    return { applied: true, value: result };
  }

  get(key) {
    return this.data.get(String(key));
  }

  keys() {
    return Array.from(this.data.keys()).sort();
  }

  snapshot() {
    return Buffer.from(JSON.stringify({
      lastApplied: this.lastApplied,
      entries: Array.from(this.data.entries()),
      sessions: Array.from(this.clientSessions.entries())
    }), 'utf8');
  }


  restore(buf) {
    const parsed = JSON.parse(Buffer.isBuffer(buf) ? buf.toString('utf8') : String(buf));
    this.lastApplied = parsed.lastApplied >>> 0;
    this.data = new Map(Array.isArray(parsed.entries) ? parsed.entries : []);
    this.clientSessions = new Map(Array.isArray(parsed.sessions) ? parsed.sessions : []);
  }
}

// Linearizable ReadIndex coordinator avoiding log writes for read-only queries
export class ReadIndexTracker {
  constructor() {
    this.pending = new Map();
    this.nextReqId = 1;
  }

  enqueue(readIndex, voterIds, leaderId) {
    const id = this.nextReqId++;
    const acks = new Set([leaderId]);
    const needed = Math.floor(voterIds.length / 2) + 1;
    const settledImmediate = acks.size >= needed;
    let resolveFn;
    const promise = new Promise((resolve) => { resolveFn = resolve; });
    if (settledImmediate) {
      resolveFn({ ok: true, readIndex, reqId: id });
      return { reqId: id, immediate: true, promise };
    }
    this.pending.set(id, { id, readIndex, needed, acks, resolve: resolveFn });
    return { reqId: id, immediate: false, promise };
  }

  recordHeartbeatAck(fromId, maxReqId, currentTerm, requestTerm) {
    if (currentTerm !== requestTerm) return 0;
    let resolvedCount = 0;
    for (const [id, item] of this.pending.entries()) {
      if (id <= maxReqId) {
        item.acks.add(fromId);
        if (item.acks.size >= item.needed) {
          this.pending.delete(id);
          item.resolve({ ok: true, readIndex: item.readIndex, reqId: id });
          resolvedCount += 1;
        }
      }
    }
    return resolvedCount;
  }

  abortAll(reason = 'leadership-lost') {
    for (const item of this.pending.values()) {
      item.resolve({ ok: false, error: reason, reqId: item.id });
    }
    this.pending.clear();
  }
}

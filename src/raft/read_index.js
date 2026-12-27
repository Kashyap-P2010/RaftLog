// Linearizable ReadIndex coordinator with heartbeat quorum & lastApplied barrier
export class ReadIndexTracker {
  constructor(maxPending = 1024) {
    this.maxPending = maxPending;
    this.pending = new Map();
    this.nextReqId = 1;
  }

  size() {
    return this.pending.size;
  }

  enqueue(readIndex, voterIds, leaderId) {
    if (this.pending.size >= this.maxPending) {
      return {
        reqId: null,
        immediate: true,
        promise: Promise.resolve({ ok: false, error: 'readindex-queue-full' })
      };
    }
    const id = this.nextReqId++;
    const acks = new Set([leaderId]);
    const needed = Math.floor(voterIds.length / 2) + 1;
    let resolveFn;
    const promise = new Promise((resolve) => { resolveFn = resolve; });
    if (acks.size >= needed) {
      resolveFn({ ok: true, readIndex, reqId: id });
      return { reqId: id, immediate: true, promise };
    }
    this.pending.set(id, { id, readIndex, needed, acks, resolve: resolveFn });
    return { reqId: id, immediate: false, promise };
  }

  recordHeartbeatAck(fromId, maxReqId, currentTerm, requestTerm, lastApplied = Infinity) {
    if (currentTerm !== requestTerm) return 0;
    let resolvedCount = 0;
    for (const [id, item] of this.pending.entries()) {
      if (id <= maxReqId) {
        item.acks.add(fromId);
        if (item.acks.size >= item.needed && lastApplied >= item.readIndex) {
          this.pending.delete(id);
          item.resolve({ ok: true, readIndex: item.readIndex, reqId: id });
          resolvedCount += 1;
        }
      }
    }
    return resolvedCount;
  }

  advanceApplied(lastApplied) {
    let resolvedCount = 0;
    for (const [id, item] of this.pending.entries()) {
      if (item.acks.size >= item.needed && lastApplied >= item.readIndex) {
        this.pending.delete(id);
        item.resolve({ ok: true, readIndex: item.readIndex, reqId: id });
        resolvedCount += 1;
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

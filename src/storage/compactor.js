// Snapshot compaction policy deciding when RaftNode should prune applied WAL prefix
export class CompactionPolicy {
  constructor(opts = {}) {
    this.maxPendingEntries = opts.maxPendingEntries ?? 128;
    this.maxWalBytes = opts.maxWalBytes ?? (512 * 1024);
    this.minRetainEntries = opts.minRetainEntries ?? 8;
  }

  shouldCompact(node) {
    if (!node || !node.log) return false;
    const appliedAhead = node.lastApplied - node.log.baseIndex;
    if (appliedAhead < this.maxPendingEntries) return false;
    if (this.maxWalBytes > 0 && node.wal) {
      const st = node.wal.stats();
      if (st.bytesWritten >= this.maxWalBytes) return true;
    }
    return appliedAhead >= this.maxPendingEntries;
  }

  targetCompactIndex(node) {
    if (!node || !node.log) return 0;
    return Math.max(0, node.lastApplied - this.minRetainEntries);
  }
}


export function runCompactionPass(node, policy) {
  if (!policy.shouldCompact(node)) return { compacted: false, targetIndex: 0 };
  const target = policy.targetCompactIndex(node);
  if (target <= node.log.baseIndex) return { compacted: false, targetIndex: 0 };
  const ok = node.compactState(target);
  return { compacted: ok, targetIndex: ok ? target : 0 };
}


export function summarizeLogRetention(logStore) {
  const buffered = logStore.entries.length;
  return {
    baseIndex: logStore.baseIndex,
    baseTerm: logStore.baseTerm,
    lastIndex: logStore.lastIndex(),
    bufferedEntries: buffered,
    hasSnapshot: Boolean(logStore.snapshotMeta)
  };
}

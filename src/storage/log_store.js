// Replicated log cache backed by persistent WAL & SnapshotStore
export class LogStore {
  constructor(wal = null, snapshotStore = null) {
    this.wal = wal;
    this.snapshotStore = snapshotStore;
    this.baseIndex = 0;
    this.baseTerm = 0;
    this.entries = [];
    this.snapshotMeta = null;
    this.snapshotData = null;
  }

  recover() {
    if (this.snapshotStore) {
      const loaded = this.snapshotStore.load();
      if (loaded) {
        this.baseIndex = loaded.meta.lastIncludedIndex >>> 0;
        this.baseTerm = loaded.meta.lastIncludedTerm >>> 0;
        this.snapshotMeta = loaded.meta;
        this.snapshotData = loaded.data;
      }
    }
    if (this.wal) {
      const { entries } = this.wal.recoverAll();
      this.entries = entries.filter((e) => e.index > this.baseIndex);
    }
  }

  lastIndex() {
    return this.entries.length > 0 ? this.entries[this.entries.length - 1].index : this.baseIndex;
  }

  lastTerm() {
    return this.entries.length > 0 ? this.entries[this.entries.length - 1].term : this.baseTerm;
  }

  termAt(index) {
    if (index === this.baseIndex) return this.baseTerm;
    if (index < this.baseIndex || index > this.lastIndex()) return null;
    const pos = index - this.baseIndex - 1;
    return this.entries[pos] ? this.entries[pos].term : null;
  }

  entryAt(index) {
    if (index <= this.baseIndex || index > this.lastIndex()) return null;
    return this.entries[index - this.baseIndex - 1] || null;
  }

  append(newEntries) {
    if (!newEntries || newEntries.length === 0) return;
    for (const e of newEntries) {
      this.entries.push({ ...e });
    }
    if (this.wal) this.wal.appendEntries(newEntries);
  }


  truncateFrom(fromIndex) {
    if (fromIndex <= this.baseIndex) return;
    const cut = fromIndex - this.baseIndex - 1;
    if (cut < 0 || cut >= this.entries.length) return;
    this.entries.length = cut;
    if (this.wal) this.wal.rewriteSegment(this.entries);
  }

  sliceFrom(fromIndex, maxCount = 64) {
    if (fromIndex <= this.baseIndex) return null;
    const startOffset = fromIndex - this.baseIndex - 1;
    if (startOffset >= this.entries.length) return [];
    return this.entries.slice(startOffset, startOffset + maxCount);
  }

  compactTo(upToIndex, stateBytes, extraMeta = {}) {
    if (upToIndex <= this.baseIndex || upToIndex > this.lastIndex()) return false;
    const snapTerm = this.termAt(upToIndex);
    if (snapTerm === null) return false;
    const meta = { lastIncludedIndex: upToIndex, lastIncludedTerm: snapTerm, ...extraMeta };
    if (this.snapshotStore) this.snapshotStore.save(meta, stateBytes);
    this.snapshotMeta = meta;
    this.snapshotData = Buffer.isBuffer(stateBytes) ? stateBytes : Buffer.from(stateBytes);
    const keepStart = upToIndex - this.baseIndex;
    this.entries = keepStart < this.entries.length ? this.entries.slice(keepStart) : [];
    this.baseIndex = upToIndex;
    this.baseTerm = snapTerm;
    if (this.wal) this.wal.rewriteSegment(this.entries);
    return true;
  }


  installSnapshot(meta, data) {
    if (meta.lastIncludedIndex <= this.baseIndex) return false;
    if (this.snapshotStore) this.snapshotStore.save(meta, data);
    this.snapshotMeta = meta;
    this.snapshotData = Buffer.isBuffer(data) ? data : Buffer.from(data);
    const matchEntry = this.entryAt(meta.lastIncludedIndex);
    if (matchEntry && matchEntry.term === meta.lastIncludedTerm) {
      this.entries = this.entries.slice(meta.lastIncludedIndex - this.baseIndex);
    } else {
      this.entries = [];
    }
    this.baseIndex = meta.lastIncludedIndex;
    this.baseTerm = meta.lastIncludedTerm;
    if (this.wal) this.wal.rewriteSegment(this.entries);
    return true;
  }
}

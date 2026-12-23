// Replicated log cache backed by optional WAL & SnapshotStore
export class LogStore {
  constructor(wal = null, snapshotStore = null) {
    this.wal = wal;
    this.snapshotStore = snapshotStore;
    this.baseIndex = 0;
    this.baseTerm = 0;
    this.entries = [];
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

  sliceFrom(fromIndex, maxCount = 64) {
    if (fromIndex <= this.baseIndex) return null;
    const startOffset = fromIndex - this.baseIndex - 1;
    if (startOffset >= this.entries.length) return [];
    return this.entries.slice(startOffset, startOffset + maxCount);
  }
}

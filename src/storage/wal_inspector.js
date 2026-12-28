import fs from 'node:fs';
import { WriteAheadLog } from './wal.js';
import { SnapshotStore } from './snapshot.js';


export function inspectWalDirectory(dirPath) {
  if (!dirPath || !fs.existsSync(dirPath)) {
    throw new Error(`WAL directory not found: ${dirPath}`);
  }
  const wal = new WriteAheadLog(dirPath);
  const snapStore = new SnapshotStore(dirPath);
  try {
    const hardState = wal.readHardState();
    const scanned = wal.recoverAll();
    const snapshot = snapStore.load();
    return {
      dirPath,
      currentTerm: hardState.currentTerm,
      votedFor: hardState.votedFor,
      entryCount: scanned.entries.length,
      truncatedTail: scanned.truncated,
      firstIndex: scanned.entries.length > 0 ? scanned.entries[0].index : null,
      lastIndex: scanned.entries.length > 0 ? scanned.entries[scanned.entries.length - 1].index : null,
      snapshotIndex: snapshot ? snapshot.meta.lastIncludedIndex : null,
      snapshotTerm: snapshot ? snapshot.meta.lastIncludedTerm : null
    };
  } finally {
    wal.close();
  }
}

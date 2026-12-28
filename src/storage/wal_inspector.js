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


export function detectWalAnomalies(entries = []) {
  const anomalies = [];
  let prevIndex = 0;
  let prevTerm = 0;
  for (const ent of entries) {
    if (prevIndex > 0 && ent.index !== prevIndex + 1) {
      anomalies.push({ kind: 'index-gap', prevIndex, index: ent.index });
    }
    if (ent.term < prevTerm) {
      anomalies.push({ kind: 'term-regression', index: ent.index, prevTerm, term: ent.term });
    }
    prevIndex = ent.index;
    prevTerm = ent.term;
  }
  return anomalies;
}


export function formatWalReport(summary, anomalies = []) {
  const lines = [
    `WAL Directory : ${summary.dirPath}`,
    `HardState     : term=${summary.currentTerm}, votedFor=${summary.votedFor ?? 'none'}`,
    `Log Window    : entries=${summary.entryCount}, range=${summary.firstIndex ?? '-'}..${summary.lastIndex ?? '-'}`,
    `Snapshot      : index=${summary.snapshotIndex ?? 'none'}, term=${summary.snapshotTerm ?? 'none'}`,
    `Anomalies     : ${anomalies.length}`
  ];
  return lines.join('\n');
}

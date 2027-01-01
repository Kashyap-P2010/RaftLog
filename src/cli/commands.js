import fs from 'node:fs';
import { WriteAheadLog } from '../storage/wal.js';
import { SnapshotStore } from '../storage/snapshot.js';
import { parseCliArgs } from './args.js';


export function formatHelpText() {
  return [
    'RaftLog - Embedded Raft Consensus & Replicated Log Engine',
    '',
    'Commands:',
    '  verify <dir>            Validate WAL CRC32 frames and snapshot integrity',
    '  help                    Show command reference'
  ].join('\n');
}

export async function runVerifyCommand(dirPath) {
  if (!dirPath || !fs.existsSync(dirPath)) {
    return { ok: false, output: `Directory does not exist: ${dirPath || '(missing)'}` };
  }
  const wal = new WriteAheadLog(dirPath);
  const snapStore = new SnapshotStore(dirPath);
  try {
    const hs = wal.readHardState();
    const scanned = wal.recoverAll();
    const snap = snapStore.load();
    return {
      ok: true,
      output: JSON.stringify({
        dir: dirPath,
        currentTerm: hs.currentTerm,
        votedFor: hs.votedFor,
        walEntries: scanned.entries.length,
        walTruncated: scanned.truncated,
        snapshotIndex: snap ? snap.meta.lastIncludedIndex : null
      }, null, 2)
    };
  } finally {
    wal.close();
  }
}

export async function runCli(argv = []) {
  const { command, rest, flags } = parseCliArgs(argv);
  if (flags.help || command === 'help') {
    return { ok: true, output: formatHelpText() };
  }
  if (command === 'verify') {
    return runVerifyCommand(rest[0]);
  }
  return { ok: false, output: `Unknown command '${command}'. Run 'raftlog help'.` };
}

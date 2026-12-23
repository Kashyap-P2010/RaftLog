import fs from 'node:fs';
import path from 'node:path';
import { encodeLogRecord, scanLogBuffer } from './codec.js';


function atomicWriteJson(filePath, obj) {
  const dir = path.dirname(filePath);
  const tmp = path.join(dir, `.${path.basename(filePath)}.tmp.${process.pid}`);
  const fd = fs.openSync(tmp, 'w');
  try {
    fs.writeFileSync(fd, JSON.stringify(obj, null, 2) + '\n');
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  fs.renameSync(tmp, filePath);
}

export class WriteAheadLog {
  constructor(dirPath, opts = {}) {
    this.dirPath = dirPath;
    this.metaPath = path.join(dirPath, 'hardstate.json');
    this.logPath = path.join(dirPath, 'raft.wal');
    this.syncOnWrite = opts.syncOnWrite ?? true;
    fs.mkdirSync(dirPath, { recursive: true });
    this._fd = fs.openSync(this.logPath, 'a+');
  }

  readHardState() {
    if (!fs.existsSync(this.metaPath)) {
      return { currentTerm: 0, votedFor: null };
    }
    const raw = fs.readFileSync(this.metaPath, 'utf8');
    const parsed = JSON.parse(raw);
    return {
      currentTerm: parsed.currentTerm >>> 0,
      votedFor: parsed.votedFor ?? null
    };
  }

  saveHardState(currentTerm, votedFor) {
    atomicWriteJson(this.metaPath, {
      currentTerm: currentTerm >>> 0,
      votedFor: votedFor ?? null
    });
  }

  appendEntries(entries) {
    if (!entries || entries.length === 0) return 0;
    const chunks = entries.map((e) => encodeLogRecord(e));
    const batch = Buffer.concat(chunks);
    fs.writeSync(this._fd, batch, 0, batch.length);
    if (this.syncOnWrite) fs.fsyncSync(this._fd);
    return entries.length;
  }

  recoverAll() {
    const raw = fs.existsSync(this.logPath) ? fs.readFileSync(this.logPath) : Buffer.alloc(0);
    const scanned = scanLogBuffer(raw);
    if (scanned.truncated) {
      this.close();
      fs.truncateSync(this.logPath, scanned.validBytes);
      this._fd = fs.openSync(this.logPath, 'a+');
    }
    return scanned;
  }

  close() {
    if (this._fd !== null) {
      fs.closeSync(this._fd);
      this._fd = null;
    }
  }
}

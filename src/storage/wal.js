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
    this._bytesWritten = fs.statSync(this.logPath).size;
  }

  readHardState() {
    if (!fs.existsSync(this.metaPath)) {
      return { currentTerm: 0, votedFor: null };
    }
    const parsed = JSON.parse(fs.readFileSync(this.metaPath, 'utf8'));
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
    const batch = Buffer.concat(entries.map((e) => encodeLogRecord(e)));
    fs.writeSync(this._fd, batch, 0, batch.length);
    if (this.syncOnWrite) fs.fsyncSync(this._fd);
    this._bytesWritten += batch.length;
    return entries.length;
  }

  recoverAll() {
    const raw = fs.existsSync(this.logPath) ? fs.readFileSync(this.logPath) : Buffer.alloc(0);
    const scanned = scanLogBuffer(raw);
    if (scanned.truncated) {
      this.close();
      fs.truncateSync(this.logPath, scanned.validBytes);
      this._fd = fs.openSync(this.logPath, 'a+');
      this._bytesWritten = scanned.validBytes;
    }
    return scanned;
  }

  rewriteSegment(entries) {
    this.close();
    const tmp = `${this.logPath}.rewrite.${process.pid}`;
    const chunks = entries.map((e) => encodeLogRecord(e));
    const data = chunks.length ? Buffer.concat(chunks) : Buffer.alloc(0);
    const fd = fs.openSync(tmp, 'w');
    try {
      if (data.length > 0) fs.writeSync(fd, data, 0, data.length);
      if (this.syncOnWrite) fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
    fs.renameSync(tmp, this.logPath);
    this._fd = fs.openSync(this.logPath, 'a+');
    this._bytesWritten = data.length;
  }

  stats() {
    return {
      logPath: this.logPath,
      bytesWritten: this._bytesWritten,
      hardStateExists: fs.existsSync(this.metaPath)
    };
  }

  close() {
    if (this._fd !== null) {
      fs.closeSync(this._fd);
      this._fd = null;
    }
  }
}

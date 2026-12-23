import fs from 'node:fs';
import path from 'node:path';
import { crc32, verifyCrc32 } from './crc.js';

const SNAP_MAGIC = 0x5246534e; // 'RFSN'


export class SnapshotStore {
  constructor(dirPath) {
    this.dirPath = dirPath;
    this.snapPath = path.join(dirPath, 'snapshot.bin');
    fs.mkdirSync(dirPath, { recursive: true });
  }

  hasSnapshot() {
    return fs.existsSync(this.snapPath);
  }

  save(meta, stateBytes) {
    const metaBuf = Buffer.from(JSON.stringify(meta), 'utf8');
    const dataBuf = Buffer.isBuffer(stateBytes) ? stateBytes : Buffer.from(stateBytes);
    const bodyLen = 8 + metaBuf.length + dataBuf.length;
    if (bodyLen > 64 * 1024 * 1024) throw new Error('Snapshot exceeds maximum size limit');

    const out = Buffer.allocUnsafe(bodyLen + 4);
    out.writeUInt32BE(SNAP_MAGIC, 0);
    out.writeUInt32BE(metaBuf.length, 4);
    metaBuf.copy(out, 8);
    dataBuf.copy(out, 8 + metaBuf.length);
    out.writeUInt32BE(crc32(out.subarray(0, bodyLen)), bodyLen);

    const tmp = `${this.snapPath}.tmp.${process.pid}`;
    const fd = fs.openSync(tmp, 'w');
    try {
      fs.writeSync(fd, out, 0, out.length);
      fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
    fs.renameSync(tmp, this.snapPath);
    return out.length;
  }

  load() {
    if (!fs.existsSync(this.snapPath)) return null;
    const raw = fs.readFileSync(this.snapPath);
    if (raw.length < 12) throw new Error('Snapshot file truncated');
    const bodyLen = raw.length - 4;
    if (raw.readUInt32BE(0) !== SNAP_MAGIC) throw new Error('Invalid snapshot magic header');
    if (!verifyCrc32(raw.subarray(0, bodyLen), raw.readUInt32BE(bodyLen))) {
      throw new Error('Snapshot CRC32 verification failed');
    }
    const metaLen = raw.readUInt32BE(4);
    if (8 + metaLen > bodyLen) throw new Error('Corrupt snapshot metadata length');
    const meta = JSON.parse(raw.subarray(8, 8 + metaLen).toString('utf8'));
    const data = raw.subarray(8 + metaLen, bodyLen);
    return { meta, data };
  }
}


export function sliceSnapshotChunks(dataBuf, chunkSize = 4096) {
  const step = Math.max(64, chunkSize);
  const chunks = [];
  for (let off = 0; off < dataBuf.length; off += step) {
    const end = Math.min(dataBuf.length, off + step);
    chunks.push({ offset: off, data: dataBuf.subarray(off, end), done: end >= dataBuf.length });
  }
  if (chunks.length === 0) {
    chunks.push({ offset: 0, data: Buffer.alloc(0), done: true });
  }
  return chunks;
}

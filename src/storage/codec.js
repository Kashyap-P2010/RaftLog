import { crc32, verifyCrc32 } from './crc.js';

// Binary log frame layout: [totalLen:u32][crc32:u32][kind:u8][term:u32][index:u32][payload]
export const RECORD_HEADER_SIZE = 17;
export const MAX_RECORD_BYTES = 8 * 1024 * 1024;
export const KIND_COMMAND = 1;
export const KIND_NOOP = 2;
export const KIND_CONFIG = 3;

export function encodeLogRecord(entry) {
  const body = Buffer.from(JSON.stringify(entry.command ?? null), 'utf8');
  if (RECORD_HEADER_SIZE + body.length > MAX_RECORD_BYTES) {
    throw new Error(`Log entry exceeds ${MAX_RECORD_BYTES} bytes limit`);
  }
  const totalLen = RECORD_HEADER_SIZE + body.length;
  const buf = Buffer.allocUnsafe(totalLen);
  buf.writeUInt32BE(totalLen, 0);
  buf.writeUInt8(entry.kind ?? KIND_COMMAND, 8);
  buf.writeUInt32BE(entry.term >>> 0, 9);
  buf.writeUInt32BE(entry.index >>> 0, 13);
  body.copy(buf, RECORD_HEADER_SIZE);
  buf.writeUInt32BE(crc32(buf.subarray(8)), 4);
  return buf;
}

export function decodeLogRecord(buf, offset = 0) {
  if (buf.length - offset < RECORD_HEADER_SIZE) {
    return { status: 'truncated', bytesRead: 0 };
  }
  const totalLen = buf.readUInt32BE(offset);
  if (totalLen < RECORD_HEADER_SIZE || totalLen > MAX_RECORD_BYTES) {
    return { status: 'corrupt', bytesRead: 0 };
  }
  if (offset + totalLen > buf.length) {
    return { status: 'truncated', bytesRead: 0 };
  }
  const expectedCrc = buf.readUInt32BE(offset + 4);
  const frameSlice = buf.subarray(offset + 8, offset + totalLen);
  if (!verifyCrc32(frameSlice, expectedCrc)) {
    return { status: 'corrupt', bytesRead: totalLen };
  }
  const kind = buf.readUInt8(offset + 8);
  const term = buf.readUInt32BE(offset + 9);
  const index = buf.readUInt32BE(offset + 13);
  let command;
  try {
    command = JSON.parse(buf.subarray(offset + RECORD_HEADER_SIZE, offset + totalLen).toString('utf8'));
  } catch {
    return { status: 'corrupt', bytesRead: totalLen };
  }
  return { status: 'ok', bytesRead: totalLen, entry: { index, term, kind, command } };
}

export function scanLogBuffer(buf) {
  const entries = [];
  let offset = 0;
  let validBytes = 0;
  while (offset < buf.length) {
    const res = decodeLogRecord(buf, offset);
    if (res.status !== 'ok') break;
    entries.push(res.entry);
    offset += res.bytesRead;
    validBytes = offset;
  }
  return { entries, validBytes, truncated: offset < buf.length };
}

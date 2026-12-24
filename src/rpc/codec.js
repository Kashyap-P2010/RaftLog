// RPC envelope constructors and TCP length-prefixed framing with Snapshot/PreVote support
export const RPC_TYPES = {
  REQUEST_VOTE: 'RequestVote',
  REQUEST_VOTE_REPLY: 'RequestVoteReply',
  PRE_VOTE: 'PreVote',
  PRE_VOTE_REPLY: 'PreVoteReply',
  APPEND_ENTRIES: 'AppendEntries',
  APPEND_ENTRIES_REPLY: 'AppendEntriesReply',
  INSTALL_SNAPSHOT: 'InstallSnapshot',
  INSTALL_SNAPSHOT_REPLY: 'InstallSnapshotReply'
};

export const MAX_RPC_FRAME_BYTES = 16 * 1024 * 1024;

export function createRpc(type, payload = {}) {
  return { type, ...payload };
}

export function encodeRpcFrame(msg) {
  const json = Buffer.from(JSON.stringify(msg), 'utf8');
  if (json.length > MAX_RPC_FRAME_BYTES) {
    throw new Error(`RPC frame exceeds max limit of ${MAX_RPC_FRAME_BYTES} bytes`);
  }
  const out = Buffer.allocUnsafe(4 + json.length);
  out.writeUInt32BE(json.length, 0);
  json.copy(out, 4);
  return out;
}

export class FrameDecoder {
  constructor(maxBytes = MAX_RPC_FRAME_BYTES) {
    this.maxBytes = maxBytes;
    this.chunks = [];
    this.totalLen = 0;
  }

  push(chunk) {
    if (!chunk || chunk.length === 0) return [];
    this.chunks.push(chunk);
    this.totalLen += chunk.length;
    if (this.chunks.length > 1) {
      this.chunks = [Buffer.concat(this.chunks, this.totalLen)];
    }
    const frames = [];
    let active = this.chunks[0];
    let pos = 0;
    while (active.length - pos >= 4) {
      const len = active.readUInt32BE(pos);
      if (len === 0 || len > this.maxBytes) {
        throw new Error(`Invalid RPC frame length ${len}`);
      }
      if (active.length - pos < 4 + len) break;
      const slice = active.subarray(pos + 4, pos + 4 + len).toString('utf8');
      pos += 4 + len;
      frames.push(JSON.parse(slice));
    }
    if (pos > 0) {
      const rem = active.subarray(pos);
      this.chunks = rem.length > 0 ? [Buffer.from(rem)] : [];
      this.totalLen = rem.length;
    }
    return frames;
  }
}


export function estimateRpcBytes(msg) {
  return Buffer.byteLength(JSON.stringify(msg), 'utf8') + 4;
}

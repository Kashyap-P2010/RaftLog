// RPC envelope constructors and TCP length-prefixed framing
export const RPC_TYPES = {
  REQUEST_VOTE: 'RequestVote',
  REQUEST_VOTE_REPLY: 'RequestVoteReply',
  APPEND_ENTRIES: 'AppendEntries',
  APPEND_ENTRIES_REPLY: 'AppendEntriesReply'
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
    this.buf = Buffer.alloc(0);
  }

  push(chunk) {
    this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]);
    const frames = [];
    while (this.buf.length >= 4) {
      const len = this.buf.readUInt32BE(0);
      if (len > this.maxBytes) {
        throw new Error(`Incoming RPC frame ${len} exceeds maxBytes ${this.maxBytes}`);
      }
      if (this.buf.length < 4 + len) break;
      const body = this.buf.subarray(4, 4 + len).toString('utf8');
      this.buf = this.buf.subarray(4 + len);
      frames.push(JSON.parse(body));
    }
    return frames;
  }
}

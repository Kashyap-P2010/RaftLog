import { SnapshotStore } from '../storage/snapshot.js';


export class SnapshotTransferSession {
  constructor(meta, opts = {}) {
    if (!meta || typeof meta.lastIncludedIndex !== 'number') {
      throw new Error('SnapshotTransferSession requires valid snapshot metadata');
    }
    this.meta = { ...meta };
    this.maxTotalBytes = opts.maxTotalBytes || 16 * 1024 * 1024;
    this.expectedOffset = 0;
    this.chunks = [];
    this.completed = false;
    this.aborted = false;
    this.abortReason = null;
  }

  receiveChunk(chunk) {
    if (this.aborted) {
      return { accepted: false, reason: 'session-aborted', expectedOffset: this.expectedOffset };
    }
    if (this.completed) {
      return { accepted: false, reason: 'already-complete', expectedOffset: this.expectedOffset };
    }
    if (!chunk || typeof chunk.offset !== 'number' || !Buffer.isBuffer(chunk.data)) {
      return { accepted: false, reason: 'malformed-chunk', expectedOffset: this.expectedOffset };
    }
    if (chunk.offset < this.expectedOffset) {
      return { accepted: true, duplicate: true, expectedOffset: this.expectedOffset };
    }
    if (chunk.offset > this.expectedOffset) {
      return { accepted: false, reason: 'offset-gap', expectedOffset: this.expectedOffset };
    }
    const nextOffset = this.expectedOffset + chunk.data.length;
    if (nextOffset > this.maxTotalBytes) {
      this.abort('max-snapshot-size-exceeded');
      return { accepted: false, reason: 'size-limit', expectedOffset: this.expectedOffset };
    }
    this.chunks.push(Buffer.from(chunk.data));
    this.expectedOffset = nextOffset;
    if (chunk.done) {
      this.completed = true;
    }
    return {
      accepted: true,
      duplicate: false,
      expectedOffset: this.expectedOffset,
      done: this.completed
    };
  }

  receivedBytes() {
    return this.expectedOffset;
  }

  progressRatio(declaredTotalBytes) {
    if (!declaredTotalBytes || declaredTotalBytes <= 0) {
      return this.completed ? 1 : 0;
    }
    return Math.min(1, this.expectedOffset / declaredTotalBytes);
  }

  abort(reason = 'cancelled') {
    this.aborted = true;
    this.abortReason = reason;
    this.chunks = [];
  }

  reassemble() {
    if (this.aborted || !this.completed) {
      return null;
    }
    return {
      meta: { ...this.meta },
      data: Buffer.concat(this.chunks)
    };
  }

  commitToStore(dirPath) {
    const assembled = this.reassemble();
    if (!assembled) {
      throw new Error('Cannot commit incomplete or aborted snapshot transfer');
    }
    const store = new SnapshotStore(dirPath);
    const written = store.save(assembled.meta, assembled.data);
    return { writtenBytes: written, meta: assembled.meta };
  }
}

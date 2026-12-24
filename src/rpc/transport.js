
import net from 'node:net';
import { encodeRpcFrame, FrameDecoder, MAX_RPC_FRAME_BYTES } from './codec.js';


export class TcpTransport {
  constructor(nodeId, peerMap = {}, opts = {}) {
    this.nodeId = nodeId;
    this.peerMap = new Map(Object.entries(peerMap));
    this.maxFrameBytes = opts.maxFrameBytes || MAX_RPC_FRAME_BYTES;
    this.timeoutMs = opts.timeoutMs || 2000;
    this.handler = null;
    this.server = null;
    this.sockets = new Set();
    this.errorCount = 0;
  }

  register(nodeId, onMessage) {
    this.nodeId = nodeId;
    this.handler = onMessage;
  }

  listen(port = 0, host = '127.0.0.1', onMessage) {
    if (onMessage) this.handler = onMessage;
    return new Promise((resolve, reject) => {
      const srv = net.createServer((sock) => {
        this.sockets.add(sock);
        sock.setTimeout(this.timeoutMs);
        const decoder = new FrameDecoder(this.maxFrameBytes);
        sock.on('data', (chunk) => {
          try {
            const msgs = decoder.push(chunk);
            for (const env of msgs) {
              if (this.handler) this.handler(env.fromId, env.msg);
            }
          } catch {
            this.errorCount += 1;
            sock.destroy();
          }
        });
        sock.on('timeout', () => sock.destroy());
        sock.on('error', () => { this.errorCount += 1; });
        sock.on('close', () => this.sockets.delete(sock));
      });
      srv.once('error', reject);
      srv.listen(port, host, () => {
        this.server = srv;
        resolve(srv.address());
      });
    });
  }

  send(fromId, toId, msg) {
    const addr = this.peerMap.get(toId);
    if (!addr) return false;
    const frame = encodeRpcFrame({ fromId, msg });
    const sock = net.createConnection({ host: addr.host || '127.0.0.1', port: addr.port });
    sock.setTimeout(this.timeoutMs);
    this.sockets.add(sock);
    sock.on('connect', () => {
      sock.end(frame);
    });
    sock.on('timeout', () => sock.destroy());
    sock.on('error', () => { this.errorCount += 1; });
    sock.on('close', () => this.sockets.delete(sock));
    return true;
  }

  close() {
    for (const sock of this.sockets) sock.destroy();
    this.sockets.clear();
    if (!this.server) return Promise.resolve();
    const srv = this.server;
    this.server = null;
    return new Promise((resolve) => srv.close(resolve));
  }
}


// Deterministic in-memory RPC transport with partition and packet fault simulation
export class InMemoryNetwork {
  constructor(opts = {}) {
    this.handlers = new Map();
    this.blockedLinks = new Set();
    this.queue = [];
    this.dropRate = opts.dropRate || 0;
    this.minDelayTicks = opts.minDelayTicks ?? 1;
    this.maxDelayTicks = opts.maxDelayTicks ?? 1;
    this._seed = (opts.seed ?? 42) >>> 0;
    this.tickClock = 0;
    this.stats = { sent: 0, delivered: 0, dropped: 0, partitioned: 0 };
  }

  _rand() {
    this._seed = (Math.imul(1664525, this._seed) + 1013904223) >>> 0;
    return this._seed / 0x100000000;
  }

  register(nodeId, onMessage) {
    this.handlers.set(nodeId, onMessage);
  }

  unregister(nodeId) {
    this.handlers.delete(nodeId);
  }

  _linkKey(a, b) {
    return `${a}->${b}`;
  }

  blockLink(fromId, toId, bidirectional = true) {
    this.blockedLinks.add(this._linkKey(fromId, toId));
    if (bidirectional) this.blockedLinks.add(this._linkKey(toId, fromId));
  }

  isolate(nodeId) {
    for (const id of this.handlers.keys()) {
      if (id !== nodeId) this.blockLink(nodeId, id, true);
    }
  }

  partition(groupA, groupB) {
    for (const a of groupA) {
      for (const b of groupB) {
        this.blockLink(a, b, true);
      }
    }
  }

  heal() {
    this.blockedLinks.clear();
  }

  send(fromId, toId, msg) {
    this.stats.sent += 1;
    if (!this.handlers.has(toId)) {
      this.stats.dropped += 1;
      return false;
    }
    if (this.blockedLinks.has(this._linkKey(fromId, toId))) {
      this.stats.partitioned += 1;
      return false;
    }
    if (this.dropRate > 0 && this._rand() < this.dropRate) {
      this.stats.dropped += 1;
      return false;
    }
    const span = Math.max(0, this.maxDelayTicks - this.minDelayTicks);
    const delay = this.minDelayTicks + (span > 0 ? Math.floor(this._rand() * (span + 1)) : 0);
    this.queue.push({
      fromId,
      toId,
      msg: structuredClone(msg),
      deliverAt: this.tickClock + delay
    });
    return true;
  }

  step() {
    this.tickClock += 1;
    const ready = [];
    const pending = [];
    for (const item of this.queue) {
      if (item.deliverAt <= this.tickClock) ready.push(item);
      else pending.push(item);
    }
    this.queue = pending;
    for (const item of ready) {
      if (this.blockedLinks.has(this._linkKey(item.fromId, item.toId))) {
        this.stats.partitioned += 1;
        continue;
      }
      const fn = this.handlers.get(item.toId);
      if (fn) {
        this.stats.delivered += 1;
        fn(item.fromId, item.msg);
      }
    }
    return ready.length;
  }
}


export function createClusterNetwork(opts = {}) {
  return new InMemoryNetwork(opts);
}

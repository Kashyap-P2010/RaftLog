export function crc32(input: string | Uint8Array, seed?: number): number;
export function crc32Hex(input: string | Uint8Array): string;
export function verifyCrc32(payload: string | Uint8Array, expected: number | string): boolean;

export const RECORD_HEADER_SIZE: number;
export const MAX_RECORD_BYTES: number;
export const KIND_COMMAND: number;
export const KIND_NOOP: number;
export const KIND_CONFIG: number;
export function encodeLogRecord(entry: { index: number; term: number; kind?: number; command?: unknown }): Buffer;
export function decodeLogRecord(buf: Buffer, offset?: number): { status: string; bytesRead: number; entry?: Record<string, unknown> };
export function scanLogBuffer(buf: Buffer): { entries: Array<Record<string, unknown>>; validBytes: number; truncated: boolean };

export class WriteAheadLog {
  constructor(dirPath: string, opts?: { syncOnWrite?: boolean });
  readHardState(): { currentTerm: number; votedFor: string | null };
  saveHardState(currentTerm: number, votedFor: string | null): void;
  appendEntries(entries: Array<Record<string, unknown>>): number;
  recoverAll(): { entries: Array<Record<string, unknown>>; validBytes: number; truncated: boolean };
  rewriteSegment(entries: Array<Record<string, unknown>>): void;
  stats(): Record<string, unknown>;
  close(): void;
}

export class SnapshotStore {
  constructor(dirPath: string);
  hasSnapshot(): boolean;
  save(meta: Record<string, unknown>, stateBytes: Buffer | string): number;
  load(): { meta: Record<string, unknown>; data: Buffer } | null;
}
export function sliceSnapshotChunks(dataBuf: Buffer, chunkSize?: number): Array<{ offset: number; data: Buffer; done: boolean }>;

export class LogStore {
  constructor(wal?: WriteAheadLog | null, snapshotStore?: SnapshotStore | null);
  recover(): void;
  lastIndex(): number;
  lastTerm(): number;
  termAt(index: number): number | null;
  entryAt(index: number): Record<string, unknown> | null;
  append(newEntries: Array<Record<string, unknown>>): void;
  truncateFrom(fromIndex: number): void;
  sliceFrom(fromIndex: number, maxCount?: number): Array<Record<string, unknown>> | null;
  compactTo(upToIndex: number, stateBytes: Buffer | string, extraMeta?: Record<string, unknown>): boolean;
  installSnapshot(meta: { lastIncludedIndex: number; lastIncludedTerm: number }, data: Buffer): boolean;
}

export const RPC_TYPES: Record<string, string>;
export const MAX_RPC_FRAME_BYTES: number;
export function createRpc(type: string, payload?: Record<string, unknown>): Record<string, unknown>;
export function encodeRpcFrame(msg: Record<string, unknown>): Buffer;
export class FrameDecoder {
  constructor(maxBytes?: number);
  push(chunk: Buffer): Array<Record<string, unknown>>;
}
export function estimateRpcBytes(msg: Record<string, unknown>): number;

export class InMemoryNetwork {
  constructor(opts?: { dropRate?: number; minDelayTicks?: number; maxDelayTicks?: number; seed?: number });
  register(nodeId: string, onMessage: (from: string, msg: Record<string, unknown>) => void): void;
  unregister(nodeId: string): void;
  blockLink(fromId: string, toId: string, bidirectional?: boolean): void;
  isolate(nodeId: string): void;
  partition(groupA: string[], groupB: string[]): void;
  heal(): void;
  send(fromId: string, toId: string, msg: Record<string, unknown>): boolean;
  step(): number;
}
export function createClusterNetwork(opts?: Record<string, unknown>): InMemoryNetwork;


export class TcpTransport {
  constructor(nodeId: string, peerMap?: Record<string, { host?: string; port: number }>, opts?: { maxFrameBytes?: number; timeoutMs?: number });
  register(nodeId: string, onMessage: (from: string, msg: Record<string, unknown>) => void): void;
  listen(port?: number, host?: string, onMessage?: (from: string, msg: Record<string, unknown>) => void): Promise<Record<string, unknown>>;
  send(fromId: string, toId: string, msg: Record<string, unknown>): boolean;
  close(): Promise<void>;
}

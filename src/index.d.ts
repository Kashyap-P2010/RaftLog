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

export function isLogUpToDate(candLastTerm: number, candLastIndex: number, myLastTerm: number, myLastIndex: number): boolean;
export function evaluateVoteRequest(nodeState: Record<string, unknown>, logStore: LogStore, req: Record<string, unknown>): Record<string, unknown>;
export function buildVoteRequest(nodeId: string, term: number, logStore: LogStore): Record<string, unknown>;
export function evaluatePreVoteRequest(nodeState: Record<string, unknown>, logStore: LogStore, req: Record<string, unknown>, leaderLeaseActive?: boolean): Record<string, unknown>;
export function buildPreVoteRequest(nodeId: string, nextTerm: number, logStore: LogStore): Record<string, unknown>;
export function quorumSize(memberCount: number): number;


export function initLeaderReplication(peers: string[], lastLogIndex: number): { nextIndex: Map<string, number>; matchIndex: Map<string, number> };
export function advanceCommitIndex(matchIndexMap: Map<string, number>, leaderId: string, allMembers: string[], currentTerm: number, logStore: LogStore, prevCommit: number): number;
export function handleAppendEntries(nodeState: Record<string, unknown>, logStore: LogStore, req: Record<string, unknown>): Record<string, unknown>;
export function resolveConflictNextIndex(logStore: LogStore, prevNext: number, reply: Record<string, unknown>): number;

export class KvStateMachine {
  apply(entry: Record<string, unknown>): { applied: boolean; duplicate?: boolean; value?: unknown };
  get(key: string): unknown;
  keys(): string[];
  snapshot(): Buffer;
  restore(buf: Buffer | string): void;
}

export const ROLES: Record<string, string>;
export class RaftNode {
  constructor(id: string, peers: string[], transport: InMemoryNetwork | TcpTransport, opts?: Record<string, unknown>);
  tick(): void;
  propose(command: Record<string, unknown>): Promise<Record<string, unknown>>;
  proposeMembershipChange(action: 'add' | 'remove', nodeId: string): Promise<Record<string, unknown>>;
  readLinearizable(key: string): Promise<Record<string, unknown>>;
  getDiagnostics(): Record<string, unknown>;
  compactState(upToIndex?: number): boolean;
  crash(): void;
  restart(): void;
  handleMessage(fromId: string, msg: Record<string, unknown>): void;
}

export class ReadIndexTracker {
  constructor(maxPending?: number);
  size(): number;
  enqueue(readIndex: number, voterIds: string[], leaderId: string): { reqId: number | null; immediate: boolean; promise: Promise<Record<string, unknown>> };
  recordHeartbeatAck(fromId: string, maxReqId: number, currentTerm: number, requestTerm: number, lastApplied?: number): number;
  advanceApplied(lastApplied: number): number;
  abortAll(reason?: string): void;
}

export class ClusterMembership {
  constructor(initialVoters?: string[], learners?: string[]);
  isJoint(): boolean;
  beginJoint(targetVoters: string[]): void;
  commitJoint(): boolean;
  allReplicationTargets(selfId: string): string[];
  addLearner(nodeId: string): boolean;
  hasQuorum(ackSet: Set<string>): boolean;
}
export function isLearnerCaughtUp(learnerMatchIdx: number, leaderLastIdx: number, maxLagEntries?: number): boolean;
export function promoteReadyLearner(membership: ClusterMembership, nodeId: string, learnerMatchIdx: number, leaderLastIdx: number, maxLag?: number): boolean;

export class ClusterSimulator {
  constructor(nodeCount?: number, opts?: Record<string, unknown>);
  step(ticks?: number): void;
  findLeader(): RaftNode | null;
  waitForLeader(maxTicks?: number): RaftNode | null;
  submitAndWait(command: Record<string, unknown>, maxTicks?: number): Promise<Record<string, unknown>>;
  crashNode(nodeId: string): boolean;
  restartNode(nodeId: string): boolean;
  isolateNode(nodeId: string): void;
  healNetwork(): void;
  checkStateMachineSafety(): { ok: boolean; error?: string };
  checkLogMatching(): { ok: boolean; error?: string };
  snapshotStatus(): Array<Record<string, unknown>>;
  close(): void;
}

export class ClusterMetrics {
  recordProposal(ok: boolean, elapsedMs: number): void;
  percentile(p: number): number;
  totalElections(sim: ClusterSimulator): number;
  summary(sim: ClusterSimulator): Record<string, unknown>;
}
export function computeThroughput(count: number, elapsedMs: number): number;
export class ChaosRunner {
  constructor(simulator: ClusterSimulator, seed?: number);
  verifyAllInvariants(): { ok: boolean; error?: string };
  runRounds(rounds?: number): Promise<{ rounds: number; committed: number; events: number; safetyOk: boolean }>;
}
export function runChaosSmoke(ClusterSimClass: typeof ClusterSimulator, nodeCount?: number, rounds?: number, seed?: number): Promise<{ rounds: number; committed: number; events: number; safetyOk: boolean }>;

export class LiveTcpCluster {
  constructor(nodeCount?: number, opts?: Record<string, unknown>);
  start(): Promise<Record<string, { host: string; port: number }>>;
  findLeader(): RaftNode | null;
  waitForLeader(maxTicks?: number, tickWaitMs?: number): Promise<RaftNode | null>;
  submitAndWait(command: Record<string, unknown>, maxTicks?: number, tickWaitMs?: number): Promise<Record<string, unknown>>;
  statusSummary(): Array<Record<string, unknown>>;
  close(): Promise<void>;
}
export function verifyTcpClusterQuorum(nodeCount?: number): Promise<{ ok: boolean; leaderId?: string; term?: number; nodes?: Array<Record<string, unknown>>; error?: string }>;


export class LeaderLease {
  constructor(opts?: { leaseDurationTicks?: number; clockSkewTolerance?: number });
  renew(currentTick: number, currentTerm: number, ackedPeers: number, quorumCount: number): boolean;
  isValid(currentTick: number, currentTerm: number): boolean;
  invalidate(): void;
}
export function remainingLeaseTicks(lease: LeaderLease, currentTick: number, currentTerm: number): number;
export function createAdaptiveLease(electionTimeoutTicks: number): LeaderLease;

export function inspectWalDirectory(dirPath: string): Record<string, unknown>;
export function detectWalAnomalies(entries?: Array<Record<string, unknown>>): Array<Record<string, unknown>>;
export function formatWalReport(summary: Record<string, unknown>, anomalies?: Array<Record<string, unknown>>): string;

export class CompactionPolicy {
  constructor(opts?: { maxPendingEntries?: number; maxWalBytes?: number; minRetainEntries?: number });
  shouldCompact(node: RaftNode): boolean;
  targetCompactIndex(node: RaftNode): number;
}
export function runCompactionPass(node: RaftNode, policy: CompactionPolicy): { compacted: boolean; targetIndex: number };
export function summarizeLogRetention(logStore: LogStore): Record<string, unknown>;

export class ClusterHealthMonitor {
  constructor(opts?: { maxReplicationLag?: number; maxElectionsPerWindow?: number });
  inspect(sim: ClusterSimulator): Record<string, unknown>;
}
export function assertClusterQuorumHealthy(sim: ClusterSimulator): Record<string, unknown>;

export function parseCliArgs(argv?: string[]): { command: string; rest: string[]; flags: Record<string, string | boolean> };
export function parseIntFlag(flags: Record<string, string | boolean>, name: string, fallback: number, minVal?: number, maxVal?: number): number;
export function hasFlag(flags: Record<string, string | boolean>, name: string): boolean;
export function formatClusterTable(rows: Array<Record<string, unknown>>): string;
export function formatMetricsLine(summary: Record<string, unknown>): string;
export function formatScenarioBanner(title: string): string;
export function formatHelpText(): string;
export function runVerifyCommand(dirPath: string): Promise<{ ok: boolean; output: string }>;
export function runBenchCommand(flags?: Record<string, string | boolean>): Promise<{ ok: boolean; output: string }>;
export function runChaosCommand(flags?: Record<string, string | boolean>): Promise<{ ok: boolean; output: string }>;
export function runCli(argv?: string[]): Promise<{ ok: boolean; output: string }>;

export class SnapshotTransferSession {
  constructor(meta: { lastIncludedIndex: number; lastIncludedTerm: number }, opts?: { maxTotalBytes?: number });
  receiveChunk(chunk: { offset: number; data: Buffer; done?: boolean }): Record<string, unknown>;
  receivedBytes(): number;
  progressRatio(declaredTotalBytes: number): number;
  abort(reason?: string): void;
  reassemble(): { meta: Record<string, unknown>; data: Buffer } | null;
  commitToStore(dirPath: string): { writtenBytes: number; meta: Record<string, unknown> };
}

export class SnapshotTransferManager {
  constructor(opts?: { chunkSize?: number; maxRetries?: number });
  beginForPeer(peerId: string, lastIncludedIndex: number, totalBytes: number): Record<string, unknown>;
  nextChunkFor(peerId: string, chunks: Array<{ offset: number; data: Buffer; done: boolean }>): Record<string, unknown> | null;
  ackChunk(peerId: string, chunkBytes: number, isDone: boolean): Record<string, unknown> | null;
  recordRetry(peerId: string): { exhausted: boolean; retries: number };
  activePeers(): string[];
}

export class ClusterCheckpointStore {
  constructor(baseDir: string);
  exportCluster(sim: ClusterSimulator, label?: string): { path: string; fileName: string; checksum: string; nodeCount: number };
  loadCheckpoint(filePath: string): Record<string, unknown>;
  listCheckpoints(): Array<{ name: string; path: string; sizeBytes: number }>;
  verifyCheckpointFile(filePath: string): { valid: boolean; reason?: string; checkpoint?: Record<string, unknown> };
}
export function summarizeCheckpointDiff(ckptA: Record<string, unknown>, ckptB: Record<string, unknown>): Record<string, unknown>;
export const DEFAULT_CLUSTER_CONFIG: Record<string, unknown>;
export function validateClusterConfig(raw?: Record<string, unknown>): { ok: boolean; errors: string[]; config: Record<string, unknown> };
export function createElectionSchedule(nodeIds: string[], baseTicks?: number, staggerTicks?: number): Map<string, number>;
export function calculateReplicationWindow(cfg: Record<string, unknown>, tickDurationMs?: number): Record<string, number>;
export function formatConfigSummary(cfg: Record<string, unknown>): string;


export const RAFTLOG_PROTOCOL_VERSION: number;

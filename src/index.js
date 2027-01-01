export { crc32, crc32Hex, verifyCrc32 } from './storage/crc.js';
export {
  RECORD_HEADER_SIZE,
  MAX_RECORD_BYTES,
  KIND_COMMAND,
  KIND_NOOP,
  KIND_CONFIG,
  encodeLogRecord,
  decodeLogRecord,
  scanLogBuffer
} from './storage/codec.js';
export { WriteAheadLog } from './storage/wal.js';
export { SnapshotStore, sliceSnapshotChunks } from './storage/snapshot.js';
export { LogStore } from './storage/log_store.js';

export { RPC_TYPES, MAX_RPC_FRAME_BYTES, createRpc, encodeRpcFrame, FrameDecoder, estimateRpcBytes } from './rpc/codec.js';
export { InMemoryNetwork, TcpTransport, createClusterNetwork } from './rpc/transport.js';

export { isLogUpToDate, evaluateVoteRequest, buildVoteRequest, evaluatePreVoteRequest, buildPreVoteRequest, quorumSize } from './raft/election.js';
export { initLeaderReplication, advanceCommitIndex, handleAppendEntries, resolveConflictNextIndex } from './raft/replication.js';
export { KvStateMachine } from './raft/state_machine.js';
export { ROLES, RaftNode } from './raft/node.js';

export { ReadIndexTracker } from './raft/read_index.js';
export { ClusterMembership, isLearnerCaughtUp, promoteReadyLearner } from './raft/membership.js';
export { ClusterSimulator } from './cluster/simulator.js';
export { ClusterMetrics, computeThroughput } from './cluster/metrics.js';
export { ChaosRunner, runChaosSmoke } from './cluster/chaos.js';
export { LiveTcpCluster, verifyTcpClusterQuorum } from './cluster/tcp_cluster.js';

export { LeaderLease, remainingLeaseTicks, createAdaptiveLease } from './raft/lease.js';
export { inspectWalDirectory, detectWalAnomalies, formatWalReport } from './storage/wal_inspector.js';
export { CompactionPolicy, runCompactionPass, summarizeLogRetention } from './storage/compactor.js';
export { ClusterHealthMonitor, assertClusterQuorumHealthy } from './cluster/health.js';
export { parseCliArgs, parseIntFlag, hasFlag } from './cli/args.js';
export { formatClusterTable, formatMetricsLine, formatScenarioBanner } from './cli/format.js';
export { formatHelpText, runVerifyCommand, runBenchCommand, runChaosCommand, runCli } from './cli/commands.js';


export { SnapshotTransferSession, SnapshotTransferManager } from './raft/snapshot_sync.js';
export { ClusterCheckpointStore, summarizeCheckpointDiff } from './cluster/checkpoint.js';
export {
  DEFAULT_CLUSTER_CONFIG,
  validateClusterConfig,
  createElectionSchedule,
  calculateReplicationWindow,
  formatConfigSummary
} from './raft/cluster_config.js';

export const RAFTLOG_PROTOCOL_VERSION = 1;

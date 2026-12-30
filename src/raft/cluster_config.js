// Validated cluster topology & Raft timing profile calculator
export const DEFAULT_CLUSTER_CONFIG = {
  nodeCount: 5,
  baseElectionTicks: 10,
  electionStaggerTicks: 4,
  heartbeatIntervalTicks: 2,
  snapshotChunkBytes: 4096,
  compactionEntryThreshold: 128,
  enablePreVote: true
};

export function validateClusterConfig(raw = {}) {
  const cfg = { ...DEFAULT_CLUSTER_CONFIG, ...raw };
  const errors = [];
  if (!Number.isInteger(cfg.nodeCount) || cfg.nodeCount < 1 || cfg.nodeCount > 15) {
    errors.push('nodeCount must be an integer between 1 and 15');
  }
  if (!Number.isInteger(cfg.heartbeatIntervalTicks) || cfg.heartbeatIntervalTicks < 1) {
    errors.push('heartbeatIntervalTicks must be >= 1');
  }
  if (!Number.isInteger(cfg.baseElectionTicks) || cfg.baseElectionTicks <= cfg.heartbeatIntervalTicks * 2) {
    errors.push('baseElectionTicks must exceed 2 * heartbeatIntervalTicks for stability');
  }
  if (!Number.isInteger(cfg.electionStaggerTicks) || cfg.electionStaggerTicks < 1) {
    errors.push('electionStaggerTicks must be >= 1');
  }
  if (!Number.isInteger(cfg.snapshotChunkBytes) || cfg.snapshotChunkBytes < 256) {
    errors.push('snapshotChunkBytes must be >= 256');
  }
  return { ok: errors.length === 0, errors, config: cfg };
}

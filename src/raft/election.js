import { RPC_TYPES, createRpc } from '../rpc/codec.js';


export function isLogUpToDate(candLastTerm, candLastIndex, myLastTerm, myLastIndex) {
  if (candLastTerm !== myLastTerm) return candLastTerm > myLastTerm;
  return candLastIndex >= myLastIndex;
}


export function evaluateVoteRequest(nodeState, logStore, req) {
  const result = {
    stepDown: false,
    newTerm: nodeState.currentTerm,
    newVotedFor: nodeState.votedFor,
    voteGranted: false
  };

  if (req.term < nodeState.currentTerm) {
    return result;
  }

  if (req.term > nodeState.currentTerm) {
    result.stepDown = true;
    result.newTerm = req.term;
    result.newVotedFor = null;
  }

  const effectiveVote = result.newVotedFor;
  const canVoteFor = effectiveVote === null || effectiveVote === req.candidateId;
  const upToDate = isLogUpToDate(
    req.lastLogTerm,
    req.lastLogIndex,
    logStore.lastTerm(),
    logStore.lastIndex()
  );

  if (canVoteFor && upToDate) {
    result.voteGranted = true;
    result.newVotedFor = req.candidateId;
  }

  return result;
}

export function buildVoteRequest(nodeId, term, logStore) {
  return createRpc(RPC_TYPES.REQUEST_VOTE, {
    term,
    candidateId: nodeId,
    lastLogIndex: logStore.lastIndex(),
    lastLogTerm: logStore.lastTerm()
  });
}

export function evaluatePreVoteRequest(nodeState, logStore, req, leaderLeaseActive = false) {
  if (req.term < nodeState.currentTerm || leaderLeaseActive) {
    return { term: nodeState.currentTerm, voteGranted: false };
  }
  const upToDate = isLogUpToDate(
    req.lastLogTerm,
    req.lastLogIndex,
    logStore.lastTerm(),
    logStore.lastIndex()
  );
  return { term: nodeState.currentTerm, voteGranted: upToDate };
}

export function buildPreVoteRequest(nodeId, nextTerm, logStore) {
  return createRpc(RPC_TYPES.PRE_VOTE, {
    term: nextTerm,
    candidateId: nodeId,
    lastLogIndex: logStore.lastIndex(),
    lastLogTerm: logStore.lastTerm()
  });
}


export function quorumSize(memberCount) {
  return Math.floor(memberCount / 2) + 1;
}

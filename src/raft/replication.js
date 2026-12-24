import { RPC_TYPES, createRpc } from '../rpc/codec.js';


export function initLeaderReplication(peers, lastLogIndex) {
  const nextIndex = new Map();
  const matchIndex = new Map();
  for (const peer of peers) {
    nextIndex.set(peer, lastLogIndex + 1);
    matchIndex.set(peer, 0);
  }
  return { nextIndex, matchIndex };
}

export function advanceCommitIndex(matchIndexMap, leaderId, allMembers, currentTerm, logStore, prevCommit) {
  const indices = [];
  for (const id of allMembers) {
    if (id === leaderId) indices.push(logStore.lastIndex());
    else indices.push(matchIndexMap.get(id) || 0);
  }
  indices.sort((a, b) => a - b);
  const quorumPos = Math.floor((allMembers.length - 1) / 2);
  const candCommit = indices[quorumPos] || 0;
  if (candCommit > prevCommit && logStore.termAt(candCommit) === currentTerm) {
    return candCommit;
  }
  return prevCommit;
}

export function handleAppendEntries(nodeState, logStore, req) {
  if (req.term < nodeState.currentTerm) {
    return {
      stepDown: false,
      newTerm: nodeState.currentTerm,
      reply: createRpc(RPC_TYPES.APPEND_ENTRIES_REPLY, {
        term: nodeState.currentTerm,
        success: false,
        matchIndex: 0
      }),
      newCommitIndex: nodeState.commitIndex
    };
  }

  const nextTerm = Math.max(nodeState.currentTerm, req.term);
  const prevTerm = logStore.termAt(req.prevLogIndex);
  if (prevTerm === null || prevTerm !== req.prevLogTerm) {
    return {
      stepDown: true,
      newTerm: nextTerm,
      reply: createRpc(RPC_TYPES.APPEND_ENTRIES_REPLY, {
        term: nextTerm,
        success: false,
        matchIndex: 0
      }),
      newCommitIndex: nodeState.commitIndex
    };
  }

  const toAppend = [];
  for (const entry of (req.entries || [])) {
    const existingTerm = logStore.termAt(entry.index);
    if (existingTerm !== null && existingTerm !== entry.term) {
      logStore.truncateFrom(entry.index);
      toAppend.push(entry);
    } else if (existingTerm === null) {
      toAppend.push(entry);
    }
  }
  if (toAppend.length > 0) {
    logStore.append(toAppend);
  }

  const lastMatched = req.prevLogIndex + (req.entries ? req.entries.length : 0);
  let newCommit = nodeState.commitIndex;
  if (req.leaderCommit > nodeState.commitIndex) {
    newCommit = Math.min(req.leaderCommit, Math.max(lastMatched, logStore.lastIndex()));
  }

  return {
    stepDown: true,
    newTerm: nextTerm,
    reply: createRpc(RPC_TYPES.APPEND_ENTRIES_REPLY, {
      term: nextTerm,
      success: true,
      matchIndex: lastMatched
    }),
    newCommitIndex: newCommit
  };
}

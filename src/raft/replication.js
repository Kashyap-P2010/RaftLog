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
  const majorityIdx = allMembers.length - Math.floor(allMembers.length / 2) - 1;
  const candCommit = indices[majorityIdx] || 0;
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
  let conflictTerm = null;
  let conflictIndex = logStore.lastIndex() + 1;
  if (prevTerm !== null && prevTerm !== req.prevLogTerm) {
    conflictTerm = prevTerm;
    let cursor = req.prevLogIndex;
    while (cursor > logStore.baseIndex && logStore.termAt(cursor - 1) === conflictTerm) {
      cursor -= 1;
    }
    conflictIndex = cursor;
  }
    return {
      stepDown: true,
      newTerm: nextTerm,
      reply: createRpc(RPC_TYPES.APPEND_ENTRIES_REPLY, {
        term: nextTerm,
        success: false,
        matchIndex: 0, conflictTerm, conflictIndex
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
    newCommit = Math.min(req.leaderCommit, lastMatched);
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


export function resolveConflictNextIndex(logStore, prevNext, reply) {
  if (reply.conflictTerm !== null && reply.conflictTerm !== undefined) {
    let lastInTerm = -1;
    for (let idx = logStore.lastIndex(); idx > logStore.baseIndex; idx--) {
      if (logStore.termAt(idx) === reply.conflictTerm) {
        lastInTerm = idx;
        break;
      }
    }
    if (lastInTerm >= 0) return Math.max(1, lastInTerm + 1);
  }
  if (typeof reply.conflictIndex === 'number' && reply.conflictIndex >= 1) {
    return reply.conflictIndex;
  }
  return Math.max(1, prevNext - 1);
}

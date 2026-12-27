import { KIND_COMMAND, KIND_NOOP, KIND_CONFIG } from '../storage/codec.js';
import { LogStore } from '../storage/log_store.js';
import { RPC_TYPES, createRpc } from '../rpc/codec.js';
import {
  buildVoteRequest,
  evaluateVoteRequest,
  buildPreVoteRequest,
  evaluatePreVoteRequest
} from './election.js';
import {
  initLeaderReplication,
  advanceCommitIndex,
  handleAppendEntries,
  resolveConflictNextIndex
} from './replication.js';
import { KvStateMachine } from './state_machine.js';
import { ReadIndexTracker } from './read_index.js';

export const ROLES = {
  FOLLOWER: 'FOLLOWER',
  CANDIDATE: 'CANDIDATE',
  LEADER: 'LEADER'
};

export class RaftNode {
  constructor(id, peers, transport, opts = {}) {
    this.id = id;
    this.members = Array.from(new Set([id, ...peers])).sort();
    this.peers = this.members.filter((p) => p !== id);
    this.transport = transport;
    this.log = opts.logStore || new LogStore(opts.wal || null, opts.snapshotStore || null);
    this.wal = opts.wal || null;
    this.fsm = opts.stateMachine || new KvStateMachine();
    this.enablePreVote = opts.preVote ?? true;

    this.role = ROLES.FOLLOWER;
    this.currentTerm = 0;
    this.votedFor = null;
    this.leaderId = null;
    this.commitIndex = 0;
    this.lastApplied = 0;

    this.electionTimeoutTicks = opts.electionTimeoutTicks || 8;
    this.heartbeatIntervalTicks = opts.heartbeatIntervalTicks || 2;
    this.ticksSinceHeard = 0;
    this.ticksSinceHeartbeat = 0;
    this.votesReceived = new Set();
    this.preVotesReceived = new Set();
    this.nextIndex = new Map();
    this.matchIndex = new Map();
    this.pendingWaiters = new Map();
    this.readIndexTracker = new ReadIndexTracker();
    this.crashed = false;
    this.metrics = { electionsStarted: 0, termsSeen: 0, snapshotsInstalled: 0 };

    if (this.wal) {
      const hs = this.wal.readHardState();
      this.currentTerm = hs.currentTerm;
      this.votedFor = hs.votedFor;
    }
    this.log.recover();
    if (this.log.snapshotData) {
      this.fsm.restore(this.log.snapshotData);
      this.commitIndex = this.log.baseIndex;
      this.lastApplied = this.log.baseIndex;
    }
    this.transport.register(this.id, (fromId, msg) => this.handleMessage(fromId, msg));
  }

  _persistHardState() {
    if (this.wal) this.wal.saveHardState(this.currentTerm, this.votedFor);
  }

  _becomeFollower(term, leaderId = null) {
    if (this.readIndexTracker) this.readIndexTracker.abortAll('leadership-lost');
    this.role = ROLES.FOLLOWER;
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
      this.metrics.termsSeen += 1;
      this._persistHardState();
    }
    this.leaderId = leaderId;
    this.ticksSinceHeard = 0;
    this.votesReceived.clear();
    this.preVotesReceived.clear();
  }


  _startPreVote() {
    this.role = ROLES.FOLLOWER;
    this.leaderId = null;
    this.ticksSinceHeard = 0;
    this.preVotesReceived = new Set([this.id]);
    if (this.preVotesReceived.size > Math.floor(this.members.length / 2)) {
      this._startElection();
      return;
    }
    const req = buildPreVoteRequest(this.id, this.currentTerm + 1, this.log);
    for (const p of this.peers) this.transport.send(this.id, p, req);
  }

  _startElection() {
    this.role = ROLES.CANDIDATE;
    this.currentTerm += 1;
    this.metrics.electionsStarted += 1;
    this.metrics.termsSeen += 1;
    this.votedFor = this.id;
    this.leaderId = null;
    this.ticksSinceHeard = 0;
    this.votesReceived = new Set([this.id]);
    this._persistHardState();

    if (this.votesReceived.size > Math.floor(this.members.length / 2)) {
      this._becomeLeader();
      return;
    }
    const req = buildVoteRequest(this.id, this.currentTerm, this.log);
    for (const p of this.peers) this.transport.send(this.id, p, req);
  }

  _becomeLeader() {
    this.role = ROLES.LEADER;
    this.leaderId = this.id;
    const { nextIndex, matchIndex } = initLeaderReplication(this.peers, this.log.lastIndex());
    this.nextIndex = nextIndex;
    this.matchIndex = matchIndex;
    this.log.append([{ index: this.log.lastIndex() + 1, term: this.currentTerm, kind: KIND_NOOP, command: { op: 'noop' } }]);
    this._broadcastAppendEntries();
  }

  _broadcastAppendEntries() {
    this.ticksSinceHeartbeat = 0;
    for (const p of this.peers) {
      const nextIdx = this.nextIndex.get(p) || 1;

      // TODO: stream large snapshots incrementally via sliceSnapshotChunks instead of single base64 RPC
      if (nextIdx <= this.log.baseIndex && this.log.snapshotMeta) {
        const meta = this.log.snapshotMeta;
        const dataB64 = this.log.snapshotData ? this.log.snapshotData.toString('base64') : '';
        this.transport.send(this.id, p, createRpc(RPC_TYPES.INSTALL_SNAPSHOT, {
          term: this.currentTerm,
          leaderId: this.id,
          lastIncludedIndex: meta.lastIncludedIndex,
          lastIncludedTerm: meta.lastIncludedTerm,
          dataB64
        }));
        continue;
      }
      const prevIdx = nextIdx - 1;
      const prevTerm = this.log.termAt(prevIdx) ?? 0;
      const entries = this.log.sliceFrom(nextIdx, 32) || [];
      this.transport.send(this.id, p, createRpc(RPC_TYPES.APPEND_ENTRIES, {
        term: this.currentTerm,
        leaderId: this.id,
        prevLogIndex: prevIdx,
        prevLogTerm: prevTerm,
        entries,
        leaderCommit: this.commitIndex
      }));
    }
  }

  readLinearizable(key) {
    if (this.role !== ROLES.LEADER) {
      return Promise.resolve({ ok: false, error: 'not-leader', leaderId: this.leaderId });
    }
    const ticket = this.readIndexTracker.enqueue(this.commitIndex, this.members, this.id);
    if (!ticket.immediate) {
      this._broadcastAppendEntries();
    }
    return ticket.promise.then((res) => {
      if (!res.ok) return res;
      return { ok: true, key, value: this.fsm.get(key), readIndex: res.readIndex };
    });
  }


  _applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const entry = this.log.entryAt(this.lastApplied);
      if (!entry) continue;
      if (entry.kind === KIND_CONFIG && this.role !== ROLES.LEADER) {
        this._applyConfigCommand(entry.command);
      }
      const res = this.fsm.apply(entry);
      if (this.role === ROLES.LEADER) this.readIndexTracker.advanceApplied(this.lastApplied);
      const waiter = this.pendingWaiters.get(this.lastApplied);
      if (waiter) {
        this.pendingWaiters.delete(this.lastApplied);
        waiter.resolve({ ok: true, index: this.lastApplied, term: entry.term, result: res.value });
      }
    }
  }

  tick() {
    if (this.crashed) return;
    if (this.role === ROLES.LEADER) {
      this.ticksSinceHeartbeat += 1;
      if (this.ticksSinceHeartbeat >= this.heartbeatIntervalTicks) {
        this._broadcastAppendEntries();
      }
      return;
    }
    this.ticksSinceHeard += 1;
    if (this.ticksSinceHeard >= this.electionTimeoutTicks) {
      if (this.enablePreVote) this._startPreVote();
      else this._startElection();
    }
  }

  propose(command) {
    if (this.role !== ROLES.LEADER) {
      return Promise.resolve({ ok: false, error: 'not-leader', leaderId: this.leaderId });
    }
    const index = this.log.lastIndex() + 1;
    this.log.append([{ index, term: this.currentTerm, kind: KIND_COMMAND, command }]);
    const p = new Promise((resolve) => {
      this.pendingWaiters.set(index, { resolve });
    });
    this._broadcastAppendEntries();
    return p;
  }

  _applyConfigCommand(cmd) {
    if (!cmd || cmd.op !== 'config') return;
    if (cmd.action === 'add' && !this.members.includes(cmd.nodeId)) {
      this.members.push(cmd.nodeId);
      this.members.sort();
      this.peers = this.members.filter((m) => m !== this.id);
      if (this.role === ROLES.LEADER) {
        this.nextIndex.set(cmd.nodeId, this.log.lastIndex() + 1);
        this.matchIndex.set(cmd.nodeId, 0);
      }
    } else if (cmd.action === 'remove' && this.members.includes(cmd.nodeId) && this.members.length > 1) {
      this.members = this.members.filter((m) => m !== cmd.nodeId);
      this.peers = this.members.filter((m) => m !== this.id);
      this.nextIndex.delete(cmd.nodeId);
      this.matchIndex.delete(cmd.nodeId);
    }
  }

  proposeMembershipChange(action, nodeId) {
    if (this.role !== ROLES.LEADER) {
      return Promise.resolve({ ok: false, error: 'not-leader', leaderId: this.leaderId });
    }
    const index = this.log.lastIndex() + 1;
    const cmd = { op: 'config', action, nodeId };
    this.log.append([{ index, term: this.currentTerm, kind: KIND_CONFIG, command: cmd }]);
    this._applyConfigCommand(cmd);
    const p = new Promise((resolve) => {
      this.pendingWaiters.set(index, { resolve });
    });
    this._broadcastAppendEntries();
    return p;
  }

  getDiagnostics() {
    return {
      id: this.id,
      role: this.crashed ? 'CRASHED' : this.role,
      term: this.currentTerm,
      votedFor: this.votedFor,
      leaderId: this.leaderId,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      baseIndex: this.log.baseIndex,
      lastIndex: this.log.lastIndex(),
      members: [...this.members],
      pendingReads: this.readIndexTracker.size(),
      metrics: { ...this.metrics }
    };
  }


  compactState(upToIndex = this.lastApplied) {
    const target = Math.min(upToIndex, this.lastApplied);
    if (target <= this.log.baseIndex) return false;
    return this.log.compactTo(target, this.fsm.snapshot(), { nodeId: this.id });
  }

  crash() {
    this.crashed = true;
    for (const [idx, w] of this.pendingWaiters.entries()) {
      w.resolve({ ok: false, error: 'node-crashed', index: idx });
    }
    this.pendingWaiters.clear();
    this.readIndexTracker.abortAll('node-crashed');
  }

  restart() {
    this.crashed = false;
    this.role = ROLES.FOLLOWER;
    this.leaderId = null;
    this.ticksSinceHeard = 0;
    this.votesReceived.clear();
    this.preVotesReceived.clear();
    if (this.wal) {
      const hs = this.wal.readHardState();
      this.currentTerm = hs.currentTerm;
      this.votedFor = hs.votedFor;
    }
    this.log.recover();
    this.fsm = new KvStateMachine();
    if (this.log.snapshotData) {
      this.fsm.restore(this.log.snapshotData);
      this.commitIndex = this.log.baseIndex;
      this.lastApplied = this.log.baseIndex;
    } else {
      this.commitIndex = 0;
      this.lastApplied = 0;
    }
  }

  handleMessage(fromId, msg) {
    if (this.crashed) return;
    if (msg.type === RPC_TYPES.PRE_VOTE) {
      const lease = this.role === ROLES.LEADER || (this.leaderId !== null && this.ticksSinceHeard < this.electionTimeoutTicks);
      const pv = evaluatePreVoteRequest(this, this.log, msg, lease);
      this.transport.send(this.id, fromId, createRpc(RPC_TYPES.PRE_VOTE_REPLY, pv));
      return;
    }
    if (msg.type === RPC_TYPES.PRE_VOTE_REPLY) {
      if (msg.term > this.currentTerm) {
        this._becomeFollower(msg.term, null);
        return;
      }
      if (this.role === ROLES.FOLLOWER && msg.voteGranted) {
        this.preVotesReceived.add(fromId);
        if (this.preVotesReceived.size > Math.floor(this.members.length / 2)) {
          this._startElection();
        }
      }
      return;
    }
    if (msg.type === RPC_TYPES.REQUEST_VOTE) {
      const ev = evaluateVoteRequest(this, this.log, msg);
      if (ev.stepDown) this._becomeFollower(ev.newTerm, null);
      if (ev.newVotedFor !== this.votedFor) {
        this.votedFor = ev.newVotedFor;
        this._persistHardState();
      }
      if (ev.voteGranted) this.ticksSinceHeard = 0;
      this.transport.send(this.id, fromId, createRpc(RPC_TYPES.REQUEST_VOTE_REPLY, {
        term: this.currentTerm,
        voteGranted: ev.voteGranted
      }));
      return;
    }
    if (msg.type === RPC_TYPES.REQUEST_VOTE_REPLY) {
      if (msg.term > this.currentTerm) {
        this._becomeFollower(msg.term, null);
        return;
      }
      if (this.role === ROLES.CANDIDATE && msg.term === this.currentTerm && msg.voteGranted) {
        this.votesReceived.add(fromId);
        if (this.votesReceived.size > Math.floor(this.members.length / 2)) {
          this._becomeLeader();
        }
      }
      return;
    }
    if (msg.type === RPC_TYPES.APPEND_ENTRIES) {
      const res = handleAppendEntries(this, this.log, msg);
      if (res.stepDown) this._becomeFollower(res.newTerm, msg.leaderId);
      if (res.newCommitIndex > this.commitIndex) {
        this.commitIndex = res.newCommitIndex;
        this._applyCommitted();
      }
      this.transport.send(this.id, fromId, res.reply);
      return;
    }
    if (msg.type === RPC_TYPES.APPEND_ENTRIES_REPLY) {
      if (msg.term > this.currentTerm) {
        this._becomeFollower(msg.term, null);
        return;
      }
      if (this.role !== ROLES.LEADER || msg.term !== this.currentTerm) return;
      if (msg.success) {
        this.readIndexTracker.recordHeartbeatAck(fromId, Infinity, this.currentTerm, msg.term, this.lastApplied);
        const prevM = this.matchIndex.get(fromId) || 0;
        if (msg.matchIndex > prevM) {
          this.matchIndex.set(fromId, msg.matchIndex);
          this.nextIndex.set(fromId, msg.matchIndex + 1);
          const nextCommit = advanceCommitIndex(this.matchIndex, this.id, this.members, this.currentTerm, this.log, this.commitIndex);
          if (nextCommit > this.commitIndex) {
            this.commitIndex = nextCommit;
            this._applyCommitted();
          }
        }
      } else {
        const curNext = this.nextIndex.get(fromId) || 2;
        this.nextIndex.set(fromId, resolveConflictNextIndex(this.log, curNext, msg));
      }
      return;
    }
    if (msg.type === RPC_TYPES.INSTALL_SNAPSHOT) {
      if (msg.term < this.currentTerm) {
        this.transport.send(this.id, fromId, createRpc(RPC_TYPES.INSTALL_SNAPSHOT_REPLY, {
          term: this.currentTerm,
          success: false,
          lastIncludedIndex: this.log.baseIndex
        }));
        return;
      }
      this._becomeFollower(msg.term, msg.leaderId);
      const dataBuf = Buffer.from(msg.dataB64 || '', 'base64');
      const ok = this.log.installSnapshot(
        { lastIncludedIndex: msg.lastIncludedIndex, lastIncludedTerm: msg.lastIncludedTerm },
        dataBuf
      );
      if (ok) {
        this.fsm.restore(dataBuf);
        this.commitIndex = Math.max(this.commitIndex, msg.lastIncludedIndex);
        this.lastApplied = Math.max(this.lastApplied, msg.lastIncludedIndex);
        this.metrics.snapshotsInstalled += 1;
      }
      this.transport.send(this.id, fromId, createRpc(RPC_TYPES.INSTALL_SNAPSHOT_REPLY, {
        term: this.currentTerm,
        success: ok,
        lastIncludedIndex: this.log.baseIndex
      }));
      return;
    }
    if (msg.type === RPC_TYPES.INSTALL_SNAPSHOT_REPLY) {
      if (msg.term > this.currentTerm) {
        this._becomeFollower(msg.term, null);
        return;
      }
      if (this.role === ROLES.LEADER && msg.success) {
        this.matchIndex.set(fromId, Math.max(this.matchIndex.get(fromId) || 0, msg.lastIncludedIndex));
        this.nextIndex.set(fromId, Math.max(this.nextIndex.get(fromId) || 1, msg.lastIncludedIndex + 1));
      }
    }
  }
}

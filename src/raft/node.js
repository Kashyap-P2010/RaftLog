import { KIND_COMMAND, KIND_NOOP } from '../storage/codec.js';
import { LogStore } from '../storage/log_store.js';
import { RPC_TYPES, createRpc } from '../rpc/codec.js';
import { buildVoteRequest, evaluateVoteRequest, buildPreVoteRequest, evaluatePreVoteRequest } from './election.js';
import {
  initLeaderReplication,
  advanceCommitIndex,
  handleAppendEntries
} from './replication.js';
import { KvStateMachine } from './state_machine.js';


export const ROLES = {
  FOLLOWER: 'FOLLOWER',
  CANDIDATE: 'CANDIDATE',
  LEADER: 'LEADER'
};

export class RaftNode {
  constructor(id, peers, transport, opts = {}) {
    this.id = id;
    this.peers = peers.filter((p) => p !== id);
    this.members = Array.from(new Set([id, ...this.peers])).sort();
    this.transport = transport;
    this.log = opts.logStore || new LogStore(opts.wal || null, opts.snapshotStore || null);
    this.wal = opts.wal || null;
    this.fsm = opts.stateMachine || new KvStateMachine();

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
    this.enablePreVote = opts.preVote ?? true;
    this.votesReceived = new Set();
    this.preVotesReceived = new Set();
    this.metrics = { electionsStarted: 0, termsSeen: 0, snapshotsInstalled: 0 };
    this.nextIndex = new Map();
    this.matchIndex = new Map();
    this.pendingWaiters = new Map();
    this.crashed = false;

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
    this.role = ROLES.FOLLOWER;
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
      this._persistHardState();
    }
    this.leaderId = leaderId;
    this.ticksSinceHeard = 0;
    this.votesReceived.clear();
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


  _applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const entry = this.log.entryAt(this.lastApplied);
      if (!entry) continue;
      const res = this.fsm.apply(entry);
      const waiter = this.pendingWaiters.get(this.lastApplied);
      if (waiter) {
        this.pendingWaiters.delete(this.lastApplied);
        waiter.resolve({ ok: true, index: this.lastApplied, term: entry.term, result: res.value });
      }
    }
  }

  compactState(upToIndex = this.lastApplied) {
    const target = Math.min(upToIndex, this.lastApplied);
    if (target <= this.log.baseIndex) return false;
    return this.log.compactTo(target, this.fsm.snapshot(), { nodeId: this.id });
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

  handleMessage(fromId, msg) {
    if (this.crashed) return;
    if (msg.type === RPC_TYPES.PRE_VOTE) {
      const lease = this.role === ROLES.LEADER || (this.leaderId !== null && this.ticksSinceHeard < this.electionTimeoutTicks);
      const pv = evaluatePreVoteRequest(this, this.log, msg, lease);
      this.transport.send(this.id, fromId, createRpc(RPC_TYPES.PRE_VOTE_REPLY, pv));
      return;
    }
    if (msg.type === RPC_TYPES.PRE_VOTE_REPLY) {
      if (msg.term > this.currentTerm) { this._becomeFollower(msg.term, null); return; }
      if (this.role === ROLES.FOLLOWER && msg.voteGranted) {
        this.preVotesReceived.add(fromId);
        if (this.preVotesReceived.size > Math.floor(this.members.length / 2)) this._startElection();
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
        this.nextIndex.set(fromId, Math.max(1, curNext - 1));
      }
    }
  }
}

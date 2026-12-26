import { KIND_NOOP } from '../storage/codec.js';
import { LogStore } from '../storage/log_store.js';
import { RPC_TYPES, createRpc } from '../rpc/codec.js';
import { buildVoteRequest, evaluateVoteRequest } from './election.js';
import { KvStateMachine } from './state_machine.js';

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
    this.crashed = false;
    if (this.wal) {
      const hs = this.wal.readHardState();
      this.currentTerm = hs.currentTerm;
      this.votedFor = hs.votedFor;
    }
    this.log.recover();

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


  _startElection() {
    this.role = ROLES.CANDIDATE;
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.leaderId = null;
    this.ticksSinceHeard = 0;
    this.votesReceived = new Set([this.id]);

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
    this.log.append([{ index: this.log.lastIndex() + 1, term: this.currentTerm, kind: KIND_NOOP, command: { op: 'noop' } }]);
    this._sendHeartbeats();
  }


  _sendHeartbeats() {
    this.ticksSinceHeartbeat = 0;
    for (const p of this.peers) {
      this.transport.send(this.id, p, createRpc(RPC_TYPES.APPEND_ENTRIES, {
        term: this.currentTerm,
        leaderId: this.id,
        prevLogIndex: this.log.lastIndex(),
        prevLogTerm: this.log.lastTerm(),
        entries: [],
        leaderCommit: this.commitIndex
      }));
    }
  }

  tick() {
    if (this.crashed) return;
    if (this.role === ROLES.LEADER) {
      this.ticksSinceHeartbeat += 1;
      if (this.ticksSinceHeartbeat >= this.heartbeatIntervalTicks) this._sendHeartbeats();
      return;
    }
    this.ticksSinceHeard += 1;
    if (this.ticksSinceHeard >= this.electionTimeoutTicks) this._startElection();
  }

  handleMessage(fromId, msg) {
    if (this.crashed) return;
    if (msg.type === RPC_TYPES.REQUEST_VOTE) {
      const ev = evaluateVoteRequest(this, this.log, msg);
      if (ev.stepDown) this._becomeFollower(ev.newTerm, null);
      if (ev.newVotedFor !== this.votedFor) this.votedFor = ev.newVotedFor;
      if (ev.voteGranted) this.ticksSinceHeard = 0;
      this.transport.send(this.id, fromId, createRpc(RPC_TYPES.REQUEST_VOTE_REPLY, {
        term: this.currentTerm,
        voteGranted: ev.voteGranted
      }));
      return;
    }
    if (msg.type === RPC_TYPES.REQUEST_VOTE_REPLY) {
      if (msg.term > this.currentTerm) { this._becomeFollower(msg.term, null); return; }
      if (this.role === ROLES.CANDIDATE && msg.term === this.currentTerm && msg.voteGranted) {
        this.votesReceived.add(fromId);
        if (this.votesReceived.size > Math.floor(this.members.length / 2)) this._becomeLeader();
      }
      return;
    }
    if (msg.type === RPC_TYPES.APPEND_ENTRIES && msg.term >= this.currentTerm) {
      this._becomeFollower(msg.term, msg.leaderId);
    }
  }
}

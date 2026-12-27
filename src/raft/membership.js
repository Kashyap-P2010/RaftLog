// Joint consensus (C_old,new) & learner catch-up membership manager
export class ClusterMembership {
  constructor(initialVoters = [], learners = []) {
    this.voters = Array.from(new Set(initialVoters)).sort();
    this.nextVoters = null;
    this.learners = new Set(learners);
  }

  isJoint() {
    return this.nextVoters !== null;
  }

  beginJoint(targetVoters) {
    if (this.nextVoters !== null) throw new Error('Joint configuration already active');
    const clean = Array.from(new Set(targetVoters)).sort();
    if (clean.length === 0) throw new Error('Target voter set cannot be empty');
    this.nextVoters = clean;
  }

  commitJoint() {
    if (this.nextVoters === null) return false;
    this.voters = this.nextVoters;
    this.nextVoters = null;
    for (const v of this.voters) this.learners.delete(v);
    return true;
  }

  allReplicationTargets(selfId) {
    const out = new Set(this.voters);
    if (this.nextVoters) {
      for (const v of this.nextVoters) out.add(v);
    }
    for (const l of this.learners) out.add(l);
    out.delete(selfId);
    return Array.from(out).sort();
  }

  addLearner(nodeId) {
    if (this.voters.includes(nodeId)) return false;
    this.learners.add(nodeId);
    return true;
  }

  hasQuorum(ackSet) {
    const oldNeeded = Math.floor(this.voters.length / 2) + 1;
    let oldCount = 0;
    for (const v of this.voters) {
      if (ackSet.has(v)) oldCount += 1;
    }
    if (oldCount < oldNeeded) return false;
    if (!this.nextVoters) return true;
    const newNeeded = Math.floor(this.nextVoters.length / 2) + 1;
    let newCount = 0;
    for (const v of this.nextVoters) {
      if (ackSet.has(v)) newCount += 1;
    }
    return newCount >= newNeeded;
  }
}


export function isLearnerCaughtUp(learnerMatchIdx, leaderLastIdx, maxLagEntries = 10) {
  return (leaderLastIdx - learnerMatchIdx) <= maxLagEntries;
}


export function promoteReadyLearner(membership, nodeId, learnerMatchIdx, leaderLastIdx, maxLag = 5) {
  if (!membership.learners.has(nodeId)) return false;
  if (!isLearnerCaughtUp(learnerMatchIdx, leaderLastIdx, maxLag)) return false;
  membership.learners.delete(nodeId);
  if (!membership.voters.includes(nodeId)) {
    membership.voters = [...membership.voters, nodeId].sort();
  }
  return true;
}

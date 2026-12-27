// Bounded-clock leader lease tracker for low-overhead quorum reads
export class LeaderLease {
  constructor(opts = {}) {
    this.leaseDurationTicks = opts.leaseDurationTicks ?? 5;
    this.clockSkewTolerance = opts.clockSkewTolerance ?? 1;
    this.grantedTick = -1;
    this.leaseTerm = 0;
  }

  renew(currentTick, currentTerm, ackedPeers, quorumCount) {
    if (ackedPeers < quorumCount) return false;
    const effective = Math.max(0, this.leaseDurationTicks - this.clockSkewTolerance);
    if (effective <= 0) return false;
    this.grantedTick = currentTick;
    this.leaseTerm = currentTerm;
    return true;
  }

  isValid(currentTick, currentTerm) {
    if (this.leaseTerm !== currentTerm || this.grantedTick < 0) return false;
    const span = Math.max(0, this.leaseDurationTicks - this.clockSkewTolerance);
    return (currentTick - this.grantedTick) < span;
  }

  invalidate() {
    this.grantedTick = -1;
    this.leaseTerm = 0;
  }
}

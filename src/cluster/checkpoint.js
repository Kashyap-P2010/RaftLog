import fs from 'node:fs';
import path from 'node:path';
import { crc32Hex, verifyCrc32 } from '../storage/crc.js';


export class ClusterCheckpointStore {
  constructor(baseDir) {
    this.baseDir = baseDir;
    fs.mkdirSync(this.baseDir, { recursive: true });
  }

  _sanitizeLabel(label) {
    return String(label || 'checkpoint').replace(/[^a-zA-Z0-9._-]+/g, '-');
  }

  exportCluster(sim, label = 'snap') {
    const safeLabel = this._sanitizeLabel(label);
    const leader = sim.findLeader();
    const nodes = sim.nodeIds.map((id) => {
      const node = sim.nodes.get(id);
      return {
        id: node.id,
        role: node.role,
        crashed: Boolean(node.crashed),
        currentTerm: node.currentTerm,
        votedFor: node.votedFor,
        commitIndex: node.commitIndex,
        lastApplied: node.lastApplied,
        kvSnapshot: node.fsm.snapshot().toString('base64')
      };
    });
    const body = JSON.stringify({
      version: 1,
      label: safeLabel,
      createdAt: new Date().toISOString(),
      leaderId: leader ? leader.id : null,
      nodes
    });
    const checksum = crc32Hex(body);
    const envelope = JSON.stringify({ checksum, body }, null, 2);
    const fileName = `${safeLabel}.raftckpt.json`;
    const fullPath = path.join(this.baseDir, fileName);
    const tmpPath = `${fullPath}.tmp`;
    fs.writeFileSync(tmpPath, envelope, 'utf8');
    fs.renameSync(tmpPath, fullPath);
    return { path: fullPath, fileName, checksum, nodeCount: nodes.length };
  }

  loadCheckpoint(filePath) {
    const check = this.verifyCheckpointFile(filePath);
    if (!check.valid) {
      throw new Error(`Invalid checkpoint (${check.reason})`);
    }
    return check.checkpoint;
  }

  listCheckpoints() {
    if (!fs.existsSync(this.baseDir)) return [];
    return fs.readdirSync(this.baseDir)
      .filter((name) => name.endsWith('.raftckpt.json'))
      .sort()
      .map((name) => {
        const fullPath = path.join(this.baseDir, name);
        const st = fs.statSync(fullPath);
        return { name, path: fullPath, sizeBytes: st.size };
      });
  }

  verifyCheckpointFile(filePath) {
    if (!fs.existsSync(filePath)) {
      return { valid: false, reason: 'missing-file' };
    }
    try {
      const raw = JSON.parse(fs.readFileSync(filePath, 'utf8'));
      if (!raw || typeof raw.body !== 'string' || typeof raw.checksum !== 'string') {
        return { valid: false, reason: 'invalid-envelope' };
      }
      if (!verifyCrc32(raw.body, raw.checksum)) {
        return { valid: false, reason: 'checksum-mismatch' };
      }
      const parsed = JSON.parse(raw.body);
      return { valid: true, checkpoint: parsed };
    } catch (err) {
      return { valid: false, reason: err.message };
    }
  }
}


export function summarizeCheckpointDiff(ckptA, ckptB) {
  const mapA = new Map((ckptA.nodes || []).map((n) => [n.id, n]));
  const deltas = [];
  for (const b of ckptB.nodes || []) {
    const a = mapA.get(b.id);
    if (!a) {
      deltas.push({ nodeId: b.id, change: 'added', commitDelta: b.commitIndex });
    } else if (a.commitIndex !== b.commitIndex || a.currentTerm !== b.currentTerm) {
      deltas.push({
        nodeId: b.id,
        change: 'updated',
        termDelta: b.currentTerm - a.currentTerm,
        commitDelta: b.commitIndex - a.commitIndex
      });
    }
  }
  return { leaderBefore: ckptA.leaderId, leaderAfter: ckptB.leaderId, deltas };
}

# RaftLog

Zero-dependency Raft consensus log and WAL storage engine for Node.js (>= 18).

- `src/storage/` - binary WAL frames with CRC-32 checks, hardstate, snapshots, compaction
- `src/rpc/` - TCP framing over `node:net` and simulated partition/drop network
- `src/raft/` - election rules, Pre-Vote, backtracking, and KV state machine

```bash
npm test
```

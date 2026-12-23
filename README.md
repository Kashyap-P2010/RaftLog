# RaftLog

Zero-dependency Raft consensus log and WAL storage engine for Node.js (>= 18).

Started with the CRC-32 checksum helper (`src/storage/crc.js`) for WAL and snapshot frame checks.

```bash
npm test
```

Next up:
- binary WAL append/recovery and snapshot files
- TCP framing and an in-memory harness for partition testing
- leader election, replication, compaction, and CLI demo

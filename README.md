# RaftLog

Embedded Raft consensus log, binary WAL storage, and fault-injection cluster runner for Node.js.

## Description

RaftLog implements core Raft leader election, Pre-Vote, log replication with fast conflict backtracking, ReadIndex linearizable reads, bounded leader leases, snapshot chunk streaming, and joint membership transitions in plain Node.js without external libraries. State changes go into a CRC-32 binary write-ahead log so nodes recover hardstate and entries after crashes. To test distributed edge cases easily, the project includes both an in-memory fault-injecting network (link isolation, partitions, seeded packet loss) and a multi-port loopback TCP cluster runner, along with an interactive terminal REPL for crashing and healing nodes live.

## Getting Started

### Dependencies

* Windows, macOS, or Linux with Node.js 18 or higher (if running from source)
* Windows 10/11 (if running the compiled `.exe` from Releases)

### Installing

* Clone the repository (no `npm install` needed since there are no runtime dependencies):

```bash
git clone https://github.com/Kashyap-P2010/RaftLog.git
cd RaftLog
```

*(Once a release binary is uploaded, you can also download `raftlog-demo.exe` directly from Releases.)*

### Executing program

* Run the full 45-test suite:

```bash
npm test
```

* Run the automated 4-scenario fault suite (election, leader crash failover, minority partition recovery, compaction) or open the interactive cluster prompt:

```bash
node demo.mjs --all
node demo.mjs
```

* Or invoke individual CLI commands directly:

```bash
node bin/raftlog.js demo --nodes=5
node bin/raftlog.js demo --nodes=3 --json
node bin/raftlog.js bench --nodes=5 --count=200
node bin/raftlog.js chaos --nodes=5 --rounds=6
node bin/raftlog.js verify ./data/node-1
node bin/raftlog.js inspect ./data/node-1
```

## Help

* Inside the interactive `node demo.mjs` shell, type `status`, `set k v`, `get k`, `kill node-1`, `restart node-1`, `isolate node-2`, `heal`, `compact`, `auto`, or `exit`.
* `verify <dir>` and `inspect <dir>` require an existing WAL directory (for example one created by a node run). Passing a missing path returns a usage/directory error.
* To print all CLI flags and subcommands:

```bash
node bin/raftlog.js --help
```

# RaftLog

An embedded Raft consensus log, binary WAL, and cluster simulator built in plain Node.js.

## Description

I built RaftLog to get a working Raft engine running in Node.js without any external libraries. It covers leader election, Pre-Vote, log replication with conflict backtracking, ReadIndex reads, leader leases, snapshots, and a CRC-32 write-ahead log, plus a fault-injecting simulator and a local TCP runner for testing crashes and partitions.

The trickiest parts were dealing with Windows file locks when truncating torn WAL tails on recovery, making sure ReadIndex waits for `lastApplied` instead of serving stale state right after heartbeat acks, and tuning Pre-Vote so isolated nodes don't keep bumping cluster terms when they reconnect.

## Getting Started

### Dependencies

* Node.js 18+ (if running from source or npm)
* Windows 10/11 (if using `raftlog-demo.exe`)

### Installing

* Run directly via npm:

```bash
npx @zeshen/raftlog --all
```

* Or clone the repo (no dependencies to install):

```bash
git clone https://github.com/Kashyap-P2010/RaftLog.git
cd RaftLog
```

*(You can also download `raftlog-demo.exe` from Releases.)*

### Executing program

* Run the tests:

```bash
npm test
```

* Run the automated fault scenarios or launch the interactive shell:

```bash
node demo.mjs --all
node demo.mjs
```

* Run CLI subcommands (`demo`, `bench`, `chaos`, `verify`, `inspect`):

```bash
node bin/raftlog.js demo --nodes=5
node bin/raftlog.js chaos --nodes=5 --rounds=6
```

## Help

* Inside the `node demo.mjs` shell, use `status`, `set k v`, `get k`, `kill node-1`, `restart node-1`, `isolate node-2`, `heal`, `compact`, `auto`, or `exit`.
* `verify <dir>` and `inspect <dir>` expect an existing WAL folder.
* All CLI flags and commands:

```bash
node bin/raftlog.js --help
```

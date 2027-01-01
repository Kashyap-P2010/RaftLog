import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { WriteAheadLog } from '../src/storage/wal.js';
import { KIND_COMMAND } from '../src/storage/codec.js';
import { computeThroughput } from '../src/cluster/metrics.js';
import { parseCliArgs } from '../src/cli/args.js';
import { runCli } from '../src/cli/commands.js';
import { runAllScenarios } from '../demo.mjs';


test('parseCliArgs and CLI subcommands run end-to-end cleanly', async () => {
  const parsed = parseCliArgs(['bench', '--nodes=3', '--count', '25']);
  assert.equal(parsed.command, 'bench');
  assert.equal(parsed.flags.nodes, '3');
  assert.equal(parsed.flags.count, '25');

  const help = await runCli(['--help']);
  assert.equal(help.ok, true);
  assert.match(help.output, /RaftLog/);

  const bench = await runCli(['bench', '--nodes=3', '--count=25']);
  assert.equal(bench.ok, true);
  assert.match(bench.output, /25 ops across 3 nodes/);

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'raftcli-'));
  try {
    const wal = new WriteAheadLog(dir);
    wal.appendEntries([{ index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'x', value: 1 } }]);
    wal.close();
    const ver = await runCli(['verify', dir]);
    assert.equal(ver.ok, true);
    assert.equal(JSON.parse(ver.output).walEntries, 1);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }

  const demoOut = await runAllScenarios();
  assert.match(demoOut, /Leader elected|Election & Quorum/);
});


test('CLI supports --json demo output and accurate throughput calculation', async () => {
  assert.equal(computeThroughput(100, 500), 200);
  const jsonDemo = await runCli(['demo', '--nodes=3', '--json']);
  assert.equal(jsonDemo.ok, true);
  const parsed = JSON.parse(jsonDemo.output);
  assert.equal(parsed.nodes.length, 3);
  assert.equal(parsed.logMatching, true);
  assert.equal(parsed.stateMachineSafety, true);
});


test('CLI inspect subcommand prints WAL bounds and zero anomalies', async () => {
  const dir2 = fs.mkdtempSync(path.join(os.tmpdir(), 'raftinsp-cli-'));
  try {
    const w = new WriteAheadLog(dir2);
    w.appendEntries([{ index: 1, term: 1, kind: KIND_COMMAND, command: { op: 'set', key: 'i', value: 1 } }]);
    w.close();
    const out = await runCli(['inspect', dir2]);
    assert.equal(out.ok, true);
    assert.match(out.output, /Anomalies\s+: 0/);
  } finally {
    fs.rmSync(dir2, { recursive: true, force: true });
  }
});

test('CLI chaos subcommand runs fault rounds cleanly with JSON output', async () => {
  const out = await runCli(['chaos', '--nodes=5', '--rounds=4', '--seed=99', '--json']);
  assert.equal(out.ok, true);
  const parsed = JSON.parse(out.output);
  assert.equal(parsed.rounds, 4);
  assert.equal(parsed.safetyOk, true);
});

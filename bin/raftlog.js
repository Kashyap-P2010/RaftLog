#!/usr/bin/env node
import { runCli } from '../src/cli/commands.js';

const args = process.argv.slice(2);
if (args.includes('--version') || args.includes('-v')) {
  process.stdout.write('raftlog 1.0.0\n');
} else {
  try {
    const res = await runCli(args);
    process.stdout.write(res.output + '\n');
    if (!res.ok) process.exitCode = 1;
  } catch (err) {
    process.stderr.write(`RaftLog error: ${err.message}\n`);
    process.exitCode = 1;
  }
}

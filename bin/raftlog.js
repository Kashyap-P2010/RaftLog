#!/usr/bin/env node
import { runCli } from '../src/cli/commands.js';

try {
  const res = await runCli(process.argv.slice(2));
  process.stdout.write(res.output + '\n');
  if (!res.ok) process.exitCode = 1;
} catch (err) {
  process.stderr.write(`RaftLog error: ${err.message}\n`);
  process.exitCode = 1;
}

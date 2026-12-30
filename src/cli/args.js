// Lightweight flag & subcommand parser for RaftLog CLI
export function parseCliArgs(argv = []) {
  const args = Array.isArray(argv) ? argv : [];
  const positional = [];
  const flags = {};

  for (let i = 0; i < args.length; i++) {
    const tok = String(args[i]);
    if (tok === '--help' || tok === '-h') {
      flags.help = true;
    } else if (tok.startsWith('--')) {
      const eq = tok.indexOf('=');
      if (eq > 2) {
        flags[tok.slice(2, eq)] = tok.slice(eq + 1);
      } else {
        const key = tok.slice(2);
        const nxt = args[i + 1];
        if (nxt !== undefined && !String(nxt).startsWith('-')) {
          flags[key] = String(nxt);
          i += 1;
        } else {
          flags[key] = true;
        }
      }
    } else {
      positional.push(tok);
    }
  }
  return { command: positional[0] || 'help', rest: positional.slice(1), flags };
}


export function parseIntFlag(flags, name, fallback, minVal = 1, maxVal = 100000) {
  const raw = flags[name];
  if (raw === undefined || typeof raw === 'boolean') return fallback;
  const parsed = Number.parseInt(String(raw), 10);
  if (Number.isNaN(parsed)) return fallback;
  return Math.max(minVal, Math.min(maxVal, parsed));
}


export function hasFlag(flags, name) {
  return Boolean(flags && flags[name]);
}

// Plain monospace ASCII table & telemetry formatters (zero external dependencies)
export function formatClusterTable(rows) {
  const header = 'NODE      ROLE        TERM  COMMIT  APPLIED  BASE  LAST  KEYS';
  const rule = '-'.repeat(header.length);
  const body = rows.map((r) => {
    const mark = r.role === 'LEADER' ? '*' : ' ';
    return [
      `${mark}${r.id}`.padEnd(9),
      String(r.role).padEnd(11),
      String(r.term).padStart(4),
      String(r.commitIndex).padStart(6),
      String(r.lastApplied).padStart(7),
      String(r.baseIndex).padStart(5),
      String(r.lastIndex).padStart(5),
      String(r.keysCount).padStart(5)
    ].join(' ');
  });
  return [header, rule, ...body].join('\n');
}


export function formatMetricsLine(summary) {
  return [
    `proposals=${summary.proposals}`,
    `failures=${summary.failures}`,
    `elections=${summary.elections || 0}`,
    `rpc=${summary.rpcDelivered}/${summary.rpcSent}`,
    `dropped=${summary.rpcDropped}`,
    `partitioned=${summary.rpcPartitioned}`,
    `p95=${summary.p95Ms}ms`
  ].join(' | ');
}


export function formatScenarioBanner(title) {
  const bar = '='.repeat(Math.max(12, title.length + 4));
  return `${bar}\n  ${title}\n${bar}`;
}

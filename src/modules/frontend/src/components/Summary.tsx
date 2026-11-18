import type { DependencyKind, DependencySnapshot } from '../api.ts'

interface Props {
  snapshot: DependencySnapshot
  profiled: Set<DependencyKind>
}

export function Summary({ snapshot, profiled }: Props) {
  const candidates = snapshot.candidates
  const stats: { kind: DependencyKind; valid: number; total: number }[] = [
    { kind: 'UCC', valid: snapshot.uccs.length, total: candidates?.uccs ?? 0 },
    { kind: 'FD', valid: snapshot.fds.length, total: candidates?.fds ?? 0 },
    { kind: 'IND', valid: snapshot.inds.length, total: candidates?.inds ?? 0 },
  ]

  return (
    <section className="summary">
      {stats.map((s) =>
        profiled.has(s.kind) ? (
          <div key={s.kind} className="stat">
            <span className="stat-kind">{s.kind}</span>
            <span className="stat-value">{s.valid}</span>
            <span className="muted">valid of {s.total} candidates</span>
          </div>
        ) : (
          <div key={s.kind} className="stat not-profiled">
            <span className="stat-kind">{s.kind}</span>
            <span className="stat-value">—</span>
            <span className="muted">not profiled</span>
          </div>
        ),
      )}
      <div className="stat">
        <span className="stat-kind">Version</span>
        <span className="stat-value">{snapshot.version}</span>
        <span className="muted">changes seen by the master</span>
      </div>
    </section>
  )
}

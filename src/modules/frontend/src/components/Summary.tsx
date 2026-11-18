import type { DependencySnapshot } from '../api.ts'

export function Summary({ snapshot }: { snapshot: DependencySnapshot }) {
  const candidates = snapshot.candidates
  const stats = [
    { kind: 'UCC', valid: snapshot.uccs.length, total: candidates?.uccs ?? 0 },
    { kind: 'FD', valid: snapshot.fds.length, total: candidates?.fds ?? 0 },
    { kind: 'IND', valid: snapshot.inds.length, total: candidates?.inds ?? 0 },
  ]

  return (
    <section className="summary">
      {stats.map((s) => (
        <div key={s.kind} className="stat">
          <span className="stat-kind">{s.kind}</span>
          <span className="stat-value">{s.valid}</span>
          <span className="muted">valid of {s.total} candidates</span>
        </div>
      ))}
      <div className="stat">
        <span className="stat-kind">Version</span>
        <span className="stat-value">{snapshot.version}</span>
        <span className="muted">changes seen by the master</span>
      </div>
    </section>
  )
}

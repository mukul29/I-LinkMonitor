import { useMemo, useState } from 'react'
import { indKey, type DependencySnapshot } from '../api.ts'
import type { Catalog } from '../catalog.ts'

interface Props {
  snapshot: DependencySnapshot
  catalog: Catalog
}

interface Group {
  source: string
  targets: { key: string; label: string }[]
}

const ALL = -1

/** Valid INDs grouped by source column: every value of the source also appears in each target. */
export function IndView({ snapshot, catalog }: Props) {
  const [fileFilter, setFileFilter] = useState(ALL)

  const groups = useMemo(() => {
    const bySource = new Map<string, Group>()
    for (const d of snapshot.inds) {
      if (fileFilter !== ALL && d.srcFileId !== fileFilter && d.tgtFileId !== fileFilter) continue
      const source = catalog.label(d.srcFileId, d.srcColumnId)
      const group = bySource.get(source) ?? { source, targets: [] }
      group.targets.push({ key: indKey(d), label: catalog.label(d.tgtFileId, d.tgtColumnId) })
      bySource.set(source, group)
    }
    return [...bySource.values()].sort((a, b) => a.source.localeCompare(b.source))
  }, [snapshot.inds, catalog, fileFilter])

  const shown = groups.reduce((n, g) => n + g.targets.length, 0)

  return (
    <section>
      <div className="toolbar">
        <label>
          Involving{' '}
          <select value={fileFilter} onChange={(e) => setFileFilter(Number(e.target.value))}>
            <option value={ALL}>all files</option>
            {catalog.files.map((f) => (
              <option key={f.fileId} value={f.fileId}>
                {f.fileName}
              </option>
            ))}
          </select>
        </label>
        <span className="muted">{shown} shown</span>
      </div>

      {groups.length === 0 ? (
        <p className="muted">No valid INDs.</p>
      ) : (
        <ul className="ind-list">
          {groups.map((g) => (
            <li key={g.source}>
              <span className="source">{g.source}</span>
              <span className="subset">⊆</span>
              <ul className="targets">
                {g.targets.map((t) => (
                  <li key={t.key}>{t.label}</li>
                ))}
              </ul>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}

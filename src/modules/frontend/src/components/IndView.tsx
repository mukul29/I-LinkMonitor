import { useMemo } from 'react'
import { indKey, type DependencySnapshot } from '../api.ts'
import type { Catalog } from '../catalog.ts'

interface Props {
  snapshot: DependencySnapshot
  catalog: Catalog
  /** The file whose INDs the master lists; null for all files. */
  fileFilter: number | null
  onFileFilterChange: (fileId: number | null) => void
}

interface Group {
  source: string
  targets: { key: string; label: string }[]
}

const ALL = -1

/** Valid INDs grouped by source column: every value of the source also appears in each target. */
export function IndView({ snapshot, catalog, fileFilter, onFileFilterChange }: Props) {
  // A source contained in every other column, as one with no values yet is, is shown as a
  // single line instead of listing them all.
  const otherColumns = useMemo(
    () => catalog.files.reduce((n, f) => n + f.columns.length, 0) - 1,
    [catalog],
  )

  const groups = useMemo(() => {
    const bySource = new Map<string, Group>()
    for (const d of snapshot.inds) {
      if (fileFilter !== null && d.srcFileId !== fileFilter && d.tgtFileId !== fileFilter) continue
      const source = catalog.label(d.srcFileId, d.srcColumnId)
      const group = bySource.get(source) ?? { source, targets: [] }
      group.targets.push({ key: indKey(d), label: catalog.label(d.tgtFileId, d.tgtColumnId) })
      bySource.set(source, group)
    }
    return [...bySource.values()].sort((a, b) => a.source.localeCompare(b.source))
  }, [snapshot.inds, catalog, fileFilter])

  const shown = groups.reduce((n, g) => n + g.targets.length, 0)
  // With no file chosen, the master leaves the list out once too many INDs are valid.
  const unlisted = fileFilter === null && snapshot.inds.length < snapshot.indCount

  return (
    <section>
      <div className="toolbar">
        <label>
          Involving{' '}
          <select
            value={fileFilter ?? ALL}
            onChange={(e) => {
              const fileId = Number(e.target.value)
              onFileFilterChange(fileId === ALL ? null : fileId)
            }}
          >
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

      {unlisted ? (
        <p className="muted">
          {snapshot.indCount.toLocaleString()} valid INDs, too many to list. Choose a file to list
          the ones involving it.
        </p>
      ) : groups.length === 0 ? (
        <p className="muted">No valid INDs.</p>
      ) : (
        <ul className="ind-list">
          {groups.map((g) => (
            <li key={g.source}>
              <span className="source">{g.source}</span>
              <span className="subset">⊆</span>
              <ul className="targets">
                {g.targets.length === otherColumns ? (
                  <li className="muted">every other column ({otherColumns.toLocaleString()})</li>
                ) : (
                  g.targets.map((t) => <li key={t.key}>{t.label}</li>)
                )}
              </ul>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}

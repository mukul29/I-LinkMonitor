import { uccKey, type DependencySnapshot } from '../api.ts'
import type { Catalog } from '../catalog.ts'

interface Props {
  snapshot: DependencySnapshot
  catalog: Catalog
}

/** Every column of every file, highlighted where no value repeats. */
export function UccView({ snapshot, catalog }: Props) {
  const valid = new Set(snapshot.uccs.map(uccKey))

  return (
    <section>
      <p className="muted">Highlighted columns are unique: no value appears more than once.</p>
      {catalog.files.map((f) => (
        <div key={f.fileId} className="file">
          <h3>{f.fileName}</h3>
          <div className="chips">
            {f.columns.map((c) => {
              const holds = valid.has(uccKey({ fileId: f.fileId, columnId: c.columnId }))
              return (
                <span key={c.columnId} className={holds ? 'chip valid' : 'chip'}>
                  {c.name}
                </span>
              )
            })}
          </div>
        </div>
      ))}
    </section>
  )
}

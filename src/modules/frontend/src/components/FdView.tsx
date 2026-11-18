import { fdKey, type DependencySnapshot } from '../api.ts'
import type { Catalog } from '../catalog.ts'

interface Props {
  snapshot: DependencySnapshot
  catalog: Catalog
}

/** One grid per file: a filled cell means the row's column determines the header's column. */
export function FdView({ snapshot, catalog }: Props) {
  const valid = new Set(snapshot.fds.map(fdKey))

  return (
    <section>
      <p className="muted">
        Rows are the left-hand side, columns the right-hand side. A filled cell means each value
        on the left maps to exactly one value on the right.
      </p>
      {catalog.files.map((f) => (
        <div key={f.fileId} className="file">
          <h3>{f.fileName}</h3>
          <div className="scroll">
            <table className="fd-grid">
              <thead>
                <tr>
                  <th />
                  {f.columns.map((rhs) => (
                    <th key={rhs.columnId} className="rhs">
                      <span>{rhs.name}</span>
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {f.columns.map((lhs) => (
                  <tr key={lhs.columnId}>
                    <th className="lhs">{lhs.name}</th>
                    {f.columns.map((rhs) => {
                      if (lhs.columnId === rhs.columnId) {
                        return <td key={rhs.columnId} className="self" />
                      }
                      const holds = valid.has(
                        fdKey({ fileId: f.fileId, lhsColumnId: lhs.columnId, rhsColumnId: rhs.columnId }),
                      )
                      return (
                        <td
                          key={rhs.columnId}
                          className={holds ? 'holds' : ''}
                          title={`${lhs.name} -> ${rhs.name}${holds ? '' : ' (violated)'}`}
                        />
                      )
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      ))}
    </section>
  )
}

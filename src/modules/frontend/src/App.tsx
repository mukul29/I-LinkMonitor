import { useMemo, useState } from 'react'
import { profiledKinds } from './api.ts'
import { Catalog } from './catalog.ts'
import { usePolledSnapshot } from './usePolledSnapshot.ts'
import { Summary } from './components/Summary.tsx'
import { UccView } from './components/UccView.tsx'
import { FdView } from './components/FdView.tsx'
import { IndView } from './components/IndView.tsx'

const POLL_INTERVAL_MS = 1000
const TABS = ['UCC', 'FD', 'IND'] as const
type Tab = (typeof TABS)[number]

export default function App() {
  // The file the IND view lists INDs for; the master lists only those, so it is part of the poll.
  const [indFile, setIndFile] = useState<number | null>(null)
  const { snapshot, error } = usePolledSnapshot(POLL_INTERVAL_MS, indFile)
  const [tab, setTab] = useState<Tab>('IND')
  const catalog = useMemo(() => new Catalog(snapshot?.catalog ?? null), [snapshot?.catalog])
  const profiled = useMemo(() => profiledKinds(snapshot?.catalog ?? null), [snapshot?.catalog])

  return (
    <main>
      <header>
        <h1>LinkMonitor</h1>
        {error && <p className="error">{error}</p>}
      </header>

      {!snapshot ? (
        <p className="muted">Connecting to the master…</p>
      ) : catalog.files.length === 0 ? (
        <p className="muted">Waiting for the producer to register the catalog.</p>
      ) : (
        <>
          <Summary snapshot={snapshot} profiled={profiled} />
          <nav className="tabs">
            {TABS.map((t) => (
              <button
                key={t}
                className={[t === tab ? 'active' : '', profiled.has(t) ? '' : 'not-profiled'].join(' ')}
                onClick={() => setTab(t)}
              >
                {t}
              </button>
            ))}
          </nav>
          {!profiled.has(tab) ? (
            <p className="muted">
              {tab}s are not profiled in this run. The producer's <code>--dependencies</code> option
              chooses which types are.
            </p>
          ) : (
            <>
              {tab === 'UCC' && <UccView snapshot={snapshot} catalog={catalog} />}
              {tab === 'FD' && <FdView snapshot={snapshot} catalog={catalog} />}
              {tab === 'IND' && (
                <IndView
                  snapshot={snapshot}
                  catalog={catalog}
                  fileFilter={indFile}
                  onFileFilterChange={setIndFile}
                />
              )}
            </>
          )}
        </>
      )}
    </main>
  )
}

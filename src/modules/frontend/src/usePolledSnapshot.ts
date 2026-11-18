import { useEffect, useState } from 'react'
import { fetchDependencies, type DependencySnapshot } from './api.ts'

/**
 * Polls the proxy and keeps the latest snapshot. A new snapshot only replaces the previous one
 * when its version differs, so an unchanged master causes no re-render.
 */
export function usePolledSnapshot(intervalMs: number) {
  const [snapshot, setSnapshot] = useState<DependencySnapshot | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout> | undefined

    // Waits for each request before scheduling the next, so a slow master can't pile them up.
    const poll = async () => {
      try {
        const next = await fetchDependencies()
        if (stopped) return
        setError(null)
        setSnapshot((prev) => (prev?.version === next.version ? prev : next))
      } catch (e) {
        if (!stopped) setError((e as Error).message)
      }
      if (!stopped) timer = setTimeout(poll, intervalMs)
    }
    poll()

    return () => {
      stopped = true
      clearTimeout(timer)
    }
  }, [intervalMs])

  return { snapshot, error }
}

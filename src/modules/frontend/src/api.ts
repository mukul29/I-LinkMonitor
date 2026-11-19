// The proxy's JSON: the master's DependencySnapshot (proto/master_dependencies.proto) with
// camelCase field names.

export interface ColumnMetadata {
  columnId: number
  name: string
}

export interface FileMetadata {
  fileId: number
  fileName: string
  columns: ColumnMetadata[]
}

export type DependencyKind = 'UCC' | 'IND' | 'FD'

export const ALL_DEPENDENCY_KINDS: DependencyKind[] = ['UCC', 'IND', 'FD']

export interface CatalogSnapshot {
  producerId: string
  files: FileMetadata[]
  fdPartitionCount: number
  /** The dependency types this run discovers; empty means all of them. */
  dependencies: DependencyKind[]
}

/** The dependency types a run profiles, as chosen by the producer's --dependencies. */
export function profiledKinds(catalog: CatalogSnapshot | null): Set<DependencyKind> {
  const listed = catalog?.dependencies ?? []
  return new Set(listed.length > 0 ? listed : ALL_DEPENDENCY_KINDS)
}

export interface FdDependency {
  fileId: number
  lhsColumnId: number
  rhsColumnId: number
}

/** Source subseteq target. */
export interface IndDependency {
  srcFileId: number
  srcColumnId: number
  tgtFileId: number
  tgtColumnId: number
}

export interface UccDependency {
  fileId: number
  columnId: number
}

export interface CandidateCounts {
  fds: number
  inds: number
  uccs: number
}

export interface DependencySnapshot {
  /** Goes up whenever a verdict changes. */
  version: number
  catalog: CatalogSnapshot | null
  fds: FdDependency[]
  /** The valid INDs involving the requested file, or all of them while few enough; see indCount. */
  inds: IndDependency[]
  uccs: UccDependency[]
  candidates: CandidateCounts | null
  /** How many INDs are valid, whether or not inds lists them. */
  indCount: number
}

// Stable identities for dependencies: React keys now, and what two snapshots are compared by
// to find what changed between them.
export const fdKey = (d: FdDependency) => `${d.fileId}:${d.lhsColumnId}->${d.rhsColumnId}`
export const indKey = (d: IndDependency) =>
  `${d.srcFileId}:${d.srcColumnId}<=${d.tgtFileId}:${d.tgtColumnId}`
export const uccKey = (d: UccDependency) => `${d.fileId}:${d.columnId}`

/** indFileId: the file whose INDs to list; null asks for all of them. */
export async function fetchDependencies(indFileId: number | null): Promise<DependencySnapshot> {
  const res = await fetch(indFileId === null ? '/api/dependencies' : `/api/dependencies?indFile=${indFileId}`)
  if (!res.ok) {
    const body = await res.json().catch(() => null)
    throw new Error(body?.error ?? `HTTP ${res.status} from /api — is the proxy running?`)
  }
  return res.json()
}

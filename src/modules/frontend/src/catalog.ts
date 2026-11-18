import type { CatalogSnapshot, FileMetadata } from './api.ts'

/** The registered files in id order, and the names behind the ids in a snapshot. */
export class Catalog {
  readonly files: FileMetadata[]
  private readonly columnNames: Map<number, Map<number, string>>

  constructor(snapshot: CatalogSnapshot | null) {
    this.files = [...(snapshot?.files ?? [])]
      .sort((a, b) => a.fileId - b.fileId)
      .map((f) => ({ ...f, columns: [...f.columns].sort((a, b) => a.columnId - b.columnId) }))
    this.columnNames = new Map(
      this.files.map((f) => [f.fileId, new Map(f.columns.map((c) => [c.columnId, c.name]))]),
    )
  }

  fileName(fileId: number): string {
    return this.files.find((f) => f.fileId === fileId)?.fileName ?? `file#${fileId}`
  }

  columnName(fileId: number, columnId: number): string {
    return this.columnNames.get(fileId)?.get(columnId) ?? `col#${columnId}`
  }

  /** e.g. "WDC_age.csv:Planet", the same form the master logs. */
  label(fileId: number, columnId: number): string {
    return `${this.fileName(fileId)}:${this.columnName(fileId, columnId)}`
  }
}

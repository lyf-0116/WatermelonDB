// @flow

import type { Database, Model, TableName } from '../..'
import type {
  SyncDatabaseChangeSet,
  SyncLocalChanges,
  SyncPushArgs,
  SyncPushResult,
  SyncRejectedIds,
  SyncTableChangeSet,
} from '../index'

import markLocalChangesAsSynced from './markAsSynced'
import { ensureSameDatabase, changeSetCount } from './helpers'

export type PushChunkProgress = $Exact<{
  chunkIndex: number,
  chunkCount: number,
  recordsInChunk: number,
  totalRecords: number,
  processedRecords: number,
}>

export type PushLocalChangesOptions = $Exact<{
  database: Database,
  localChanges: SyncLocalChanges,
  pushChanges: (SyncPushArgs) => Promise<?SyncPushResult>,
  lastPulledAt: number,
  // Maximum number of change entries (created + updated + deleted) sent in one pushChanges call.
  // When omitted or <= 0, all local changes are pushed in a single call (the historical behavior).
  // Smaller values make the push resumable at chunk granularity: every acknowledged chunk is
  // immediately marked as synced, so an interrupted sync only re-sends the chunks that never
  // received an acknowledgement.
  pushBatchSize?: ?number,
  resetCount?: number,
  onChunkProgress?: (PushChunkProgress) => void,
}>

export type PushLocalChangesResult = $Exact<{
  rejectedIds: ?SyncRejectedIds,
  chunksPushed: number,
}>

type ChangeEntry = $Exact<{
  kind: 'created' | 'updated' | 'deleted',
  table: TableName<any>,
  id: string,
  raw: ?$PropertyType<SyncTableChangeSet, 'created'>[number],
}>

type PushChunk = $Exact<{
  changes: SyncDatabaseChangeSet,
  localChanges: SyncLocalChanges,
  recordCount: number,
}>

const entryKey = (table: TableName<any>, id: string): string => `${table}\u0000${id}`

function entriesForTable(table: TableName<any>, tableChanges: SyncTableChangeSet): ChangeEntry[] {
  const entries: ChangeEntry[] = []
  tableChanges.created.forEach((raw) => {
    entries.push({ kind: 'created', table, id: raw.id, raw })
  })
  tableChanges.updated.forEach((raw) => {
    entries.push({ kind: 'updated', table, id: raw.id, raw })
  })
  tableChanges.deleted.forEach((id) => {
    entries.push({ kind: 'deleted', table, id, raw: null })
  })
  return entries
}

// Splits the full local changeset into ordered chunks. Raw record references are preserved, so the
// later mark-as-synced equality check works exactly like the single-batch path.
function buildPushChunks(localChanges: SyncLocalChanges, batchSize: number): PushChunk[] {
  const { changes, affectedRecords } = localChanges
  const perTable = Object.keys(changes).map((tableName: string) => {
    const table: TableName<any> = (tableName: any)
    return { table, entries: entriesForTable(table, changes[(tableName: any)]) }
  })

  const chunkCount = perTable.reduce(
    (max, { entries }) => Math.max(max, Math.ceil(entries.length / batchSize)),
    0,
  )
  const chunks: PushChunk[] = []

  for (let chunkIndex = 0; chunkIndex < chunkCount; chunkIndex += 1) {
    const chunkChanges: SyncDatabaseChangeSet = {}
    const chunkEntryKeys = new Set<string>()
    let recordCount = 0

    perTable.forEach(({ table, entries }) => {
      const slice = entries.slice(chunkIndex * batchSize, (chunkIndex + 1) * batchSize)
      if (!slice.length) {
        return
      }

      const tableChangeSet: SyncTableChangeSet = { created: [], updated: [], deleted: [] }
      slice.forEach((entry) => {
        if (entry.kind === 'deleted') {
          tableChangeSet.deleted.push(entry.id)
        } else if (entry.kind === 'created' && entry.raw) {
          tableChangeSet.created.push(entry.raw)
        } else if (entry.raw) {
          tableChangeSet.updated.push(entry.raw)
        }
        chunkEntryKeys.add(entryKey(table, entry.id))
      })

      chunkChanges[table] = tableChangeSet
      recordCount += slice.length
    })

    if (!recordCount) {
      continue
    }

    const chunkAffectedRecords: Model[] = affectedRecords.filter((record) =>
      chunkEntryKeys.has(entryKey((record.constructor.table: any), record.id)),
    )

    chunks.push({
      changes: chunkChanges,
      localChanges: { changes: chunkChanges, affectedRecords: chunkAffectedRecords },
      recordCount,
    })
  }

  return chunks
}

function mergeRejectedIds(target: SyncRejectedIds, incoming: ?SyncRejectedIds): SyncRejectedIds {
  if (!incoming) {
    return target
  }
  Object.keys(incoming).forEach((tableName: string) => {
    const table: TableName<any> = (tableName: any)
    const ids = incoming[table] || []
    target[table] = (target[table] || []).concat(ids)
  })
  return target
}

/**
 * Pushes all local changes to the server, acknowledging and marking synced each chunk as soon as
 * the server accepts it.
 *
 * Chunks are pushed sequentially. A failure while pushing one chunk aborts the remaining push:
 * already acknowledged chunks stay marked as synced (and their deleted records are purged), while
 * the failed chunk and every later chunk remain dirty locally. The next `synchronize()` call
 * fetches only those remaining changes and resumes from there, instead of re-sending everything.
 */
export default async function pushLocalChanges({
  database,
  localChanges,
  pushChanges,
  lastPulledAt,
  pushBatchSize,
  resetCount,
  onChunkProgress,
}: PushLocalChangesOptions): Promise<PushLocalChangesResult> {
  const totalRecords = changeSetCount(localChanges.changes)
  const batchSize =
    typeof pushBatchSize === 'number' && Number.isFinite(pushBatchSize)
      ? Math.floor(pushBatchSize)
      : 0
  const allRejectedIds: SyncRejectedIds = {}

  // Historical single-call behavior: one push with the original changeset, one mark pass.
  if (!batchSize || batchSize <= 0 || totalRecords <= batchSize) {
    const pushResult =
      (await pushChanges({
        changes: localChanges.changes,
        lastPulledAt,
      })) || {}

    if (typeof resetCount === 'number') {
      ensureSameDatabase(database, resetCount)
    }

    await markLocalChangesAsSynced(database, localChanges, pushResult.experimentalRejectedIds)
    mergeRejectedIds(allRejectedIds, pushResult.experimentalRejectedIds)

    onChunkProgress &&
      onChunkProgress({
        chunkIndex: 0,
        chunkCount: 1,
        recordsInChunk: totalRecords,
        totalRecords,
        processedRecords: totalRecords,
      })

    return { rejectedIds: pushResult.experimentalRejectedIds || null, chunksPushed: 1 }
  }

  const chunks = buildPushChunks(localChanges, batchSize)
  let processedRecords = 0

  for (let chunkIndex = 0; chunkIndex < chunks.length; chunkIndex += 1) {
    const chunk = chunks[chunkIndex]

    const pushResult = (await pushChanges({ changes: chunk.changes, lastPulledAt })) || {}

    if (typeof resetCount === 'number') {
      ensureSameDatabase(database, resetCount)
    }

    // Marks only this chunk's records. Rejected ids stay dirty and are retried on the next sync.
    await markLocalChangesAsSynced(database, chunk.localChanges, pushResult.experimentalRejectedIds)
    mergeRejectedIds(allRejectedIds, pushResult.experimentalRejectedIds)

    processedRecords += chunk.recordCount
    onChunkProgress &&
      onChunkProgress({
        chunkIndex,
        chunkCount: chunks.length,
        recordsInChunk: chunk.recordCount,
        totalRecords,
        processedRecords,
      })
  }

  return {
    rejectedIds: Object.keys(allRejectedIds).length ? allRejectedIds : null,
    chunksPushed: chunks.length,
  }
}

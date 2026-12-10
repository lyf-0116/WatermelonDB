// @flow

import type { SyncConflictInfo } from './index'

/**
 * Thrown by `synchronize()` when `conflictPolicy: 'error'` is used and at least one record
 * was changed both locally and on the remote server since the last sync.
 *
 * The failed sync does not advance `lastPulledAt` and leaves all local changes in place,
 * so the caller can inspect `conflicts`, resolve them in the UI, and run `synchronize()` again.
 */
export default class SyncConflictError extends Error {
  conflicts: SyncConflictInfo[]

  constructor(conflicts: SyncConflictInfo[]) {
    super(
      `[Sync] ${conflicts.length} record(s) were changed both locally and remotely; ` +
        `conflictPolicy is set to 'error', so the sync was aborted before applying them.`,
    )
    this.name = 'SyncConflictError'
    this.conflicts = conflicts
  }
}

### Highlights

### BREAKING CHANGES

### Deprecations

### New features

- [Sync] Added `onConflict` callback and `conflictPolicy: 'merge' | 'notify' | 'error'` (with `SyncConflictError`) so concurrent edits to the same record are observable to the caller instead of being silently merged/overwritten
- [Sync] Added `pushBatchSize` for chunked, checkpointed push: acknowledged chunks are marked synced immediately, so an interrupted sync resumes with only unacknowledged changes and does not re-upload sent records
- [Query] `Query.observe()` simple-query subscriptions now register before the initial fetch and replay in-flight change sets, fixing lists that occasionally missed a newly inserted record until remount

### Fixes

- [LokiJS] Multitab sync issue fix
- [Android] Added linker flag for building with 16kB page alignment
- [TS] make catchError visible to typescript

### Performance

### Changes

- Updated better-sqlite3 to 11.9.1

### Internal

- Updated internal dependencies
- Updated documentation scripts

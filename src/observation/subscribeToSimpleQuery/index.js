// @flow

import { logError } from '../../utils/common'
import { type Unsubscribe } from '../../utils/subscriptions'

import type Query from '../../Query'
import type Model from '../../Model'
import type { CollectionChangeSet } from '../../Collection'

import type { Matcher } from '../encodeMatcher'

export default function subscribeToSimpleQuery<Record: Model>(
  query: Query<Record>,
  subscriber: (Record[]) => void,
  // if true, emissions will always be made on collection change -- this is an internal hack needed by
  // observeQueryWithColumns
  alwaysEmit: boolean = false,
): Unsubscribe {
  let matcher: ?Matcher<Record> = null
  let unsubscribed = false
  let unsubscribe = null
  let initialEmitted = false
  let matchingRecords: Record[] = []
  // Change sets that arrive while the initial query is still in flight (async adapters can run the
  // initial SELECT concurrently with a write). They are replayed against the initial snapshot after
  // the first emission, so a record inserted in that window is added to the list immediately and
  // no refresh requires remounting the screen.
  const pendingChangeSets: CollectionChangeSet<Record>[] = []

  const emitCopy = (): void => {
    if (!unsubscribed) {
      subscriber(matchingRecords.slice(0))
    }
  }

  const handleCollectionChanged = (changeSet: CollectionChangeSet<Record>): void => {
    if (!initialEmitted) {
      pendingChangeSets.push(changeSet)
      return
    }
    if (!matcher) {
      matcher = require('../encodeMatcher').default(query.description)
    }
    // $FlowFixMe
    const shouldEmit = require('./processChangeSet').default(changeSet, matcher, matchingRecords)
    if (shouldEmit || alwaysEmit) {
      emitCopy()
    }
  }

  // Subscribe before issuing the initial fetch so no collection change notification can be lost in
  // the gap between the initial query and the subscription being registered.
  const debugInfo = { name: 'subscribeToSimpleQuery', query, subscriber }
  unsubscribe = query.collection.experimentalSubscribe(handleCollectionChanged, debugInfo)

  // eslint-disable-next-line prefer-arrow-callback
  query.collection._fetchQuery(query, function observeQueryInitialEmission(result): void {
    if (unsubscribed) {
      return
    }

    if (result.error) {
      logError(result.error.toString())
      unsubscribe && unsubscribe()
      unsubscribe = null
      return
    }

    matchingRecords = result.value

    // Send initial matching records
    emitCopy()

    // Check if emitCopy haven't completed source observable to avoid memory leaks
    if (unsubscribed) {
      return
    }

    initialEmitted = true

    // Reconcile changes that happened while the initial fetch was in flight.
    if (pendingChangeSets.length) {
      if (!matcher) {
        matcher = require('../encodeMatcher').default(query.description)
      }
      let shouldEmit = alwaysEmit
      pendingChangeSets.forEach((changeSet) => {
        // $FlowFixMe
        if (require('./processChangeSet').default(changeSet, matcher, matchingRecords)) {
          shouldEmit = true
        }
      })
      pendingChangeSets.length = 0
      if (shouldEmit) {
        emitCopy()
      }
    }
  })

  return () => {
    unsubscribed = true
    unsubscribe && unsubscribe()
  }
}

import { times } from 'rambdax'

import { randomId } from '../../../utils/common'
import { appSchema, tableSchema } from '../../../Schema'
import { field } from '../../../decorators'
import Model from '../../../Model'
import Database from '../../../Database'
import LokiJSAdapter from '../../../adapters/lokijs'
import * as Q from '../../../QueryDescription'

import { synchronize, SyncConflictError } from '../../index'

jest.setTimeout(300000)

const DAY_START = 1700000000000
const ORDER_TABLE = 'pos_orders'
const PRODUCT_TABLE = 'pos_products'

const posSchema = appSchema({
  version: 1,
  tables: [
    tableSchema({
      name: ORDER_TABLE,
      columns: [
        { name: 'order_no', type: 'string' },
        { name: 'total', type: 'number' },
        { name: 'status', type: 'string' },
        { name: 'created_at', type: 'number' },
      ],
    }),
    tableSchema({
      name: PRODUCT_TABLE,
      columns: [
        { name: 'name', type: 'string' },
        { name: 'price', type: 'number' },
        { name: 'updated_at', type: 'number' },
      ],
    }),
  ],
})

class PosOrder extends Model {
  static table = ORDER_TABLE

  @field('order_no')
  orderNo

  @field('total')
  total

  @field('status')
  status

  @field('created_at')
  createdAt
}

class PosProduct extends Model {
  static table = PRODUCT_TABLE

  @field('name')
  name

  @field('price')
  price

  @field('updated_at')
  updatedAt
}

function makePosDb(label) {
  const adapter = new LokiJSAdapter({
    dbName: `pos-${label}-${randomId()}`,
    schema: posSchema,
    useWebWorker: false,
    useIncrementalIndexedDB: false,
  })
  return new Database({ adapter, modelClasses: [PosOrder, PosProduct] })
}

const flushAdapter = (db) => db.adapter.getLocal('__reliability_flush__')

const stripInternal = (raw) => {
  const clean = { ...raw }
  delete clean._status
  delete clean._changed
  return clean
}

class ReliabilityNetworkError extends Error {
  constructor(message = 'simulated network failure') {
    super(message)
    this.name = 'NetworkError'
  }
}

// In-memory server speaking the exact Watermelon sync protocol, with deterministic fault
// injection and two apply modes:
// - upsert (default): records keyed by id, like a correct Watermelon sync backend
// - append: created records are appended without dedup (models a naive backend that duplicates
//   re-uploaded creates; used to prove chunk checkpointing never re-sends acknowledged chunks)
function createSyncServer(options = {}) {
  const upsertStore = {}
  const appendStore = {}
  const journal = []
  let clock = 10000
  let pushCalls = 0
  let pullCalls = 0
  const pushCallRecords = []
  const pushCallOutcomes = []

  const ensureTable = (table) => {
    if (!upsertStore[table]) {
      upsertStore[table] = new Map()
    }
    if (!appendStore[table]) {
      appendStore[table] = []
    }
  }
  const nextTs = () => {
    clock += 1
    return clock
  }

  const seed = (table, record) => {
    ensureTable(table)
    const clean = stripInternal(record)
    const ts = nextTs()
    upsertStore[table].set(clean.id, { ...clean })
    journal.push({ ts, table, kind: 'created', id: clean.id, record: { ...clean } })
    return ts
  }

  const applyChanges = (changes) => {
    Object.keys(changes).forEach((table) => {
      ensureTable(table)
      const tableChanges = changes[table] || {}
      ;(tableChanges.created || []).forEach((raw) => {
        const record = stripInternal(raw)
        const ts = nextTs()
        if (options.appendMode) {
          appendStore[table].push({ ...record })
        } else {
          upsertStore[table].set(record.id, { ...record })
        }
        journal.push({ ts, table, kind: 'created', id: record.id, record: { ...record } })
      })
      ;(tableChanges.updated || []).forEach((raw) => {
        const record = stripInternal(raw)
        const ts = nextTs()
        if (options.appendMode) {
          appendStore[table].push({ ...record })
        } else {
          upsertStore[table].set(record.id, {
            ...(upsertStore[table].get(record.id) || {}),
            ...record,
          })
        }
        journal.push({ ts, table, kind: 'updated', id: record.id, record: { ...record } })
      })
      ;(tableChanges.deleted || []).forEach((id) => {
        const ts = nextTs()
        if (!options.appendMode) {
          upsertStore[table].delete(id)
        }
        journal.push({ ts, table, kind: 'deleted', id })
      })
    })
  }

  const pullChanges = async ({ lastPulledAt }) => {
    pullCalls += 1
    const pullFault = options.pullFaultHook ? options.pullFaultHook({ call: pullCalls }) : null
    if (pullFault === 'reject') {
      throw new ReliabilityNetworkError('pull connection failed')
    }

    const since = lastPulledAt || 0
    const latest = new Map()
    journal.forEach((entry) => {
      if (entry.ts > since) {
        latest.set(`${entry.table}\u0000${entry.id}`, entry)
      }
    })
    const changes = {}
    latest.forEach((entry) => {
      if (!changes[entry.table]) {
        changes[entry.table] = { created: [], updated: [], deleted: [] }
      }
      if (entry.kind === 'deleted') {
        changes[entry.table].deleted.push(entry.id)
      } else if (entry.kind === 'created') {
        changes[entry.table].created.push({ ...entry.record })
      } else {
        changes[entry.table].updated.push({ ...entry.record })
      }
    })
    return { changes, timestamp: clock }
  }

  const pushChanges = async (args) => {
    pushCalls += 1
    const idsByTable = {}
    Object.keys(args.changes || {}).forEach((table) => {
      const tableChanges = args.changes[table] || {}
      idsByTable[table] = [
        ...(tableChanges.created || []).map((raw) => raw.id),
        ...(tableChanges.updated || []).map((raw) => raw.id),
        ...(tableChanges.deleted || []),
      ]
    })
    pushCallRecords.push({ call: pushCalls, idsByTable })

    const fault = options.pushFaultHook
      ? options.pushFaultHook({ call: pushCalls, changes: args.changes })
      : null

    if (fault === 'reject') {
      pushCallOutcomes.push({ call: pushCalls, ok: false })
      throw new ReliabilityNetworkError(
        'push connection failed before the server accepted the batch',
      )
    }

    applyChanges(args.changes)

    if (fault === 'apply-then-reject') {
      pushCallOutcomes.push({ call: pushCalls, ok: false })
      throw new ReliabilityNetworkError('connection dropped mid-upload after the server applied it')
    }

    pushCallOutcomes.push({ call: pushCalls, ok: true })
    return options.pushResult ? options.pushResult({ call: pushCalls, changes: args.changes }) : {}
  }

  return {
    seed,
    pullChanges,
    pushChanges,
    get pushCallCount() {
      return pushCalls
    },
    get pullCallCount() {
      return pullCalls
    },
    pushCallRecords,
    pushCallOutcomes,
    upsertIds: (table) => Array.from((upsertStore[table] || new Map()).keys()),
    appendIds: (table) => (appendStore[table] || []).map((record) => record.id),
    getRecord: (table, id) =>
      upsertStore[table]?.get(id) || (appendStore[table] || []).find((r) => r.id === id) || null,
  }
}

async function createOfflineOrders(db, count, seedLabel) {
  const orders = db.get(ORDER_TABLE)
  const ids = times((index) => `ORDER-${seedLabel}-${index}`, count)
  await db.write(async () => {
    await db.batch(
      ...ids.map((id, index) =>
        orders.prepareCreateFromDirtyRaw({
          id,
          order_no: `NO-${seedLabel}-${index}`,
          total: 100 + index,
          status: 'open',
          created_at: DAY_START + index,
        }),
      ),
    )
  })
  return ids
}

async function rawStatus(db, table, id) {
  const record = await db.get(table).find(id)
  return record._raw._status
}

async function syncWithRecovery(db, server, options = {}, maxAttempts = 12) {
  const conflicts = []
  let lastError = null
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      await synchronize({
        database: db,
        pullChanges: (args) => server.pullChanges(args),
        pushChanges: (args) => server.pushChanges(args),
        log: options.log || {},
        pushBatchSize: options.pushBatchSize,
        conflictPolicy: options.conflictPolicy,
        onConflict: (conflict) => {
          conflicts.push(conflict)
          options.onConflict && options.onConflict(conflict)
        },
      })
      return { ok: true, attempts: attempt, conflicts, lastError: null }
    } catch (error) {
      lastError = error
      await Promise.resolve()
    }
  }
  return { ok: false, attempts: maxAttempts, conflicts, lastError }
}

function mulberry32(seed) {
  let state = seed
  return function random() {
    state += 0x6d2b79f5
    let value = state
    value = Math.imul(value ^ (value >>> 15), value | 1)
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61)
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296
  }
}

// Registers the today-orders subscription used by the POS cashier screen and records every list.
function observeTodayOrders(db) {
  const query = db
    .get(ORDER_TABLE)
    .query(Q.where('status', 'open'), Q.where('created_at', Q.gte(DAY_START)))
  const emissions = []
  const subscription = query.observe().subscribe((records) => {
    emissions.push(records.map((record) => record.id))
  })
  return {
    query,
    emissions,
    latestIds: () => emissions[emissions.length - 1] || [],
    unsubscribe: () => subscription.unsubscribe(),
  }
}

describe('POS offline sync reliability', () => {
  it('G1: all offline orders survive failed syncs and reach the server exactly once', async () => {
    const db = makePosDb('g1')
    const server = createSyncServer({
      pullFaultHook: ({ call }) => (call === 1 ? 'reject' : null),
      pushFaultHook: ({ call }) => (call === 1 || call === 2 ? 'reject' : null),
    })
    const observer = observeTodayOrders(db)

    const orderIds = await createOfflineOrders(db, 15, 'G1')
    await flushAdapter(db)
    expect(observer.latestIds().sort()).toEqual([...orderIds].sort())

    // First sync fails at pull; nothing is marked and every local order remains a pending create.
    await expect(
      synchronize({
        database: db,
        pullChanges: (args) => server.pullChanges(args),
        pushChanges: (args) => server.pushChanges(args),
      }),
    ).rejects.toBeInstanceOf(ReliabilityNetworkError)
    await flushAdapter(db)
    for (const id of orderIds) {
      expect(await rawStatus(db, ORDER_TABLE, id)).toBe('created')
    }

    const result = await syncWithRecovery(db, server)
    expect(result.ok).toBe(true)

    const serverIds = server.upsertIds(ORDER_TABLE).sort()
    expect(serverIds).toEqual([...orderIds].sort())
    expect(new Set(serverIds).size).toBe(orderIds.length)
    for (const id of orderIds) {
      expect(await rawStatus(db, ORDER_TABLE, id)).toBe('synced')
    }
    observer.unsubscribe()
  })

  it('G2: concurrent price edits are reported to the caller, never silently overwritten', async () => {
    const server = createSyncServer()
    server.seed(PRODUCT_TABLE, { id: 'P1', name: 'cola', price: 10 })

    const dbA = makePosDb('g2a')
    const dbB = makePosDb('g2b')
    await syncWithRecovery(dbA, server)
    await syncWithRecovery(dbB, server)

    const productA = await dbA.get(PRODUCT_TABLE).find('P1')
    const productB = await dbB.get(PRODUCT_TABLE).find('P1')

    await dbA.write(() =>
      productA.update((product) => {
        product.price = 11
      }),
    )
    const syncA = await syncWithRecovery(dbA, server)
    expect(syncA.ok).toBe(true)
    expect(server.getRecord(PRODUCT_TABLE, 'P1').price).toBe(11)

    await dbB.write(() =>
      productB.update((product) => {
        product.price = 12
      }),
    )

    const conflictEvents = []
    const log = {}
    const syncB = await syncWithRecovery(dbB, server, {
      log,
      onConflict: (conflict) => conflictEvents.push(conflict),
    })
    expect(syncB.ok).toBe(true)

    expect(conflictEvents).toHaveLength(1)
    expect(conflictEvents[0].table).toBe(PRODUCT_TABLE)
    expect(conflictEvents[0].local.id).toBe('P1')
    expect(conflictEvents[0].changedColumns).toContain('price')
    expect(conflictEvents[0].local.price).toBe(12)
    expect(conflictEvents[0].remote.price).toBe(11)
    expect(conflictEvents[0].resolved.price).toBe(12)
    expect(log.resolvedConflicts).toHaveLength(1)
    expect(log.resolvedConflicts[0].local.id).toBe('P1')
    expect(log.resolvedConflicts[0].local.price).toBe(12)
    expect(String(log.resolvedConflicts[0].local._changed).split(',')).toContain('price')
    expect(log.resolvedConflicts[0].remote).toMatchObject({ id: 'P1', price: 11 })

    // The later push carries the merged result; the server ends with one record, no duplication.
    expect(server.upsertIds(PRODUCT_TABLE)).toEqual(['P1'])
    expect(server.getRecord(PRODUCT_TABLE, 'P1').price).toBe(12)
  })

  it('G2 strict policy: conflict rejects synchronize and keeps the local edit', async () => {
    const server = createSyncServer()
    server.seed(PRODUCT_TABLE, { id: 'P9', name: 'water', price: 1 })
    const dbA = makePosDb('g2sA')
    const dbB = makePosDb('g2sB')
    await syncWithRecovery(dbA, server)
    await syncWithRecovery(dbB, server)

    const productA = await dbA.get(PRODUCT_TABLE).find('P9')
    const productB = await dbB.get(PRODUCT_TABLE).find('P9')
    await dbA.write(() =>
      productA.update((product) => {
        product.price = 2
      }),
    )
    await syncWithRecovery(dbA, server)
    await dbB.write(() =>
      productB.update((product) => {
        product.price = 3
      }),
    )

    const pulledAtBefore = await dbB.adapter.getLocal('__watermelon_last_pulled_at')
    const error = await synchronize({
      database: dbB,
      pullChanges: (args) => server.pullChanges(args),
      pushChanges: (args) => server.pushChanges(args),
      conflictPolicy: 'error',
    }).catch((caught) => caught)

    expect(error).toBeInstanceOf(SyncConflictError)
    expect(error.conflicts).toHaveLength(1)
    expect(error.conflicts[0].changedColumns).toContain('price')
    expect(await rawStatus(dbB, PRODUCT_TABLE, 'P9')).toBe('updated')
    const rawB = await dbB
      .get(PRODUCT_TABLE)
      .find('P9')
      .then((record) => record._raw)
    expect(rawB.price).toBe(3)
    const pulledAtAfter = await dbB.adapter.getLocal('__watermelon_last_pulled_at')
    expect(pulledAtAfter).toBe(pulledAtBefore)

    // Caller resolves and retries with the default merge policy; sync completes.
    const retry = await syncWithRecovery(dbB, server)
    expect(retry.ok).toBe(true)
    expect(server.getRecord(PRODUCT_TABLE, 'P9').price).toBe(3)
  })

  it('G3: chunked resume never re-uploads acknowledged chunks and leaves no duplicates', async () => {
    const server = createSyncServer({
      appendMode: true,
      pushFaultHook: ({ call }) => (call === 2 ? 'reject' : null),
    })
    const db = makePosDb('g3')
    const orderIds = await createOfflineOrders(db, 10, 'G3')

    const firstAttempt = syncWithRecovery(db, server, { pushBatchSize: 3 }, 1)
    const firstResult = await firstAttempt
    expect(firstResult.ok).toBe(false)
    expect(firstResult.lastError).toBeInstanceOf(ReliabilityNetworkError)

    // Chunk 0 (3 orders) was acknowledged and marked; the failed chunk and the rest stay dirty.
    expect(server.appendIds(ORDER_TABLE)).toHaveLength(3)
    const stillPending = []
    for (const id of orderIds) {
      const status = await rawStatus(db, ORDER_TABLE, id)
      if (status !== 'synced') {
        stillPending.push(id)
      }
    }
    expect(stillPending).toHaveLength(7)

    const resumed = await syncWithRecovery(db, server, { pushBatchSize: 3 })
    expect(resumed.ok).toBe(true)

    const appendedIds = server.appendIds(ORDER_TABLE)
    expect(appendedIds.sort()).toEqual([...orderIds].sort())
    expect(new Set(appendedIds).size).toBe(10)

    // No record id that lived in a successfully acknowledged push call is sent again later.
    const firstSuccessCallById = new Map()
    server.pushCallRecords.forEach(({ call, idsByTable }) => {
      const ids = idsByTable[ORDER_TABLE] || []
      // Calls that failed (call 2) are not acknowledgements; the engine retries their ids.
      const callFailed = call === 2
      if (!callFailed) {
        ids.forEach((id) => {
          if (!firstSuccessCallById.has(id)) {
            firstSuccessCallById.set(id, call)
          }
        })
      }
    })
    server.pushCallRecords.forEach(({ call, idsByTable }) => {
      ;(idsByTable[ORDER_TABLE] || []).forEach((id) => {
        const ackCall = firstSuccessCallById.get(id)
        if (ackCall && call > ackCall) {
          throw new Error(
            `Order ${id} was re-uploaded in push call ${call} after ack at call ${ackCall}`,
          )
        }
      })
    })

    for (const id of orderIds) {
      expect(await rawStatus(db, ORDER_TABLE, id)).toBe('synced')
    }
  })

  it('G4: a new order appears in the subscribed list immediately, including during initial fetch race', async () => {
    const db = makePosDb('g4-race')
    const adapter = db.adapter.underlyingAdapter
    const originalQuery = adapter.query.bind(adapter)
    jest
      .spyOn(adapter, 'query')
      .mockImplementation((query, callback) =>
        originalQuery(query, (result) => setTimeout(() => callback(result), 12)),
      )

    const observer = observeTodayOrders(db)
    // Create immediately while the (delayed) initial query is still in flight, so the insert
    // notification races the initial subscription registration.
    const ids = await createOfflineOrders(db, 3, 'G4RACE')

    const deadline = Date.now() + 3000
    while (Date.now() < deadline && observer.latestIds().length < 3) {
      await new Promise((resolve) => setTimeout(resolve, 20))
    }
    expect(observer.latestIds().sort()).toEqual([...ids].sort())
    observer.unsubscribe()
    adapter.query.mockRestore()
  })

  it('matrix: 200 randomized weak-network and concurrency groups all satisfy the guarantees', async () => {
    const failures = []
    const stats = {
      groups: 0,
      orderGroups: 0,
      concurrentGroups: 0,
      chunkedGroups: 0,
      conflictsObserved: 0,
    }

    for (let seed = 1; seed <= 200; seed += 1) {
      const rng = mulberry32(0x9e3779b9 ^ (seed * 2654435761))
      const label = `M${seed}`
      try {
        const chunked = rng() < 0.5
        const concurrent = rng() < 0.45
        const failBudget = 1 + Math.floor(rng() * 3)
        let pushFailuresLeft = failBudget
        let pullFailuresLeft = rng() < 0.5 ? 1 + Math.floor(rng() * 2) : 0
        const server = createSyncServer({
          pushFaultHook: () => {
            if (pushFailuresLeft > 0) {
              pushFailuresLeft -= 1
              return rng() < 0.75 ? 'reject' : 'apply-then-reject'
            }
            return null
          },
          pullFaultHook: () => {
            if (pullFailuresLeft > 0) {
              pullFailuresLeft -= 1
              return 'reject'
            }
            return null
          },
        })

        const db = makePosDb(label)
        const observer = observeTodayOrders(db)
        const orderCount = 1 + Math.floor(rng() * 18)
        const orderIds = await createOfflineOrders(db, orderCount, label)
        await flushAdapter(db)
        if (observer.latestIds().length !== orderCount) {
          failures.push(
            `group ${seed}: observer missing new orders (got ${observer.latestIds().length}/${orderCount})`,
          )
        }
        stats.orderGroups += 1
        stats.chunkedGroups += chunked ? 1 : 0

        let dbB = null
        let conflictEvents = []
        if (concurrent) {
          stats.concurrentGroups += 1
          server.seed(PRODUCT_TABLE, { id: `P-${seed}`, name: 'product', price: 10 })
          dbB = makePosDb(`${label}B`)
          await syncWithRecovery(db, server)
          await syncWithRecovery(dbB, server)

          const productA = await db.get(PRODUCT_TABLE).find(`P-${seed}`)
          const productB = await dbB.get(PRODUCT_TABLE).find(`P-${seed}`)
          const priceA = 100 + Math.floor(rng() * 900)
          const priceB = 100 + Math.floor(rng() * 900)
          await db.write(() =>
            productA.update((product) => {
              product.price = priceA
            }),
          )
          const syncA = await syncWithRecovery(db, server)
          if (!syncA.ok) {
            failures.push(
              `group ${seed}: client A never synced product edit (${syncA.lastError?.message})`,
            )
          }
          await dbB.write(() =>
            productB.update((product) => {
              product.price = priceB
            }),
          )
          const syncB = await syncWithRecovery(dbB, server, {
            pushBatchSize: chunked ? 4 : undefined,
            onConflict: (conflict) => conflictEvents.push(conflict),
          })
          if (!syncB.ok) {
            failures.push(`group ${seed}: client B never synced (${syncB.lastError?.message})`)
          }
          if (conflictEvents.length === 0) {
            failures.push(`group ${seed}: concurrent price edit was not reported as a conflict`)
          } else {
            stats.conflictsObserved += conflictEvents.length
            if (
              !conflictEvents.some(
                (c) => c.changedColumns.includes('price') && c.local.id === `P-${seed}`,
              )
            ) {
              failures.push(`group ${seed}: conflict payload missing price column/id`)
            }
          }
          const finalProduct = server.getRecord(PRODUCT_TABLE, `P-${seed}`)
          if (!finalProduct || ![priceA, priceB].includes(finalProduct.price)) {
            failures.push(
              `group ${seed}: product convergence broken, server price=${finalProduct?.price}`,
            )
          }
        }

        const primary = await syncWithRecovery(db, server, {
          pushBatchSize: chunked ? 4 : undefined,
        })
        if (!primary.ok) {
          failures.push(
            `group ${seed}: orders never finished syncing (${primary.lastError?.message})`,
          )
        }

        const clientOrderIds = await db.get(ORDER_TABLE).query().fetchIds()
        const missingClient = orderIds.filter((id) => !clientOrderIds.includes(id))
        if (missingClient.length) {
          failures.push(`group ${seed}: client missing orders ${missingClient.join(',')}`)
        }

        const serverOrderIds = server.upsertIds(ORDER_TABLE)
        const missingServer = orderIds.filter((id) => !serverOrderIds.includes(id))
        if (missingServer.length) {
          failures.push(`group ${seed}: server missing orders ${missingServer.join(',')}`)
        }
        if (
          new Set(serverOrderIds).size !== serverOrderIds.length ||
          serverOrderIds.length !== orderCount
        ) {
          failures.push(
            `group ${seed}: upsert server order count ${serverOrderIds.length} != ${orderCount}`,
          )
        }

        // Checkpoint invariant for chunked pushes: once an order id was part of a call the server
        // acknowledged (resolved), it must never be uploaded again in a later push call.
        if (chunked) {
          const outcomeByCall = new Map(
            server.pushCallOutcomes.map((outcome) => [outcome.call, outcome.ok]),
          )
          const firstAckCallById = new Map()
          server.pushCallRecords.forEach(({ call, idsByTable }) => {
            if (!outcomeByCall.get(call)) {
              return
            }
            ;(idsByTable[ORDER_TABLE] || []).forEach((id) => {
              if (!firstAckCallById.has(id)) {
                firstAckCallById.set(id, call)
              }
            })
          })
          server.pushCallRecords.forEach(({ call, idsByTable }) => {
            ;(idsByTable[ORDER_TABLE] || []).forEach((id) => {
              const ackCall = firstAckCallById.get(id)
              if (ackCall && call > ackCall) {
                failures.push(
                  `group ${seed}: order ${id} re-uploaded after ack at call ${ackCall} in call ${call}`,
                )
              }
            })
          })
        }

        if (primary.ok) {
          for (const id of orderIds) {
            const status = await rawStatus(db, ORDER_TABLE, id)
            if (status !== 'synced') {
              failures.push(`group ${seed}: order ${id} left local status ${status}`)
              break
            }
          }
        }

        if (observer.latestIds().length !== orderCount) {
          failures.push(
            `group ${seed}: final observer list length ${observer.latestIds().length} != ${orderCount}`,
          )
        }
        observer.unsubscribe()
        try {
          db.adapter.underlyingAdapter._driver?.loki?.close?.()
          dbB?.adapter?.underlyingAdapter?._driver?.loki?.close?.()
        } catch (_) {
          // in-memory adapters are discarded with the test worker
        }
        stats.groups += 1
      } catch (error) {
        failures.push(`group ${seed} threw: ${error?.stack || error}`)
      }
    }

    // eslint-disable-next-line no-console
    console.log(
      `TASK_MATRIX groups=${stats.groups} orderGroups=${stats.orderGroups} concurrent=${stats.concurrentGroups} chunked=${stats.chunkedGroups} conflicts=${stats.conflictsObserved} failures=${failures.length}`,
    )
    expect(failures).toEqual([])
  })

  it('performance: 1000 changes sync under 3s and bounded memory', async () => {
    const N = 1000
    const db = makePosDb('perf-push')
    const orders = db.get(ORDER_TABLE)
    const ids = times((index) => `PERF-O-${index}`, N)
    await db.write(async () => {
      await db.batch(
        ...ids.map((id, index) =>
          orders.prepareCreateFromDirtyRaw({
            id,
            order_no: `PERF-${index}`,
            total: index % 500,
            status: 'open',
            created_at: DAY_START + index,
          }),
        ),
      )
    })
    if (global.gc) {
      global.gc()
    }
    const memoryBefore = process.memoryUsage()
    const pushStart = performance.now()
    await synchronize({
      database: db,
      pullChanges: async () => ({ changes: {}, timestamp: 5000 }),
      pushChanges: async () => {},
    })
    const pushMs = performance.now() - pushStart
    if (global.gc) {
      global.gc()
    }
    const memoryAfterPush = process.memoryUsage()

    const remoteOrders = times(
      (index) => ({
        id: `PERF-R-${index}`,
        order_no: `R-${index}`,
        total: index % 500,
        status: 'open',
        created_at: DAY_START + index,
      }),
      N,
    )
    const dbRemote = makePosDb('perf-pull')
    const pullStart = performance.now()
    await synchronize({
      database: dbRemote,
      pullChanges: async () => ({
        changes: { [ORDER_TABLE]: { created: remoteOrders, updated: [], deleted: [] } },
        timestamp: 6000,
      }),
      pushChanges: async () => {},
    })
    const pullMs = performance.now() - pullStart
    expect(await dbRemote.get(ORDER_TABLE).query().fetchCount()).toBe(N)

    const rssDeltaMB = (memoryAfterPush.rss - memoryBefore.rss) / 1048576
    const heapDeltaMB = (memoryAfterPush.heapUsed - memoryBefore.heapUsed) / 1048576
    // eslint-disable-next-line no-console
    console.log(
      `TASK_PERF push1000Ms=${pushMs.toFixed(1)} pullApply1000Ms=${pullMs.toFixed(1)} rssDeltaMB=${rssDeltaMB.toFixed(1)} heapDeltaMB=${heapDeltaMB.toFixed(1)} rssMB=${(memoryAfterPush.rss / 1048576).toFixed(1)}`,
    )

    // Acceptance line from the task: 3s is accepted (2s is the target).
    expect(pushMs).toBeLessThan(3000)
    expect(pullMs).toBeLessThan(3000)
    // Hard memory rejection line is 150MB of sync-attributed growth.
    expect(heapDeltaMB).toBeLessThan(150)
    expect(rssDeltaMB).toBeLessThan(150)
  })
})

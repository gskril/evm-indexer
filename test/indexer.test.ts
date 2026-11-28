import { afterAll, afterEach, expect, test } from 'bun:test'
import { SQL } from 'bun'
import { createIndexer, PreflightError } from '../src/index.ts'
import { COUNTER, COUNTER2, counterAbi, INC, MockChain, type MockLog } from './mock-chain.ts'
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const A = '0x00000000000000000000000000000000000000a1'
const B = '0x00000000000000000000000000000000000000b2'
const chains: MockChain[] = []
const indexers: any[] = []
afterEach(async () => { await Promise.all(indexers.splice(0).map((i) => i.close().catch(() => {}))); chains.splice(0).forEach((c) => c.stop()) })

// TEST_DATABASE_URL=postgres://... runs every test against Postgres (one schema per database).
const PG = process.env.TEST_DATABASE_URL
const schemas: string[] = []
afterAll(async () => {
  if (!PG || schemas.length === 0) return
  const sql = new SQL(PG)
  for (const s of schemas) await sql.unsafe(`DROP SCHEMA IF EXISTS "${s}" CASCADE`)
  await sql.close()
})
const tmpFile = () => join(mkdtempSync(join(tmpdir(), 'evmidx-')), 'idx.db')
/** A database that can be shared by several indexers (a file, or a Postgres schema). */
const sharedDb = () => {
  if (!PG) return { database: tmpFile() }
  const databaseSchema = `t_${process.pid}_${schemas.length}_${Date.now() % 1e6}`
  schemas.push(databaseSchema)
  return { database: PG, databaseSchema }
}
const freshDb = () => (PG ? sharedDb() : { database: ':memory:' })

function chain(n: number, logsAt?: (i: number) => MockLog[]) {
  const c = new MockChain(n, logsAt).start()
  chains.push(c)
  return c
}
function indexer(c: MockChain, opts: Record<string, any> = {}, onInc?: (amount: bigint) => unknown) {
  const ix = createIndexer({
    chainId: 31337, rpc: c.url, ...freshDb(), tipDistance: 3, pollingIntervalMs: 30, log: () => {},
    schema: {
      totals: { primaryKey: 'who', columns: { who: 'hex', total: 'bigint' } },
      incs: { primaryKey: 'id', columns: { id: 'text', who: 'hex', amount: 'bigint', block: 'bigint' } },
    },
    contracts: { Counter: { abi: counterAbi, address: COUNTER, startBlock: 0 } },
    ...opts,
  })
  ix.on('Counter:Inc', async ({ event, db }) => {
    await onInc?.(event.args.amount)
    await db.insert('incs', { id: event.id, who: event.args.who, amount: event.args.amount, block: event.block.number })
    await db.upsert('totals', { who: event.args.who, total: event.args.amount }, (r) => ({ total: r.total + event.args.amount }))
  })
  indexers.push(ix)
  return ix
}
/** This instance's own tables. */
const state = (ix: any) => read(ix, (t: string) => ix.store.table(t))
/** The public views (what an API would query). */
const viewState = (ix: any) => read(ix, (t: string) => ix.store.view(t))
async function read(ix: any, name: (t: string) => string) {
  const rows = await ix.store.all(`SELECT * FROM ${name('totals')}`)
  const totals = new Map<string, bigint>(rows.map((r: any) => { const d = ix.store.decode('totals', r); return [d.who, d.total] }))
  const incs = Number((await ix.store.all(`SELECT count(*) AS c FROM ${name('incs')}`))[0].c)
  return { totals, incs }
}
const truth = (c: MockChain) => ({ totals: c.totals(), incs: c.blocks.reduce((n, b) => n + b.logs.filter((l) => (l.address ?? COUNTER) === COUNTER).length, 0) })
async function until(cond: () => boolean, ms = 5000) {
  const t = Date.now()
  while (!cond()) { if (Date.now() - t > ms) throw new Error('timeout'); await Bun.sleep(10) }
}
const every3 = (i: number): MockLog[] => (i % 3 === 0 ? [{ who: i % 2 ? A : B, amount: BigInt(i) }] : [])

test('backfill + tip matches chain', async () => {
  const c = chain(100, every3)
  const ix = indexer(c)
  await ix.start()
  for (let i = 0; i < 10; i++) c.mine([{ who: A, amount: 1n }])
  await until(() => ix.currentBlock === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
})

test('tip reorg (depth 3) with different logs is fully reverted', async () => {
  const c = chain(50, every3)
  c.finalizedLag = 20
  const ix = indexer(c)
  await ix.start()
  for (let i = 0; i < 5; i++) c.mine([{ who: A, amount: 100n }])
  await until(() => ix.currentBlock === BigInt(c.head()))
  c.reorg(3, [[{ who: B, amount: 7n }], [], [{ who: A, amount: 1n }, { who: B, amount: 2n }], []])
  await until(() => ix.currentBlock === BigInt(c.head()) && ix.metrics.reorgs > 0)
  expect(await state(ix)).toEqual(truth(c))
  expect(ix.metrics.reorgs).toBe(1)
})

test('deep reorg inside the verified catch-up range is reverted', async () => {
  const c = chain(200, every3)
  c.finalizedLag = 60 // ~60 unfinalized blocks indexed via range catch-up
  const ix = indexer(c, { tipDistance: 3 })
  await ix.start()
  c.mine()
  await until(() => ix.currentBlock === BigInt(c.head()))
  c.reorg(30, Array.from({ length: 31 }, (_, i) => [{ who: A, amount: BigInt(1000 + i) }]))
  await until(() => ix.currentBlock === BigInt(c.head()) && ix.metrics.reorgs > 0)
  expect(await state(ix)).toEqual(truth(c))
})

test('same-height replacement head seen over websocket triggers reorg', async () => {
  const c = chain(40, every3)
  c.finalizedLag = 10
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 60_000 })
  await ix.start()
  await until(() => ix.headMode === 'ws')
  c.mine([{ who: A, amount: 5n }])
  await until(() => ix.currentBlock === BigInt(c.head()))
  c.reorg(1, [[{ who: B, amount: 9n }]]) // same height, new hash
  await until(() => ix.metrics.reorgs > 0 && ix.currentBlock === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
})

test('websocket drop falls back to http polling and keeps indexing', async () => {
  const c = chain(20)
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 30 })
  await ix.start()
  await until(() => ix.headMode === 'ws')
  c.closeSockets()
  await until(() => ix.headMode === 'http')
  c.wsSilent = true // ws reconnects but delivers nothing; polling must carry on
  for (let i = 0; i < 5; i++) c.mine([{ who: A, amount: 1n }])
  await until(() => ix.currentBlock === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
})

test('silent websocket is detected by the stale watchdog', async () => {
  const c = chain(20)
  c.wsSilent = true
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 30, wsStaleAfterMs: 200 })
  await ix.start()
  c.mine([{ who: A, amount: 3n }])
  await until(() => ix.currentBlock === BigInt(c.head()), 3000)
  expect(await state(ix)).toEqual(truth(c))
})

test('bloom lets tip skip eth_getLogs for blocks without matches', async () => {
  const c = chain(10)
  c.finalizedLag = 0
  const ix = indexer(c)
  await ix.start()
  const before = c.calls.eth_getLogs ?? 0
  for (let i = 0; i < 20; i++) { c.mine(i === 10 ? [{ who: A, amount: 1n }] : []); await Bun.sleep(40) }
  await until(() => ix.currentBlock === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
  expect((c.calls.eth_getLogs ?? 0) - before).toBeLessThanOrEqual(2)
})

test('non-archive node is rejected before indexing', async () => {
  const c = chain(10)
  c.archive = false
  await expect(indexer(c).start()).rejects.toBeInstanceOf(PreflightError)
})

test('handler failure leaves no partial state (atomic chunks)', async () => {
  const c = chain(30, every3)
  const ix = indexer(c, { initialBlockRange: 100 }, (amount) => { if (amount === 21n) throw new Error('boom') })
  await expect(ix.start()).rejects.toThrow('boom')
  expect((await state(ix)).incs).toBe(0)
  expect(await ix.store.cursor()).toBeUndefined()
})

test('reindex replays cached logs with zero RPC calls', async () => {
  const c = chain(60, every3)
  c.finalizedLag = 0
  const ix = indexer(c, { stopAtBlock: 60 })
  await ix.start()
  const before = await state(ix)
  const calls = { ...c.calls }
  await ix.reindex()
  expect(await state(ix)).toEqual(before)
  expect(c.calls).toEqual(calls)
})

test('relative startBlock + setup seeds state atomically and is persisted', async () => {
  const c = chain(100, every3)
  c.finalizedLag = 0
  const ix = indexer(c, { contracts: { Counter: { abi: counterAbi, address: COUNTER, startBlock: -10 } }, stopAtBlock: 100 })
  let seededAt = -1n
  ix.setup(async ({ db, block, client }) => {
    seededAt = block
    const v = await client.readContract<bigint>({ abi: counterAbi, address: COUNTER, functionName: 'value' })
    await db.insert('totals', { who: '0x00000000000000000000000000000000000000ff', total: v })
  })
  await ix.start()
  expect(seededAt).toBe(89n) // head 100 - 10, minus one
  expect(await ix.store.getMeta('start:Counter')).toBe('90')
  const fromBlock90 = c.blocks.slice(90).reduce((n, b) => n + b.logs.length, 0)
  expect((await state(ix)).incs).toBe(fromBlock90)
})

// ---------------------------------------------------------------- versioning

const get = async (ix: any, path: string) => { const r = (await ix.fetch(new Request(`http://x${path}`)))!; return { status: r.status, body: await r.json() } }

test('handler change: new build replays from cache (no log fetches), old views serve until it is live', async () => {
  const c = chain(80, every3)
  c.finalizedLag = 0
  const db = sharedDb()
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)
  await ix1.stop()
  expect(await viewState(ix1)).toEqual(truth(c))
  const oldIncs = (await viewState(ix1)).incs

  // Same schema and handler source; behaviour changed via a closed-over callback, which the
  // source hash can't see -> bump `version` (editing handler source changes the id on its own).
  let viewDuringReplay = -1
  const ix2 = indexer(c, { ...db, version: '2' }, async () => { if (viewDuringReplay < 0) viewDuringReplay = (await viewState(ix2)).incs })
  expect(ix2.buildId).not.toBe(ix1.buildId)
  const before = c.getLogsCalls.length
  await ix2.start()
  await until(() => ix2.status().ready)
  expect(viewDuringReplay).toBe(oldIncs) // readers still on build 1 while build 2 replays
  expect(c.getLogsCalls.slice(before).filter((f) => f.address && f.fromBlock)).toEqual([]) // no range fetches: all from cache
  expect(ix2.store.liveBuild).toBe(ix2.buildId)
  expect(await viewState(ix2)).toEqual(truth(c))
})

test('added contract: only its uncached span is fetched; rollback resumes the kept old build', async () => {
  const logsAt = (i: number): MockLog[] => (i % 4 === 0 ? [{ who: A, amount: BigInt(i) }, { who: B, amount: 1n, address: COUNTER2 }] : [])
  const c = chain(60, logsAt)
  c.finalizedLag = 0
  const db = sharedDb()
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)
  await ix1.stop()

  const ix2 = indexer(c, {
    ...db,
    schema: { totals: { primaryKey: 'who', columns: { who: 'hex', total: 'bigint' } }, incs: { primaryKey: 'id', columns: { id: 'text', who: 'hex', amount: 'bigint', block: 'bigint' } }, other: { primaryKey: 'id', columns: { id: 'text', amount: 'bigint' } } },
    contracts: { Counter: { abi: counterAbi, address: COUNTER, startBlock: 0 }, Counter2: { abi: counterAbi, address: COUNTER2, startBlock: 0 } },
  })
  ix2.on('Counter2:Inc', ({ event, db }) => db.insert('other', { id: event.id, amount: event.args.amount }))
  const before = c.getLogsCalls.length
  await ix2.start()
  await until(() => ix2.status().ready)
  const ranged = c.getLogsCalls.slice(before).filter((f) => f.fromBlock && f.address)
  expect(ranged.length).toBeGreaterThan(0)
  expect(ranged.every((f) => JSON.stringify(f.address) === JSON.stringify([COUNTER2]))).toBe(true) // Counter came from cache
  expect(await viewState(ix2)).toEqual(truth(c))
  expect(Number((await ix2.store.all(`SELECT count(*) AS c FROM ${ix2.store.view('other')}`))[0].c)).toBe(c.blocks.filter((b) => b.number % 4 === 0).length)
  await ix2.stop()

  // Roll back to build 1: its tables were kept (keepBuilds: 1), so it resumes from its cursor.
  for (let i = 0; i < 5; i++) c.mine(logsAt(c.head() + 1))
  const ix3 = indexer(c, db)
  expect(ix3.buildId).toBe(ix1.buildId)
  await ix3.start()
  await until(() => ix3.status().ready)
  expect(ix3.store.id).toBe(ix1.store.id) // lease was released by stop(), so it took the same tables back
  expect(ix3.store.liveBuild).toBe(ix1.buildId)
  expect(await viewState(ix3)).toEqual(truth(c))
  expect((await ix3.store.builds()).map((b: any) => b.id).sort()).toEqual([ix1.buildId, ix2.buildId].sort())
})

test('/health, /ready and /status', async () => {
  const c = chain(40, every3)
  c.finalizedLag = 0
  const ix = indexer(c, { ...sharedDb(), readiness: { maxHeadAgeMs: 300 } })
  expect((await get(ix, '/health')).status).toBe(200)
  expect((await get(ix, '/ready')).status).toBe(503)
  await ix.start()
  await until(() => ix.status().ready)
  const ready = await get(ix, '/ready')
  expect(ready.status).toBe(200)
  expect(ready.body).toMatchObject({ phase: 'live', build: ix.buildId, liveBuild: ix.buildId, lagBlocks: 0 })
  expect(await ix.fetch(new Request('http://x/other'))).toBeUndefined()
  // No new heads for longer than maxHeadAgeMs -> not ready (stale), but still healthy.
  await ix.stop()
  await Bun.sleep(400)
  expect((await get(ix, '/ready')).status).toBe(503)
  expect((await get(ix, '/health')).status).toBe(200)
})

test('/health fails after a fatal start error', async () => {
  const c = chain(10)
  c.archive = false
  const ix = indexer(c, sharedDb())
  await ix.start().catch(() => {})
  expect((await get(ix, '/health')).status).toBe(503)
})

test('build id changes with handler source, schema and version; stable otherwise', () => {
  const c = chain(1)
  const mk = (opts: Record<string, any>, body: (ctx: any) => void) => {
    const ix = createIndexer({ chainId: 1, rpc: c.url, database: ':memory:', schema: { t: { primaryKey: 'id', columns: { id: 'text' } } }, contracts: { Counter: { abi: counterAbi, address: COUNTER, startBlock: 0 } }, ...opts })
    ix.on('Counter:Inc', body)
    return ix.buildId
  }
  const base = mk({}, ({ db, event }) => db.insert('t', { id: event.id }))
  expect(mk({}, ({ db, event }) => db.insert('t', { id: event.id }))).toBe(base)
  expect(mk({}, ({ db, event }) => db.upsert('t', { id: event.id }))).not.toBe(base)
  expect(mk({ version: '2' }, ({ db, event }) => db.insert('t', { id: event.id }))).not.toBe(base)
  expect(mk({ schema: { t: { primaryKey: 'id', columns: { id: 'text', x: 'int' } } } }, ({ db, event }) => db.insert('t', { id: event.id }))).not.toBe(base)
})

// ---------------------------------------------------------------- several processes, one database

const logsIn = (c: MockChain, from: number, to: number) => c.blocks.filter((b) => b.number >= from && b.number <= to).reduce((n, b) => n + b.logs.length, 0)
const sharedLogs = async (ix: any, where = 'true') => Number((await ix.store.all(`SELECT count(*) AS c FROM ${ix.store.backend.name('_logs')} WHERE ${where}`))[0].c)

test('same build started while the old process still runs: new tables, new process takes the views, old one never takes them back', async () => {
  const c = chain(60, every3)
  c.finalizedLag = 5
  const db = { ...sharedDb(), leaseMs: 1500 }
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)

  const ix2 = indexer(c, db) // e.g. a redeploy that only changed an env var
  expect(ix2.buildId).toBe(ix1.buildId)
  await ix2.start()
  await until(() => ix2.status().ready)
  expect(ix2.store.id).not.toBe(ix1.store.id) // ix1 holds the lease on its tables
  expect(ix2.store.liveBuild).toBe(ix2.store.id)

  for (let i = 0; i < 5; i++) { c.mine([{ who: A, amount: 2n }]); await Bun.sleep(30) }
  await until(() => ix1.currentBlock === BigInt(c.head()) && ix2.currentBlock === BigInt(c.head()))
  await until(() => !ix1.status().ready) // its heartbeat sees it is no longer live
  expect(ix1.status().liveBuild).toBe(ix2.store.id)
  expect(await state(ix1)).toEqual(truth(c)) // the old process kept its own tables correct
  expect(await viewState(ix2)).toEqual(truth(c))
})

test('a reorg seen by one process only reverts its own tables; the shared cache holds finalized logs only', async () => {
  const c = chain(60, every3)
  c.finalizedLag = 20
  const db = sharedDb()
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)
  const ix2 = indexer(c, { ...db, version: 'b' })
  await ix2.start()
  await until(() => ix2.status().ready)

  for (let i = 0; i < 4; i++) c.mine([{ who: A, amount: 100n }])
  await until(() => ix1.currentBlock === BigInt(c.head()) && ix2.currentBlock === BigInt(c.head()))
  c.reorg(3, [[{ who: B, amount: 7n }], [], [{ who: A, amount: 1n }, { who: B, amount: 2n }], []])
  await until(() => ix1.metrics.reorgs > 0 && ix2.metrics.reorgs > 0 && ix1.currentBlock === BigInt(c.head()) && ix2.currentBlock === BigInt(c.head()))
  expect(await state(ix1)).toEqual(truth(c))
  expect(await state(ix2)).toEqual(truth(c))
  expect(await sharedLogs(ix1, `block > ${c.head() - c.finalizedLag}`)).toBe(0)
})

test('unfinalized logs move into the shared cache once finalized', async () => {
  const c = chain(30, every3)
  c.finalizedLag = 10
  const ix = indexer(c, { finalityCheckIntervalMs: 0 })
  await ix.start()
  for (let i = 0; i < 15; i++) { c.mine([{ who: A, amount: 1n }]); await Bun.sleep(40) }
  await until(() => ix.currentBlock === BigInt(c.head()))
  c.mine(); // one more head so finality is re-read after the last block
  await until(() => ix.currentBlock === BigInt(c.head()) && ix.store.cachedTo === ix.store.finalized && ix.store.finalized >= BigInt(c.head() - 11))
  const F = Number(ix.store.finalized)
  expect(await sharedLogs(ix)).toBe(logsIn(c, 0, F))
  const pending = Number((await ix.store.all(`SELECT count(*) AS c FROM ${ix.store.backend.name('_pending_logs')}`))[0].c)
  expect(pending).toBe(logsIn(c, F + 1, c.head()))
  const cov = await ix.store.getCoverage(`${COUNTER.toLowerCase()}:${INC}`)
  expect(cov?.to).toBe(BigInt(F))
  expect(await state(ix)).toEqual(truth(c))
})

test('insert of an existing primary key fails the chunk', async () => {
  const c = chain(10, (i) => (i === 3 || i === 6 ? [{ who: A, amount: 1n }] : []))
  c.finalizedLag = 0
  const ix = createIndexer({ chainId: 31337, rpc: c.url, ...freshDb(), log: () => {}, schema: { t: { primaryKey: 'who', columns: { who: 'hex' } } }, contracts: { Counter: { abi: counterAbi, address: COUNTER, startBlock: 0 } } })
  ix.on('Counter:Inc', async ({ event, db }) => { await db.insert('t', { who: event.args.who }) })
  indexers.push(ix)
  await expect(ix.start()).rejects.toThrow('insert conflict')
})

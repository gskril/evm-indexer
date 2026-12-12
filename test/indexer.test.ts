import { afterAll, afterEach, expect, test } from 'bun:test'
import { SQL } from 'bun'
import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { createIndexer, createReader, generateTypes, PreflightError, readSnapshot, readSyncStatus, RpcUnavailableError, t, table } from '../src/index.ts'
import { COUNTER, COUNTER2, counterAbi, INC, MockChain, type MockLog, registryAbi } from './mock-chain.ts'
import { isTransient } from '../src/preflight.ts'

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

function chain(n: number, logsAt?: (i: number) => MockLog[], chainId?: number) {
  const c = new MockChain(n, logsAt, chainId).start()
  chains.push(c)
  return c
}

const schema = {
  totals: table({ who: t.hex().primaryKey(), total: t.bigint().notNull() }),
  incs: table({ id: t.text().primaryKey(), who: t.hex().notNull(), amount: t.bigint().notNull(), block: t.bigint().notNull() }),
}
const CHAIN_KEYS = new Set(['maxBlockRange', 'rpc', 'rpcOutageMs', 'ws', 'pollingIntervalMs', 'stopAtBlock', 'finalityCheckIntervalMs', 'wsStaleAfterMs', 'statusLogIntervalMs', 'initialBlockRange', 'maxChunkLogs', 'maxResponseBytes', 'concurrency', 'tipDistance', 'finality', 'useBloom'])
function split(opts: Record<string, any>) {
  const chainOpts: Record<string, any> = {}
  const rest: Record<string, any> = {}
  for (const [k, v] of Object.entries(opts)) (CHAIN_KEYS.has(k) ? chainOpts : rest)[k] = v
  return { chainOpts, rest }
}

function indexer(c: MockChain, opts: Record<string, any> = {}, onInc?: (amount: bigint) => unknown) {
  const { chainOpts, rest } = split(opts)
  const ix = createIndexer({
    chains: { local: { id: c.chainId, rpc: c.url, tipDistance: 3, pollingIntervalMs: 30, ...chainOpts } },
    ...freshDb(),
    log: () => {},
    schema,
    contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 } },
    ...rest,
  })
  ix.on('Counter:Inc', async ({ event, db }) => {
    await onInc?.(event.args.amount)
    await db.insert('incs', { id: event.id, who: event.args.who, amount: event.args.amount, block: event.block.number })
    await db.upsert('totals', { who: event.args.who, total: event.args.amount }, (r) => ({ total: r.total + event.args.amount }))
  })
  indexers.push(ix)
  return ix
}

/** This instance's own tables, read through the typed Kysely builder. */
const state = (ix: any) => read(ix.store.own)
/** The public views (what an API would query). */
const viewState = (ix: any) => read(ix.db)
async function read(db: any) {
  const rows = await db.selectFrom('totals').selectAll().execute()
  const totals = new Map<string, bigint>(rows.map((r: any) => [r.who, r.total]))
  const incs = Number((await db.selectFrom('incs').select((eb: any) => eb.fn.countAll().as('c')).executeTakeFirst()).c)
  return { totals, incs }
}
const truth = (c: MockChain) => ({ totals: c.totals(), incs: c.blocks.reduce((n, b) => n + b.logs.filter((l) => (l.address ?? COUNTER) === COUNTER).length, 0) })
async function until(cond: () => boolean, ms = 5000) {
  const t0 = Date.now()
  while (!cond()) { if (Date.now() - t0 > ms) throw new Error('timeout'); await Bun.sleep(10) }
}
const every3 = (i: number): MockLog[] => (i % 3 === 0 ? [{ who: i % 2 ? A : B, amount: BigInt(i) }] : [])
const at = (ix: any) => ix.chain('local').cursor as bigint
const metrics = (ix: any) => ix.chain('local').metrics

test('backfill + tip matches chain', async () => {
  const c = chain(100, every3)
  const ix = indexer(c)
  await ix.start()
  for (let i = 0; i < 10; i++) c.mine([{ who: A, amount: 1n }])
  await until(() => at(ix) === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
})

test('tip reorg (depth 3) with different logs is fully reverted', async () => {
  const c = chain(50, every3)
  c.finalizedLag = 20
  const ix = indexer(c)
  await ix.start()
  for (let i = 0; i < 5; i++) c.mine([{ who: A, amount: 100n }])
  await until(() => at(ix) === BigInt(c.head()))
  c.reorg(3, [[{ who: B, amount: 7n }], [], [{ who: A, amount: 1n }, { who: B, amount: 2n }], []])
  await until(() => at(ix) === BigInt(c.head()) && metrics(ix).reorgs > 0)
  expect(await state(ix)).toEqual(truth(c))
  expect(metrics(ix).reorgs).toBe(1)
})

test('deep reorg inside the verified catch-up range is reverted', async () => {
  const c = chain(200, every3)
  c.finalizedLag = 60 // ~60 unfinalized blocks indexed via range catch-up
  const ix = indexer(c, { tipDistance: 3 })
  await ix.start()
  c.mine()
  await until(() => at(ix) === BigInt(c.head()))
  c.reorg(30, Array.from({ length: 31 }, (_, i) => [{ who: A, amount: BigInt(1000 + i) }]))
  await until(() => at(ix) === BigInt(c.head()) && metrics(ix).reorgs > 0)
  expect(await state(ix)).toEqual(truth(c))
})

test('same-height replacement head seen over websocket triggers reorg', async () => {
  const c = chain(40, every3)
  c.finalizedLag = 10
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 60_000 })
  await ix.start()
  await until(() => ix.chain('local').headMode === 'ws')
  c.mine([{ who: A, amount: 5n }])
  await until(() => at(ix) === BigInt(c.head()))
  c.reorg(1, [[{ who: B, amount: 9n }]]) // same height, new hash
  await until(() => metrics(ix).reorgs > 0 && at(ix) === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
})

test('websocket drop falls back to http polling and keeps indexing', async () => {
  const c = chain(20)
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 30 })
  await ix.start()
  await until(() => ix.chain('local').headMode === 'ws')
  c.closeSockets()
  await until(() => ix.chain('local').headMode === 'http')
  c.wsSilent = true // ws reconnects but delivers nothing; polling must carry on
  for (let i = 0; i < 5; i++) c.mine([{ who: A, amount: 1n }])
  await until(() => at(ix) === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
})

test('silent websocket is detected by the stale watchdog', async () => {
  const c = chain(20)
  c.wsSilent = true
  const logs: string[] = []
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 30, wsStaleAfterMs: 200, log: (m: string) => logs.push(m) })
  await ix.start()
  c.mine([{ who: A, amount: 3n }])
  await until(() => at(ix) === BigInt(c.head()), 3000)
  expect(await state(ix)).toEqual(truth(c))
  // A block the socket never announces: the watchdog's HTTP check finds it and recycles the socket.
  c.mine([{ who: A, amount: 4n }])
  await until(() => logs.some((m) => m.includes('websocket stale (rpc has newer blocks), recycling')), 3000)
  await until(() => at(ix) === BigInt(c.head()), 3000)
  expect(await state(ix)).toEqual(truth(c))
  await ix.close()
})

test('a dead websocket is recycled even when status-line probes fetch the missed blocks first', async () => {
  const c = chain(20)
  c.wsSilent = true
  const logs: string[] = []
  // Status probes run far more often than the watchdog, so they always see a new block first.
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 30, wsStaleAfterMs: 400, statusLogIntervalMs: 15, log: (m: string) => logs.push(m) })
  await ix.start()
  await until(() => logs.some((m) => m.includes('subscribed to newHeads')), 3000)
  const mining = setInterval(() => c.mine([{ who: A, amount: 1n }]), 500)
  try {
    await until(() => logs.some((m) => m.includes('websocket stale (rpc has newer blocks), recycling')), 7000)
  } finally {
    clearInterval(mining)
  }
  await until(() => at(ix) === BigInt(c.head()), 3000)
  expect(await state(ix)).toEqual(truth(c))
  await ix.close()
})

test('bloom lets tip skip eth_getLogs for blocks without matches', async () => {
  const c = chain(10)
  c.finalizedLag = 0
  // Large tipDistance: always block by block (a slow commit must not turn this into a range catch-up).
  const ix = indexer(c, { tipDistance: 1000 })
  await ix.start()
  const before = c.calls.eth_getLogs ?? 0
  for (let i = 0; i < 20; i++) { c.mine(i === 10 ? [{ who: A, amount: 1n }] : []); await Bun.sleep(40) }
  await until(() => at(ix) === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
  expect((c.calls.eth_getLogs ?? 0) - before).toBeLessThanOrEqual(2)
})

test('non-archive node is rejected before indexing', async () => {
  const c = chain(10)
  c.archive = false
  await expect(indexer(c).start()).rejects.toBeInstanceOf(PreflightError)
})

/** An RPC whose provider account is dead: every request gets Alchemy's "App is inactive". */
function inactiveRpc() {
  const s = Bun.serve({ port: 0, fetch: async (req) => {
      const body: any = await req.json()
      return Response.json({ jsonrpc: '2.0', id: Array.isArray(body) ? null : body.id, error: { code: -32600, message: 'App is inactive. Please create a new app' } }, { status: 401 })
    },
  })
  return { url: `http://127.0.0.1:${s.port}/v2/abcdefghijklmnop1234`, stop: () => s.stop(true) }
}

test('a dead endpoint (inactive app) is skipped at boot when another one works', async () => {
  const c = chain(10, every3)
  c.finalizedLag = 0
  const dead = inactiveRpc()
  const logs: string[] = []
  try {
    const ix = indexer(c, { rpc: [dead.url, c.url], stopAtBlock: 10, log: (m: string) => logs.push(m) })
    await ix.start()
    expect(at(ix)).toBe(10n)
    expect(logs.some((m) => m.includes('warning: skipping rpc') && m.includes('App is inactive') && !m.includes('abcdefghijklmnop1234'))).toBe(true)
  } finally {
    dead.stop()
  }
})

test('every endpoint dead at boot fails fast with a readable PreflightError', async () => {
  const c = chain(10)
  const dead = inactiveRpc()
  try {
    const ix = indexer(c, { rpc: [dead.url] })
    const t0 = Date.now()
    const err = await ix.start().catch((e) => e)
    expect(Date.now() - t0).toBeLessThan(10_000)
    expect(err).toBeInstanceOf(PreflightError)
    expect(err.message).toBe(`no usable RPC endpoint for chain ${c.chainId}: http://127.0.0.1:${new URL(dead.url).port}/v2/***: endpoint rejected the request (HTTP 401, code -32600): App is inactive. Please create a new app`)
    // done reports the same failure.
    expect(await ix.done.catch((e) => e)).toBe(err)
  } finally {
    dead.stop()
  }
})

test('every endpoint temporarily down at boot: preflight retries until it comes back', async () => {
  const c = chain(10, every3)
  c.finalizedLag = 0
  c.rpcDown = true
  setTimeout(() => (c.rpcDown = false), 8_000)
  const logs: string[] = []
  const ix = indexer(c, { stopAtBlock: 10, rpcOutageMs: 10_000, log: (m: string) => logs.push(m) })
  await ix.start()
  expect(at(ix)).toBe(10n)
  expect(logs.some((m) => m.includes('retrying preflight'))).toBe(true)
}, 30_000)

test('stop() while preflight waits out an RPC outage ends start() quietly', async () => {
  const c = chain(10, every3)
  const down = Bun.serve({ port: 0, fetch: () => new Response('bad gateway', { status: 502 }) })
  const logs: string[] = []
  try {
    const ix = indexer(c, { rpc: [`http://127.0.0.1:${down.port}/`], rpcOutageMs: 60_000, log: (m: string) => logs.push(m) })
    const started = ix.start().then(() => 'resolved', (e) => e)
    await until(() => logs.some((m) => m.includes('retrying preflight')), 20_000)
    const t0 = Date.now()
    await ix.stop()
    expect(await started).toBe('resolved')
    expect(Date.now() - t0).toBeLessThan(5_000)
  } finally {
    down.stop(true)
  }
}, 40_000)

test('preflight retries only errors that can clear up', () => {
  expect(isTransient('HTTP 502 from RPC: <html>')).toBe(true)
  expect(isTransient('Unable to connect. Is the computer able to access the url?')).toBe(true)
  expect(isTransient('Your app has exceeded its compute units per second capacity (code 429)')).toBe(true)
  expect(isTransient('internal error (code -32603)')).toBe(true)
  expect(isTransient('HTTP 404 from RPC: not found')).toBe(false)
  expect(isTransient('pruned history unavailable (code 4444)')).toBe(false)
  expect(isTransient('endpoint rejected the request (HTTP 401, code -32600): App is inactive')).toBe(false)
})

test('an endpoint that fails partway through preflight is skipped, not called "not an archive node"', async () => {
  const c = chain(10, every3)
  c.finalizedLag = 0
  // Proxies to the mock chain but goes down for historical state lookups.
  const flaky = Bun.serve({ port: 0, fetch: async (req) => {
      const body: any = await req.json()
      if (!Array.isArray(body) && body.method === 'eth_getTransactionCount') return new Response('bad gateway', { status: 502 })
      return fetch(c.url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) })
    },
  })
  const logs: string[] = []
  try {
    const ix = indexer(c, { rpc: [`http://127.0.0.1:${flaky.port}/`, c.url], stopAtBlock: 10, log: (m: string) => logs.push(m) })
    await ix.start()
    expect(at(ix)).toBe(10n)
    expect(logs.some((m) => m.includes('warning: skipping rpc') && m.includes('502'))).toBe(true)
  } finally {
    flaky.stop(true)
  }
}, 30_000)

test('stop() during an RPC outage returns promptly and resolves done', async () => {
  const c = chain(20, every3)
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 60_000 })
  await ix.start()
  await until(() => ix.chain('local').headMode === 'ws')
  // Heads keep arriving over the websocket while every HTTP request fails, so a head is stuck riding out the outage.
  c.rpcDown = true
  c.mine([{ who: A, amount: 5n }])
  await Bun.sleep(1_500)
  const t0 = Date.now()
  await ix.stop()
  expect(Date.now() - t0).toBeLessThan(20_000)
  expect(await ix.done.then(() => 'resolved', () => 'rejected')).toBe('resolved')
  c.rpcDown = false
}, 40_000)

test('every RPC down for rpcOutageMs while live is fatal and rejects done', async () => {
  const c = chain(20, every3)
  const ix = indexer(c, { rpcOutageMs: 1_000 })
  await ix.start()
  c.rpcDown = true
  const e = await ix.done.then(() => undefined, (x) => x)
  c.rpcDown = false
  expect(e).toBeInstanceOf(RpcUnavailableError)
  expect(e.message).toContain('all RPC endpoints failing')
  expect(ix.status().phase).toBe('failed')
}, 30_000)

test('preflight skips L2 system txs whose nonce never increments (Arbitrum 0x6a)', async () => {
  const c = chain(10, every3)
  c.arbitrumSystemTx = true
  c.finalizedLag = 0
  const ix = indexer(c, { stopAtBlock: 10 })
  await ix.start()
  expect(at(ix)).toBe(10n)
})

test('handler failure leaves no partial state (atomic chunks)', async () => {
  const c = chain(30, every3)
  const ix = indexer(c, { initialBlockRange: 100 }, (amount) => { if (amount === 21n) throw new Error('boom') })
  await expect(ix.start()).rejects.toThrow('boom')
  expect((await state(ix)).incs).toBe(0)
  expect(await ix.store.cursor(c.chainId)).toBeUndefined()
})

test('a crash releases the lease, so a restart that exits without close() resumes the same tables', async () => {
  const c = chain(60, every3)
  c.finalizedLag = 0
  const db = { ...sharedDb(), leaseMs: 60_000 } // a restart never waits this out
  // Crash during backfill: start() rejects (the README's die() exits right here, without close()).
  const first = indexer(c, { ...db, initialBlockRange: 10 }, (amount) => { if (amount === 33n) throw new Error('boom') })
  await expect(first.start()).rejects.toThrow('boom')
  expect(await first.store.cursor(c.chainId)).toBeGreaterThan(0n)

  // Fatal error while live: done rejects.
  const second = indexer(c, { ...db, rpcOutageMs: 1_000 })
  await second.start()
  await until(() => second.status().ready)
  expect(second.store.id).toBe(first.store.id)
  c.rpcDown = true
  await expect(second.done).rejects.toBeInstanceOf(RpcUnavailableError)
  c.rpcDown = false

  const third = indexer(c, db)
  await third.start()
  await until(() => third.status().ready && at(third) === BigInt(c.head()))
  expect(third.store.id).toBe(first.store.id)
  expect(await state(third)).toEqual(truth(c))
}, 30_000)

test('a restarted run resumes from its saved cursor and says so', async () => {
  const c = chain(80, every3)
  c.finalizedLag = 0
  const db = sharedDb()
  const first = indexer(c, { ...db, stopAtBlock: 40, initialBlockRange: 10 })
  await first.start()
  await first.close()
  const logs: string[] = []
  const second = indexer(c, { ...db, stopAtBlock: 80, initialBlockRange: 10, log: (m: string) => logs.push(m) })
  await second.start()
  expect(at(second)).toBe(80n)
  expect(await viewState(second)).toEqual(truth(c))
  expect(logs.find((m) => m.includes('backfill'))).toContain('resuming backfill at block 41 (50.6% of 0 -> 80 already indexed), 40 blocks left')
  // Progress is measured over the whole range, so it ends at 100%, not at the share of this run.
  expect(logs.filter((m) => /backfill \d/.test(m)).at(-1)).toMatch(/backfill 100\.0% block 80 \(0 left\)/)
})

// Many distinct accounts, some seen again later: lookups of new keys are ruled out by the key filter,
// lookups of old ones must still find them after the cache was evicted.
const manyKeys = (i: number): MockLog[] => [
  { who: `0x${(0x1000 + i).toString(16).padStart(40, '0')}` as `0x${string}`, amount: BigInt(i) },
  { who: `0x${(0x1000 + Math.floor(i / 3)).toString(16).padStart(40, '0')}` as `0x${string}`, amount: 1n },
]

test('tiny row cache: resuming onto existing tables builds the key filter and stays exact', async () => {
  const c = chain(120, manyKeys)
  c.finalizedLag = 0
  const db = sharedDb()
  const first = indexer(c, { ...db, stopAtBlock: 50, initialBlockRange: 7, maxCacheRows: 5 })
  await first.start()
  await first.close()
  // A new process: tables are not empty, so the filter is built by scanning their keys.
  const second = indexer(c, { ...db, stopAtBlock: 120, initialBlockRange: 7, maxCacheRows: 5, keyFilterAfterMisses: 0 })
  await second.start()
  expect(await viewState(second)).toEqual(truth(c))
  // And a rebuild with eviction after every chunk gives the same result.
  await second.reindex()
  expect(await viewState(second)).toEqual(truth(c))
}, 30_000) // 3.5–8s alone against Postgres; the 5s default timed out under a full run

test('prefetch loads the rows handlers will read in batches, with the same result', async () => {
  const c = chain(120, manyKeys)
  c.finalizedLag = 0
  const db = sharedDb()
  const first = indexer(c, { ...db, stopAtBlock: 50, initialBlockRange: 7, maxCacheRows: 5 })
  await first.start()
  await first.close()
  const second = indexer(c, { ...db, stopAtBlock: 120, initialBlockRange: 7, maxCacheRows: 5, keyFilterAfterMisses: 0 })
  // Re-register with a prefetch (same handler source, so the same build).
  ;(second as any).handlers.clear()
  second.on('Counter:Inc', async ({ event, db }) => {
    await db.insert('incs', { id: event.id, who: event.args.who, amount: event.args.amount, block: event.block.number })
    await db.upsert('totals', { who: event.args.who, total: event.args.amount }, (r) => ({ total: r.total + event.args.amount }))
  }, { prefetch: (event) => [['totals', { who: event.args.who }]] })
  await second.start()
  expect(await viewState(second)).toEqual(truth(c))
  // At most one query per chunk (24 one-row lookups without the prefetch).
  expect(second.store.stats.dbReads).toBeLessThanOrEqual(10)
}, 30_000)

test('tiny row cache: reorgs that revert new and updated rows stay exact', async () => {
  const c = chain(60, manyKeys)
  c.finalizedLag = 20
  const ix = indexer(c, { maxCacheRows: 3 })
  await ix.start()
  for (let i = 0; i < 4; i++) c.mine(manyKeys(100 + i))
  await until(() => at(ix) === BigInt(c.head()))
  // Replacement blocks touch accounts created in the reverted blocks and brand-new ones.
  c.reorg(4, [manyKeys(100), manyKeys(500), [], manyKeys(102), manyKeys(700)])
  await until(() => at(ix) === BigInt(c.head()) && metrics(ix).reorgs > 0)
  expect(await state(ix)).toEqual(truth(c))
  c.mine(manyKeys(101))
  c.mine(manyKeys(500))
  await until(() => at(ix) === BigInt(c.head()))
  expect(await state(ix)).toEqual(truth(c))
})

test('live status line every interval, and a warning when the head stalls', async () => {
  const c = chain(20, every3)
  const logs: string[] = []
  const ix = indexer(c, { statusLogIntervalMs: 200, log: (m: string) => logs.push(m) })
  await ix.start()
  const mining = setInterval(() => c.mine([{ who: A, amount: 1n }]), 20)
  // A line that saw blocks with logs applied.
  const withLogs = () => logs.find((m) => / at block /.test(m) && /\+[1-9]\d* logs/.test(m))
  await until(() => !!withLogs(), 3000)
  clearInterval(mining)
  expect(withLogs()).toMatch(/\[local\] (live|catchup) at block \d+ \(lag \d+, (ws|http)\) · last 200ms: \+\d+ blocks, \+\d+ logs, \+\d+ rpc, 0 reorgs/)
  // No new blocks, and the RPC agrees: the chain is quiet, which is not a warning.
  await until(() => logs.some((m) => m.endsWith('no new blocks on chain')), 3000)
  expect(logs.some((m) => m.includes('warning'))).toBe(false)
  // No new blocks and the RPC can't be reached: that is a warning.
  c.rpcDown = true
  await until(() => logs.some((m) => m.includes('warning: no new head') && m.includes('rpc head check failed')), 20_000)
  c.rpcDown = false
  await ix.close()
}, 30_000)

test('a quiet chain over websocket is not mistaken for a dead socket', async () => {
  const c = chain(20)
  const logs: string[] = []
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 30, wsStaleAfterMs: 150, log: (m: string) => logs.push(m) })
  await ix.start()
  await until(() => logs.some((m) => m.includes('subscribed to newHeads')), 3000)
  await Bun.sleep(800) // several watchdog periods with no blocks
  expect(logs.filter((m) => /stale|recycling|websocket closed/.test(m))).toEqual([])
  c.mine([{ who: A, amount: 2n }])
  await until(() => at(ix) === BigInt(c.head()), 3000)
  expect(await state(ix)).toEqual(truth(c))
  await ix.close()
})

test('the status line stops when the chain reaches stopAtBlock', async () => {
  const c = chain(20, every3)
  const logs: string[] = []
  const ix = indexer(c, { stopAtBlock: 26, statusLogIntervalMs: 100, log: (m: string) => logs.push(m) })
  const started = ix.start()
  const mining = setInterval(() => c.mine(), 20)
  await started
  await until(() => logs.some((m) => m.includes('reached stopAtBlock')), 5000)
  clearInterval(mining)
  const n = logs.length
  await Bun.sleep(400)
  expect(logs.slice(n).filter((m) => m.includes('no new head') || m.includes(' at block '))).toEqual([])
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
  const ix = indexer(c, { contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: -10 } }, stopAtBlock: 100 })
  let seededAt = -1n
  ix.setup(async ({ db, block, client }) => {
    seededAt = block
    const v = await client.readContract({ abi: counterAbi, address: COUNTER, functionName: 'value' })
    await db.insert('totals', { who: '0x00000000000000000000000000000000000000ff', total: v })
  })
  await ix.start()
  expect(seededAt).toBe(89n) // head 100 - 10, minus one
  expect(await ix.store.getMeta(`start:${c.chainId}:Counter:-10`)).toBe('90')
  // reindex rebuilds from the cache and re-runs setup, so the seeded row survives
  await ix.reindex()
  expect(await ix.store.find('totals', { who: '0x00000000000000000000000000000000000000ff' })).toBeDefined()
  const fromBlock90 = c.blocks.slice(90).reduce((n, b) => n + b.logs.length, 0)
  expect((await state(ix)).incs).toBe(fromBlock90)
})

// ---------------------------------------------------------------- versioning

const get = async (ix: any, path: string) => { const r = (await ix.fetch(new Request(`http://x${path}`)))!; return { status: r.status, body: await r.json() } }
const rangedLogFetches = (c: MockChain, since: number) => c.getLogsCalls.slice(since).filter((f) => f.address && f.fromBlock)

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
  expect(rangedLogFetches(c, before)).toEqual([]) // no range fetches: all from cache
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

  const schema2 = { ...schema, other: table({ id: t.text().primaryKey(), amount: t.bigint() }) }
  const ix2 = indexer(c, {
    ...db,
    schema: schema2,
    contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 }, Counter2: { abi: counterAbi, chain: 'local', address: COUNTER2, startBlock: 0 } },
  })
  ix2.on('Counter2:Inc' as any, ({ event, db }: any) => db.insert('other', { id: event.id, amount: event.args.amount }))
  const before = c.getLogsCalls.length
  await ix2.start()
  await until(() => ix2.status().ready)
  const ranged = rangedLogFetches(c, before)
  expect(ranged.length).toBeGreaterThan(0)
  expect(ranged.every((f) => JSON.stringify(f.address) === JSON.stringify([COUNTER2]))).toBe(true) // Counter came from cache
  expect(await viewState(ix2)).toEqual(truth(c))
  const others = await (ix2.db as any).selectFrom('other').select((eb: any) => eb.fn.countAll().as('c')).executeTakeFirst()
  expect(Number(others.c)).toBe(c.blocks.filter((b) => b.number % 4 === 0).length)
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
  expect(ready.body).toMatchObject({ phase: 'live', build: ix.buildId, liveBuild: ix.buildId, chains: { local: { lagBlocks: 0, phase: 'live' } } })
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
    const ix = createIndexer({ chains: { local: { id: 1, rpc: c.url } }, database: ':memory:', schema: { t: table({ id: t.text().primaryKey() }) }, contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 } }, ...opts })
    ix.on('Counter:Inc', body)
    return ix.buildId
  }
  const base = mk({}, ({ db, event }) => db.insert('t', { id: event.id }))
  expect(mk({}, ({ db, event }) => db.insert('t', { id: event.id }))).toBe(base)
  expect(mk({}, ({ db, event }) => db.upsert('t', { id: event.id }))).not.toBe(base)
  expect(mk({ version: '2' }, ({ db, event }) => db.insert('t', { id: event.id }))).not.toBe(base)
  expect(mk({ schema: { t: table({ id: t.text().primaryKey(), x: t.int() }) } }, ({ db, event }) => db.insert('t', { id: event.id }))).not.toBe(base)
  // finality policy and the event ABI change what gets indexed, so they change the id too
  expect(mk({ chains: { local: { id: 1, rpc: c.url, finality: { confirmations: 10 } } } }, ({ db, event }) => db.insert('t', { id: event.id }))).not.toBe(base)
  const otherAbi = [{ type: 'event', name: 'Inc', inputs: [{ name: 'who', type: 'address', indexed: false }, { name: 'amount', type: 'uint256', indexed: false }] }] as const
  expect(mk({ contracts: { Counter: { abi: otherAbi, chain: 'local', address: COUNTER, startBlock: 0 } } }, ({ db, event }) => db.insert('t', { id: event.id }))).not.toBe(base)
})

// ---------------------------------------------------------------- several processes, one database

const logsIn = (c: MockChain, from: number, to: number) => c.blocks.filter((b) => b.number >= from && b.number <= to).reduce((n, b) => n + b.logs.length, 0)
const countInternal = async (ix: any, table: string, where = '1 = 1') => {
  const { sql } = await import('kysely')
  const r = await sql<{ c: number }>`SELECT count(*) AS c FROM ${ix.store.viewRef(table)} WHERE ${sql.raw(where)}`.execute(ix.store.k)
  return Number(r.rows[0]!.c)
}

test('same build started while the old process still runs: the new process takes over its tables and the old one stops', async () => {
  const c = chain(60, every3)
  c.finalizedLag = 5
  const db = { ...sharedDb(), leaseMs: 1500 }
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)

  const ix2 = indexer(c, db) // e.g. an overlapping redeploy that only changed an env var
  expect(ix2.buildId).toBe(ix1.buildId)
  await ix2.start()
  expect(ix2.store.id).toBe(ix1.store.id) // same tables, resumed from ix1's cursor
  await ix1.done // resolves rather than rejects, so the old process can exit 0
  expect(ix1.status().phase).toBe('stopped')

  for (let i = 0; i < 5; i++) { c.mine([{ who: A, amount: 2n }]); await Bun.sleep(30) }
  await until(() => ix2.status().ready && at(ix2) === BigInt(c.head()))
  expect(await viewState(ix2)).toEqual(truth(c))
})

test('a stale instance far behind does not win over the running, more advanced one', async () => {
  const c = chain(30, every3)
  c.finalizedLag = 5
  const db = { ...sharedDb(), leaseMs: 1500 }
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)
  // A leftover instance of the same build from an earlier overlapping deploy, long stopped and far behind.
  const stale = `${ix1.buildId}r1`
  await ix1.store.k.insertInto('_builds').values({ id: stale, hash: ix1.buildId, owner: 'gone', created_at: 0, started_at: 0, heartbeat_at: 0, tables: '[]' }).execute()
  await ix1.store.k.insertInto('_meta').values({ key: `cursor:${stale}:${c.chainId}`, value: '1' }).execute()

  const ix2 = indexer(c, db)
  await ix2.start()
  expect(ix2.store.id).toBe(ix1.store.id)
  await ix1.done
})

test('a same-build process with broken RPCs fails before taking over the running one', async () => {
  const c = chain(20, every3)
  c.finalizedLag = 5
  const db = sharedDb()
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)
  const ix2 = indexer(c, { ...db, rpc: 'http://127.0.0.1:1', rpcOutageMs: 1_000 }) // e.g. a redeploy with a bad RPC_URL
  expect(ix2.buildId).toBe(ix1.buildId)
  await expect(ix2.start()).rejects.toThrow()
  c.mine([{ who: A, amount: 1n }])
  await until(() => at(ix1) === BigInt(c.head()))
  expect(ix1.status()).toMatchObject({ phase: 'live', ready: true })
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
  await until(() => at(ix1) === BigInt(c.head()) && at(ix2) === BigInt(c.head()))
  c.reorg(3, [[{ who: B, amount: 7n }], [], [{ who: A, amount: 1n }, { who: B, amount: 2n }], []])
  await until(() => metrics(ix1).reorgs > 0 && metrics(ix2).reorgs > 0 && at(ix1) === BigInt(c.head()) && at(ix2) === BigInt(c.head()))
  expect(await state(ix1)).toEqual(truth(c))
  expect(await state(ix2)).toEqual(truth(c))
  expect(await countInternal(ix1, '_logs', `block > ${c.head() - c.finalizedLag}`)).toBe(0)
})

test('unfinalized logs move into the shared cache once finalized', async () => {
  const c = chain(30, every3)
  c.finalizedLag = 10
  const ix = indexer(c, { finalityCheckIntervalMs: 0 })
  await ix.start()
  for (let i = 0; i < 15; i++) { c.mine([{ who: A, amount: 1n }]); await Bun.sleep(40) }
  await until(() => at(ix) === BigInt(c.head()))
  c.mine() // one more head so finality is re-read after the last block
  await until(() => at(ix) === BigInt(c.head()) && ix.store.getCachedTo(c.chainId) === ix.chain('local').finalized && ix.chain('local').finalized >= BigInt(c.head() - 11))
  const F = Number(ix.chain('local').finalized)
  expect(await countInternal(ix, '_logs')).toBe(logsIn(c, 0, F))
  expect(await countInternal(ix, '_pending_logs')).toBe(logsIn(c, F + 1, c.head()))
  const cov = await ix.store.getCoverage(c.chainId, `${COUNTER.toLowerCase()}:${INC}`)
  expect(cov?.to).toBe(BigInt(F))
  expect(await state(ix)).toEqual(truth(c))
})

test('insert of an existing primary key fails the chunk', async () => {
  const c = chain(10, (i) => (i === 3 || i === 6 ? [{ who: A, amount: 1n }] : []))
  c.finalizedLag = 0
  const ix = createIndexer({ chains: { local: { id: c.chainId, rpc: c.url } }, ...freshDb(), log: () => {}, schema: { t: table({ who: t.hex().primaryKey() }) }, contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 } } })
  ix.on('Counter:Inc', async ({ event, db }) => { await db.insert('t', { who: event.args.who }) })
  indexers.push(ix)
  await expect(ix.start()).rejects.toThrow('insert conflict')
})

// ---------------------------------------------------------------- multiple chains

test('two chains: one store, per-chain cursors; a reorg on one chain reverts only its own writes', async () => {
  const a = chain(40, every3, 1001)
  const b = chain(30, (i) => (i % 2 === 0 ? [{ who: A, amount: 10n }] : []), 1002)
  a.finalizedLag = 5
  b.finalizedLag = 15
  const perChain = { counts: table({ chainId: t.int().notNull(), who: t.hex().notNull(), total: t.bigint().notNull() }, { primaryKey: ['chainId', 'who'] }) }
  const ix = createIndexer({
    chains: { a: { id: 1001, rpc: a.url, tipDistance: 3, pollingIntervalMs: 30 }, b: { id: 1002, rpc: b.url, tipDistance: 3, pollingIntervalMs: 30 } },
    ...freshDb(),
    log: () => {},
    schema: perChain,
    contracts: { Counter: { abi: counterAbi, chain: { a: { address: COUNTER, startBlock: 0 }, b: { address: COUNTER, startBlock: 0 } } } },
  })
  ix.on('Counter:Inc', async ({ event, db, chain }) => {
    await db.upsert('counts', { chainId: chain.id, who: event.args.who, total: event.args.amount }, (r) => ({ total: r.total + event.args.amount }))
  })
  indexers.push(ix)
  await ix.start()
  await until(() => ix.status().ready)
  expect(Object.keys(ix.status().chains).sort()).toEqual(['a', 'b'])

  for (let i = 0; i < 4; i++) { b.mine([{ who: B, amount: 5n }]); a.mine([{ who: B, amount: 1n }]) }
  await until(() => ix.chain('a').cursor === BigInt(a.head()) && ix.chain('b').cursor === BigInt(b.head()))
  const beforeReorg = Date.now()
  b.reorg(3, [[{ who: A, amount: 1000n }], [], [], []])
  await until(() => ix.chain('b').metrics.reorgs > 0 && ix.chain('b').cursor === BigInt(b.head()))
  expect(ix.chain('a').metrics.reorgs).toBe(0)

  // Freshness per chain, by name; the reorged chain's status was rewritten after the revert.
  await until(() => ix.chain('a').cursor === BigInt(a.head()))
  const sync = await readSyncStatus(ix.db)
  expect(sync.chains.map((c) => [c.chainId, c.name, c.block, c.lagBlocks])).toEqual([[1001, 'a', BigInt(a.head()), 0], [1002, 'b', BigInt(b.head()), 0]])
  expect(sync.chains[1]!.updatedAt!).toBeGreaterThanOrEqual(beforeReorg)

  const rows = await ix.db.selectFrom('counts').selectAll().orderBy('chainId').orderBy('who').execute()
  const expected = [...a.totals()].map(([who, total]) => ({ chainId: 1001, who, total })).concat([...b.totals()].map(([who, total]) => ({ chainId: 1002, who, total })))
  expect(rows as any[]).toEqual(expected.sort((x, y) => x.chainId - y.chainId || (x.who < y.who ? -1 : 1)))
})

test('contract config referencing an unknown chain is rejected', () => {
  expect(() => createIndexer({ chains: { a: { id: 1, rpc: 'http://x' } }, database: ':memory:', schema, contracts: { C: { abi: counterAbi, chain: 'nope' as any, address: COUNTER, startBlock: 0 } } })).toThrow('unknown chain')
})

// ---------------------------------------------------------------- typed reads

test('typed reader decodes bigint/bool/json/int columns on both backends, from another connection too', async () => {
  const c = chain(20, every3)
  c.finalizedLag = 0
  const rich = {
    item: table({
      id: t.text().primaryKey(),
      amount: t.bigint().notNull(),
      neg: t.bigint(),
      flag: t.bool().notNull(),
      meta: t.json<{ who: string; amounts: string[] }>(),
      n: t.int().notNull(),
    }),
  }
  const db = sharedDb()
  const ix = createIndexer({
    chains: { local: { id: c.chainId, rpc: c.url, stopAtBlock: 20 } },
    ...db,
    log: () => {},
    schema: rich,
    contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 } },
  })
  ix.on('Counter:Inc', async ({ event, db }) => {
    await db.insert('item', { id: event.id, amount: event.args.amount * 10n ** 30n, neg: -event.args.amount, flag: event.args.amount % 2n === 0n, meta: { who: event.args.who, amounts: [String(event.args.amount)] }, n: Number(event.block.number) })
  })
  indexers.push(ix)
  await ix.start()
  const rows = await ix.db.selectFrom('item').selectAll().where('n', '>=', 6).orderBy('amount', 'asc').execute()
  expect(rows.length).toBe(c.blocks.filter((b) => b.number >= 6 && b.logs.length).length)
  const r = rows[0]!
  expect(typeof r.amount).toBe('bigint')
  expect(r.amount).toBe(6n * 10n ** 30n)
  expect(r.neg).toBe(-6n)
  expect(r.flag).toBe(true)
  expect(r.meta).toEqual({ who: B, amounts: ['6'] })
  expect(r.n).toBe(6)
  // ORDER BY on bigint columns sorts numerically (fixed-width text on SQLite, numeric on Postgres)
  expect(rows.map((x) => x.amount)).toEqual([...rows.map((x) => x.amount)].sort((x, y) => (x < y ? -1 : 1)))
  const sorted = await ix.db.selectFrom('item').select('neg').orderBy('neg', 'asc').execute()
  expect(sorted[0]!.neg).toBe(-18n)

  const reader = createReader(rich, db)
  const viaReader = await reader.selectFrom('item').select(['id', 'amount', 'flag']).where('id', '=', r.id).executeTakeFirstOrThrow()
  expect(viaReader).toEqual({ id: r.id, amount: r.amount, flag: true })
  await reader.destroy()
})

test('readSyncStatus: a separate reader sees the live build, its cursor, head and writer liveness', async () => {
  const c = chain(30, every3)
  const db = sharedDb()
  const reader = createReader(schema, db)
  expect(await readSyncStatus(reader)).toEqual({ liveBuild: null, heartbeatAt: null, writerAlive: false, chains: [] })

  const ix = indexer(c, db)
  await ix.start()
  for (let i = 0; i < 3; i++) c.mine([{ who: A, amount: 5n }])
  await until(() => ix.status().ready && at(ix) === BigInt(c.head()))
  const t0 = Date.now()
  const s = await readSyncStatus(reader)
  expect(s.liveBuild).toBe(ix.status().instance)
  expect(s.writerAlive).toBe(true)
  expect(s.chains).toHaveLength(1)
  const ch = s.chains[0]!
  expect(ch).toMatchObject({ chainId: c.chainId, name: 'local', block: BigInt(c.head()), head: BigInt(c.head()), lagBlocks: 0 })
  expect(t0 - ch.updatedAt!).toBeLessThan(5000)

  // In one read-only snapshot, the rows match the reported block.
  const snap = await readSnapshot(reader, ['incs'], async (trx) => Number((await trx.selectFrom('incs').select((eb) => eb.fn.countAll().as('c')).executeTakeFirstOrThrow()).c))
  expect(snap.data).toBe(c.blocks.filter((b) => b.number <= Number(snap.sync.chains[0]!.block)).reduce((a, b) => a + b.logs.length, 0))

  // A read-only transaction on the reader doesn't block the indexer's writes. (Postgres only here: on
  // SQLite, connections to one file in one process share a lock, so this would wait on itself.)
  if (PG) await reader.transaction().setAccessMode('read only').execute(async (trx) => {
    await readSyncStatus(trx)
    c.mine([{ who: B, amount: 1n }])
    await until(() => at(ix) === BigInt(c.head()))
  })

  await ix.close()
  const after = await readSyncStatus(reader)
  expect(after.writerAlive).toBe(false)
  expect(after.chains[0]!.block).toBe(BigInt(c.head()))
  await reader.destroy()
})

test.skipIf(!PG)('readSnapshot (Postgres): a view swap during the snapshot waits, so rows and reported build match', async () => {
  const c = chain(40, every3)
  c.finalizedLag = 0
  const db = sharedDb()
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)
  const reader = createReader(schema, db)
  const admin = new SQL(PG!)
  const sum = async (q: any) => (await q.selectFrom('incs').select('amount').execute()).reduce((a: bigint, r: any) => a + r.amount, 0n)
  const oldSum = await sum(reader)

  // A new build that writes different data (amounts x1000), so the two builds' rows are distinguishable.
  const ix2 = createIndexer({
    chains: { local: { id: c.chainId, rpc: c.url, tipDistance: 3, pollingIntervalMs: 30 } },
    ...db, version: 'x1000', log: () => {}, schema,
    contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 } },
  })
  ix2.on('Counter:Inc', async ({ event, db }) => {
    await db.insert('incs', { id: event.id, who: event.args.who, amount: event.args.amount * 1000n, block: event.block.number })
  })
  indexers.push(ix2)

  const { sync, data } = await readSnapshot(reader, ['incs'], async (trx) => {
    void ix2.start()
    // Wait until the swap is queued behind this transaction's lock (or, without the lock, has
    // already happened), then read.
    const waiting = async () => Number((await admin`SELECT count(*)::int AS n FROM pg_locks WHERE NOT granted`)[0].n)
    const swapped = () => ix2.status().instance !== null && ix2.status().liveBuild === ix2.status().instance
    const t0 = Date.now()
    while (!swapped() && (await waiting()) === 0) { if (Date.now() - t0 > 8000) throw new Error('swap never queued'); await Bun.sleep(20) }
    return sum(trx)
  })
  expect(sync.liveBuild).toBe(ix1.status().instance)
  expect(data).toBe(oldSum)

  await until(() => ix2.status().ready, 15_000)
  const after = await readSnapshot(reader, ['incs'], (trx) => sum(trx))
  expect(after.sync.liveBuild).toBe(ix2.status().instance)
  expect(after.data).toBe(oldSum * 1000n)
  await reader.destroy()
  await admin.close()
}, 30_000)

test('readSnapshot / readSyncStatus before any indexer ran', async () => {
  const reader = createReader(schema, sharedDb())
  // Outside a transaction: an empty status. readSnapshot: the views don't exist, so it throws.
  expect((await readSyncStatus(reader)).liveBuild).toBeNull()
  await expect(readSnapshot(reader, ['incs'], (trx) => trx.selectFrom('incs').selectAll().execute())).rejects.toThrow()
  await reader.destroy()
})

test('generateTypes emits a standalone Kysely DB interface', () => {
  const src = generateTypes({ ...schema, extra: table({ id: t.int().primaryKey(), data: t.json(), on: t.bool() }) })
  expect(src).toContain('  totals: {')
  expect(src).toContain('    total: bigint')
  expect(src).toContain('    who: `0x${string}`')
  expect(src).toContain('    data: unknown | null')
  expect(src).toContain('export interface DB {')
  expect(src).toContain('export class IndexerPlugin')
  const file = join(mkdtempSync(join(tmpdir(), 'evmidx-types-')), 'db.ts')
  writeFileSync(file, src)
})

// ---------------------------------------------------------------- review regressions

test('restart after the indexed unfinalized fork was replaced: reverted before anything reaches the shared cache', async () => {
  const c = chain(30, every3)
  c.finalizedLag = 10
  const db = sharedDb()
  const ix1 = indexer(c, db)
  await ix1.start()
  c.mine([{ who: A, amount: 111n }])
  await until(() => at(ix1) === BigInt(c.head()))
  await ix1.close()
  // While it was down: the block with 111 is replaced, and finality moves past it.
  c.reorg(1, [[{ who: B, amount: 222n }]])
  for (let i = 0; i < 12; i++) c.mine()
  const ix2 = indexer(c, db)
  await ix2.start()
  await until(() => at(ix2) === BigInt(c.head()))
  expect(await state(ix2)).toEqual(truth(c))
  expect(metrics(ix2).reorgs).toBe(1)
  const orphan = await countInternal(ix2, '_logs', `block = 31`)
  expect(orphan).toBe(1)
  const { sql } = await import('kysely')
  const r = await sql<{ h: string }>`SELECT block_hash AS h FROM ${ix2.store.viewRef('_logs')} WHERE block = 31`.execute(ix2.store.k)
  expect(r.rows[0]!.h).toBe(c.blocks[31]!.hash)
})

test('stopAtBlock above finality stops at that block while following the tip', async () => {
  const c = chain(10, every3)
  c.finalizedLag = 5
  const ix = indexer(c, { stopAtBlock: 8 })
  await ix.start()
  await until(() => ix.status().ready)
  for (let i = 0; i < 3; i++) { c.mine([{ who: A, amount: 1n }]); await Bun.sleep(40) }
  await Bun.sleep(200)
  expect(at(ix)).toBe(8n)
  expect(ix.status()).toMatchObject({ phase: 'stopped', ready: true })
})

test('a process whose lease was taken over stops writing and stops cleanly (fencing)', async () => {
  const c = chain(20, every3)
  c.finalizedLag = 5
  const ix = indexer(c, sharedDb())
  await ix.start()
  await until(() => ix.status().ready)
  await ix.store.k.updateTable('_builds').set({ owner: 'someone-else' }).where('id', '=', ix.store.id).execute()
  c.mine([{ who: A, amount: 1n }])
  await ix.done // stops without failing: the process that took over keeps the tables
  expect(ix.status().phase).toBe('stopped')
  const before = at(ix)
  c.mine([{ who: A, amount: 1n }])
  await Bun.sleep(200)
  expect(at(ix)).toBe(before)
})

test('table names that would exceed Postgres identifier limits are rejected', async () => {
  const c = chain(1)
  const long = { ['x'.repeat(41)]: table({ id: t.text().primaryKey() }) }
  const ix = createIndexer({ chains: { local: { id: c.chainId, rpc: c.url } }, ...freshDb(), log: () => {}, schema: long, contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 } } })
  indexers.push(ix)
  await expect(ix.start()).rejects.toThrow('longer than 40')
})

test('typed reader: bigint predicates, aliases, json strings; find() results are copies', async () => {
  const c = chain(12, every3)
  c.finalizedLag = 0
  const s2 = {
    item: table({ id: t.text().primaryKey(), amount: t.bigint().notNull(), label: t.json<string>(), tags: t.json<string[]>().notNull() }),
    other: table({ id: t.text().primaryKey(), amount: t.int().notNull() }),
  }
  const ix = createIndexer({ chains: { local: { id: c.chainId, rpc: c.url, stopAtBlock: 12 } }, ...freshDb(), log: () => {}, schema: s2, contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 } } })
  let mutated: unknown
  ix.on('Counter:Inc', async ({ event, db }) => {
    await db.insert('item', { id: event.id, amount: event.args.amount * 10n ** 25n, label: 'hello', tags: ['a'] })
    await db.insert('other', { id: event.id, amount: Number(event.args.amount) })
    const row = (await db.find('item', { id: event.id }))!
    row.tags.push('mutated')
    mutated = (await db.find('item', { id: event.id }))!.tags
  })
  indexers.push(ix)
  await ix.start()
  expect(mutated).toEqual(['a'])
  const big = 9n * 10n ** 25n
  const eq = await ix.db.selectFrom('item').select(['id', 'amount', 'label']).where('amount', '=', big).execute()
  expect(eq.map((r) => r.amount)).toEqual([big])
  expect(eq[0]!.label).toBe('hello')
  const inList = await ix.db.selectFrom('item').select('amount').where('amount', 'in', [3n * 10n ** 25n, big]).orderBy('amount').execute()
  expect(inList.map((r) => r.amount)).toEqual([3n * 10n ** 25n, big])
  const gt = await ix.db.selectFrom('item').select('amount').where('amount', '>', 6n * 10n ** 25n).execute()
  expect(gt.length).toBe(2)
  const aliased = await ix.db.selectFrom('item as i').innerJoin('other as o', 'o.id', 'i.id').select(['i.amount as a', 'o.amount as b']).where('i.amount', '=', big).executeTakeFirstOrThrow()
  expect(aliased).toEqual({ a: big, b: 9 })
})

test('generateTypes: table names that differ only in case/underscores do not collide', () => {
  const src = generateTypes({ foo_bar: table({ id: t.text().primaryKey() }), fooBar: table({ id: t.int().primaryKey() }), d_b: table({ id: t.text().primaryKey() }) })
  expect(src).toContain('  foo_bar: {')
  expect(src).toContain('  fooBar: {')
  expect(src.match(/^export interface /gm)?.length).toBe(1)
})

test('finality passing the cursor mid-catch-up anchors the new boundary: a reorg just above it is not "deeper than finalized"', async () => {
  // Logs only in the backfilled range, so the catch-up range stores few hashes.
  const c = chain(100, (i) => (i <= 40 && i % 3 === 0 ? [{ who: A, amount: BigInt(i) }] : []))
  c.finalizedLag = 60 // finalized = 40 at start
  let mined = false
  // The chain moves 20 blocks during backfill, so the first head re-reads finality past the cursor (40 -> 60).
  const ix = indexer(c, { initialBlockRange: 1000 }, () => { if (!mined) { mined = true; for (let i = 0; i < 20; i++) c.mine() } })
  await ix.start()
  await until(() => at(ix) === BigInt(c.head()) && ix.chain('local').finalized === 60n)
  expect(ix.store.getCachedTo(c.chainId)).toBe(60n)
  expect(await ix.store.getBlockHash(c.chainId, 60n)).toBe(c.blocks[60]!.hash)
  // Fork at 71: above finality (60), below the catch-up range's end hash.
  c.reorg(50, Array.from({ length: 51 }, (_, i) => [{ who: B, amount: BigInt(500 + i) }]))
  await until(() => at(ix) === BigInt(c.head()) && metrics(ix).reorgs > 0)
  expect(ix.status().chains.local.lastError).toBeNull()
  expect(await state(ix)).toEqual(truth(c))
})

test('factory child found in an earlier chunk: prefetched later chunks still fetch its logs', async () => {
  const CHILD = '0x00000000000000000000000000000000000c41d0'
  // The "factory" event is Counter's Inc(who): `who` is the child. The child then emits its own Incs.
  const c = chain(12, (i) => (i === 1 ? [{ who: CHILD, amount: 1n }] : i >= 2 && i <= 6 ? [{ who: A, amount: BigInt(i), address: CHILD }] : []))
  c.finalizedLag = 0
  const ix = createIndexer({
    chains: { local: { id: c.chainId, rpc: c.url, initialBlockRange: 1, maxBlockRange: 1, concurrency: 4, stopAtBlock: 12 } },
    ...freshDb(),
    log: () => {},
    schema: { seen: table({ id: t.text().primaryKey(), amount: t.bigint().notNull() }) },
    contracts: { Child: { abi: counterAbi, chain: 'local', startBlock: 0, factory: { address: COUNTER, event: counterAbi[0], parameter: 'who' } } },
  })
  ix.on('Child:Inc', async ({ event, db }) => { await db.insert('seen', { id: event.id, amount: event.args.amount }) })
  indexers.push(ix)
  await ix.start()
  const rows = await ix.db.selectFrom('seen').select('amount').orderBy('amount').execute()
  expect(rows.map((r) => r.amount)).toEqual([2n, 3n, 4n, 5n, 6n])
})

test('typed reader: between and nested predicates on bigint columns', async () => {
  const c = chain(12, every3)
  c.finalizedLag = 0
  const s3 = { item: table({ id: t.text().primaryKey(), amount: t.bigint().notNull() }), other: table({ id: t.text().primaryKey(), amount: t.int().notNull() }) }
  const ix = createIndexer({ chains: { local: { id: c.chainId, rpc: c.url, stopAtBlock: 12 } }, ...freshDb(), log: () => {}, schema: s3, contracts: { Counter: { abi: counterAbi, chain: 'local', address: COUNTER, startBlock: 0 } } })
  ix.on('Counter:Inc', async ({ event, db }) => {
    await db.insert('item', { id: event.id, amount: event.args.amount * 10n ** 20n })
    await db.insert('other', { id: event.id, amount: Number(event.args.amount) })
  })
  indexers.push(ix)
  await ix.start()
  const between = await ix.db.selectFrom('item').select('amount').where((eb) => eb.between('amount', 3n * 10n ** 20n, 9n * 10n ** 20n)).orderBy('amount').execute()
  expect(between.map((r) => r.amount)).toEqual([3n, 6n, 9n].map((x) => x * 10n ** 20n))
  // Inner unqualified `amount` is item.amount (bigint), even though the outer table also has an int `amount`.
  const nested = await ix.db.selectFrom('other').select('id').where('id', 'in', (qb) => qb.selectFrom('item').select('id').where('amount', '>', 6n * 10n ** 20n)).orderBy('id').execute()
  expect(nested.length).toBe(2)
})

test('a too-many-results error shrinks the range only for that stretch; a block-range limit caps it', async () => {
  // Dense logs in blocks 1..40, then sparse.
  const c = chain(380, (i) => (i <= 40 || i % 50 === 0 ? [{ who: A, amount: BigInt(i) }] : []))
  c.maxLogs = 10
  c.finalizedLag = 0
  const ix = indexer(c, { tipDistance: 1000, stopAtBlock: 380, initialBlockRange: 20 })
  await ix.start()
  expect((await state(ix)).totals).toEqual(truth(c).totals)
  const spans = rangedLogFetches(c, 0).map((f) => Number(f.toBlock) - Number(f.fromBlock) + 1)
  // After the dense stretch the range grows back past the ~10-block windows it needed there.
  expect(Math.max(...spans.slice(-3))).toBeGreaterThan(40)
  expect(spans.length).toBeLessThan(30) // stuck at ~9 blocks it would take ~45

  const c2 = chain(380, (i) => (i % 7 === 0 ? [{ who: A, amount: BigInt(i) }] : []))
  c2.maxRange = 25
  c2.finalizedLag = 0
  const ix2 = indexer(c2, { tipDistance: 1000, stopAtBlock: 380 })
  await ix2.start()
  expect((await state(ix2)).totals).toEqual(truth(c2).totals)
  // Once the limit is known, no request exceeds it: only the first (concurrent) round can.
  const oversized = rangedLogFetches(c2, 0).filter((f) => Number(f.toBlock) - Number(f.fromBlock) + 1 > 25)
  expect(oversized.length).toBeLessThanOrEqual(4)
}, 20_000) // ~2.5–4s alone against Postgres; slower under a full parallel run

test('dense ranges are fetched and applied in bounded pieces, in order', async () => {
  // 3 logs in every block, plus a provider result limit, so pieces end mid-range.
  const c = chain(300, (i) => (i > 0 ? [{ who: A, amount: BigInt(i) }, { who: B, amount: 1n }, { who: A, amount: 2n }] : []))
  c.maxLogs = 40
  c.finalizedLag = 0
  const seen: bigint[] = []
  const ix = indexer(c, { tipDistance: 1000, stopAtBlock: 300, initialBlockRange: 120, maxChunkLogs: 50, concurrency: 3 }, (amount) => { if (amount > 2n) seen.push(amount) })
  await ix.start()
  expect((await state(ix)).totals).toEqual(truth(c).totals)
  // Every block's first log was handled exactly once, in block order.
  expect(seen).toEqual(Array.from({ length: 298 }, (_, k) => BigInt(k + 3)))
  // No single fetch returned more than the result limit (pieces stayed small).
  expect(rangedLogFetches(c, 0).length).toBeGreaterThan(300 * 3 / 50)
})

test('bounded backfill covers every address batch before advancing the cursor', async () => {
  const addresses = Array.from({ length: 501 }, (_, i) => `0x${(i + 1).toString(16).padStart(40, '0')}` as const)
  const c = chain(12, (i) => i > 0 ? [
    { who: A, amount: BigInt(i * 3), address: addresses[0] },
    { who: B, amount: BigInt(i * 3 + 1), address: addresses[500] },
    { who: B, amount: BigInt(i * 3 + 2), address: addresses[500] },
  ] : [])
  c.maxLogs = 4
  c.finalizedLag = 0
  const seen: bigint[] = []
  const ix = indexer(c, {
    stopAtBlock: 12, initialBlockRange: 12, maxChunkLogs: 2, concurrency: 1,
    contracts: { Counter: { abi: counterAbi, chain: 'local', address: addresses, startBlock: 0 } },
  }, (amount) => { seen.push(amount) })
  await ix.start()
  expect(seen).toEqual(Array.from({ length: 36 }, (_, i) => BigInt(i + 3)))
})

test('oversized responses are aborted and refetched in smaller ranges; dense stretches size requests by density', async () => {
  // A dense stretch (5 logs per block in 100..199) inside a sparse chain; no provider limits at all.
  const c = chain(400, (i) => (i >= 100 && i < 200 ? Array.from({ length: 5 }, (_, k) => ({ who: k % 2 ? A : B, amount: BigInt(i * 10 + k) })) : i % 40 === 0 ? [{ who: A, amount: 1n }] : []))
  c.finalizedLag = 0
  // ~600 bytes per raw log: 30 KB allows ~50 logs per response.
  const ix = indexer(c, { tipDistance: 1000, stopAtBlock: 400, initialBlockRange: 400, maxResponseBytes: 30_000 })
  await ix.start()
  expect((await state(ix)).totals).toEqual(truth(c).totals)
  const errors = ix.chain('local').rpc.stats.errors
  expect(Object.keys(errors).some((k) => k.includes('response size exceeded'))).toBe(true)
})

test('a single block over the response size limit is still read; the range estimate recovers from 1 block', async () => {
  // Block 50 alone is ~60 logs (~36 KB) against a 20 KB response limit, so the range shrinks to one block.
  const c = chain(400, (i) => (i === 50 ? Array.from({ length: 60 }, (_, k) => ({ who: k % 2 ? A : B, amount: BigInt(k + 1) })) : i % 25 === 0 ? [{ who: A, amount: 1n }] : []))
  c.finalizedLag = 0
  const ix = indexer(c, { tipDistance: 1000, stopAtBlock: 400, initialBlockRange: 64, maxResponseBytes: 20_000 })
  await ix.start()
  expect((await state(ix)).totals).toEqual(truth(c).totals)
  const spans = rangedLogFetches(c, 0).map((f) => Number(f.toBlock) - Number(f.fromBlock) + 1)
  expect(spans).toContain(1)
  // After the one-block fetch the estimate grows again instead of staying at 1.
  expect(Math.max(...spans.slice(spans.lastIndexOf(1)))).toBeGreaterThan(8)
})

// ---------------------------------------------------------------- recursive factories

/** Registry addresses; ROOT is the static seed. */
const reg = (n: number) => `0x${(0xabc000 + n).toString(16).padStart(40, '0')}` as const
const [ROOT, RA, RB, RC, RD, RE] = [0, 1, 2, 3, 4, 5].map(reg) as [`0x${string}`, `0x${string}`, `0x${string}`, `0x${string}`, `0x${string}`, `0x${string}`]
const link = (parent: `0x${string}`, child: `0x${string}`): MockLog => ({ who: child, amount: 0n, address: parent, link: true })
const inc = (registry: `0x${string}`, amount: bigint): MockLog => ({ who: A, amount, address: registry })
const regSchema = {
  seen: table({ id: t.text().primaryKey(), registry: t.hex().notNull(), amount: t.bigint().notNull(), block: t.bigint().notNull() }),
  links: table({ child: t.hex().primaryKey(), parent: t.hex().notNull() }),
}

/** A recursive Registry seeded with ROOT. `order` receives Inc amounts in handler order. */
function registryIndexer(c: MockChain, opts: Record<string, any> = {}, history?: 'full' | 'fromDiscovery', order: bigint[] = []) {
  const { chainOpts, rest } = split(opts)
  const ix = createIndexer({
    chains: { local: { id: c.chainId, rpc: c.url, tipDistance: 3, pollingIntervalMs: 30, ...chainOpts } },
    ...freshDb(),
    log: () => {},
    schema: regSchema,
    contracts: { Registry: { abi: registryAbi, chain: 'local', address: ROOT, startBlock: 0, factory: { contract: 'Registry', event: registryAbi[1], parameter: 'child', history } } },
    ...rest,
  })
  ix.on('Registry:Inc', async ({ event, db }) => {
    order.push(event.args.amount)
    // insert, not upsert: an event delivered twice fails the chunk
    await db.insert('seen', { id: event.id, registry: event.log.address.toLowerCase() as `0x${string}`, amount: event.args.amount, block: event.block.number })
  })
  ix.on('Registry:Link', async ({ event, db }) => {
    await db.upsert('links', { child: event.args.child.toLowerCase() as `0x${string}`, parent: event.log.address.toLowerCase() as `0x${string}` }, {})
  })
  indexers.push(ix)
  return ix
}
const amounts = async (ix: any) => (await ix.store.own.selectFrom('seen').select('amount').execute()).map((r: any) => r.amount as bigint).sort((x: bigint, y: bigint) => (x < y ? -1 : x > y ? 1 : 0))
const childSet = async (ix: any, c: MockChain) => (await ix.store.children(c.chainId)).map((r: any) => r.address).sort()
const logsAt = (m: Record<number, MockLog[]>) => (i: number) => m[i] ?? []

test('recursive factory: a 4-level chain (root -> A -> B -> C) is indexed through backfill, catch-up and the tip', async () => {
  const c = chain(30, logsAt({
    2: [inc(RC, 2n)], // before C is linked: not indexed (history defaults to fromDiscovery)
    3: [link(ROOT, RA)], 8: [link(RA, RB)], 12: [link(RB, RC)], 15: [inc(RC, 15n)],
    20: [inc(RC, 20n), inc(RB, 21n)], 27: [link(RC, RD)], 28: [inc(RD, 28n)],
  }))
  c.finalizedLag = 6 // backfill to 24, then range catch-up and block-by-block
  const ix = registryIndexer(c, { initialBlockRange: 4, maxBlockRange: 4 })
  await ix.start()
  c.mine([link(RD, RE)])
  c.mine([inc(RE, 40n), inc(RA, 41n)])
  await until(() => at(ix) === BigInt(c.head()))
  expect(await amounts(ix)).toEqual([15n, 20n, 21n, 28n, 40n, 41n])
  expect(await childSet(ix, c)).toEqual([RA, RB, RC, RD, RE])
})

test('recursive factory: a whole chain created in one block (one transaction) resolves, with events after each link', async () => {
  const c = chain(10, logsAt({ 5: [inc(RB, 1n), link(ROOT, RA), link(RA, RB), inc(RB, 2n), link(RB, RC), inc(RC, 3n), inc(RA, 4n)] }))
  c.finalizedLag = 0
  const order: bigint[] = []
  const ix = registryIndexer(c, { initialBlockRange: 1000 }, undefined, order)
  await ix.start()
  // The same at the tip, where blocks are fetched by hash.
  c.mine([link(RC, RD), link(RD, RE), inc(RE, 10n), link(RE, reg(6)), inc(reg(6), 11n)])
  await until(() => at(ix) === BigInt(c.head()))
  // Same-block logs before the link are in the discovery block, so they count too.
  expect(order).toEqual([1n, 2n, 3n, 4n, 10n, 11n])
  expect(await childSet(ix, c)).toEqual([RA, RB, RC, RD, RE, reg(6)])
})

test('recursive factory: cycles and a child linked by several parents are deduplicated', async () => {
  const c = chain(10, logsAt({
    2: [link(ROOT, RA)], 3: [link(RA, RB)],
    4: [link(RB, RA), link(RB, ROOT), link(RA, RA)], // back to an ancestor, the seed, itself
    5: [link(RA, RC), link(RB, RC), link(RB, '0x0000000000000000000000000000000000000000')], 6: [inc(RC, 6n), inc(RA, 7n), inc(ROOT, 8n)],
  }))
  c.finalizedLag = 2
  const ix = registryIndexer(c, { initialBlockRange: 2 })
  await ix.start()
  c.mine([link(RC, RB), link(RC, RD), link(RA, RD), link(RD, RD)])
  c.mine([inc(RD, 9n)])
  await until(() => at(ix) === BigInt(c.head()))
  expect(await amounts(ix)).toEqual([6n, 7n, 8n, 9n])
  expect(await childSet(ix, c)).toEqual([RA, RB, RC, RD]) // the seed is not a child, nor the zero address (an unlink)
})

test('a child linked twice in one range keeps its earliest link, even when that link is found in a later discovery round', async () => {
  // Root links C directly at 9 (seen first), and through A at 4 (found only after A's logs are fetched).
  const c = chain(12, logsAt({ 2: [link(ROOT, RA)], 4: [link(RA, RC)], 6: [inc(RC, 6n)], 9: [link(ROOT, RC)], 10: [inc(RC, 10n)] }))
  c.finalizedLag = 0
  const ix = registryIndexer(c, { initialBlockRange: 1000, stopAtBlock: 12 })
  await ix.start()
  expect(await amounts(ix)).toEqual([6n, 10n])
  expect((await ix.store.children(c.chainId)).find((r: any) => r.address === RC)?.block).toBe(4n)
})

test("history: 'full' applies a child's earlier events in chain order during backfill, and right after the link at the tip", async () => {
  const c = chain(20, logsAt({
    1: [inc(RA, 1n)], 2: [inc(RC, 2n)], 3: [link(ROOT, RA)], 4: [inc(RC, 4n), inc(RE, 104n)],
    5: [inc(RD, 105n), inc(RA, 5n)], 6: [link(RD, RE)], 7: [inc(RD, 107n)], 8: [inc(RE, 108n)],
    10: [link(RA, RC)], 12: [inc(RC, 12n)],
  }))
  c.finalizedLag = 3
  const order: bigint[] = []
  const ix = registryIndexer(c, { initialBlockRange: 3, maxBlockRange: 3 }, 'full', order)
  await ix.start()
  // Backfill (to the finalized block): every child is found first, so events are in chain order
  // (C's events at 2 and 4 come before A's at 5, though C is linked only at 10).
  expect(order).toEqual([1n, 2n, 4n, 5n, 12n])
  // D (with child E linked at block 6) is linked at the tip: their earlier events come right after the link.
  c.mine([inc(RA, 200n), link(RC, RD), inc(RD, 201n)])
  await until(() => at(ix) === BigInt(c.head()))
  expect(order).toEqual([1n, 2n, 4n, 5n, 12n, 200n, 104n, 105n, 107n, 108n, 201n])
  const late = await ix.store.own.selectFrom('seen').select(['amount', 'block']).where('registry', '=', RE).orderBy('block').execute()
  expect(late.map((r: any) => r.block)).toEqual([4n, 8n]) // late events keep their own block
  expect(await childSet(ix, c)).toEqual([RA, RC, RD, RE])
})

test("history: 'full' after a restart: a child linked past the old cursor gets its earlier events once, right after the link", async () => {
  const m = logsAt({ 1: [inc(RA, 1n)], 2: [inc(RC, 2n)], 3: [link(ROOT, RA)], 4: [inc(RC, 4n)], 10: [link(RA, RC)], 11: [inc(RC, 11n)], 14: [link(RC, RD)] })
  const c = chain(16, (i) => [...m(i), ...(i === 7 ? [inc(RD, 7n)] : [])])
  c.finalizedLag = 0
  const db = sharedDb()
  const first = registryIndexer(c, { ...db, stopAtBlock: 6 }, 'full')
  await first.start()
  await first.close()
  const order: bigint[] = []
  const second = registryIndexer(c, { ...db, stopAtBlock: 16, initialBlockRange: 2, maxBlockRange: 2 }, 'full', order)
  await second.start()
  expect(order).toEqual([2n, 4n, 11n, 7n])
  expect(await amounts(second)).toEqual([1n, 2n, 4n, 7n, 11n])
})

test('a reorg that removes the block linking B drops B and C as children and reverts their writes, late history included', async () => {
  const c = chain(20, logsAt({ 2: [link(ROOT, RA)], 5: [inc(RC, 50n)] }))
  c.finalizedLag = 10
  const ix = registryIndexer(c, {}, 'full')
  await ix.start()
  c.mine([link(RA, RB)])
  c.mine([link(RB, RC), inc(RB, 1n)])
  c.mine([inc(RC, 2n)])
  await until(() => at(ix) === BigInt(c.head()))
  expect(await amounts(ix)).toEqual([1n, 2n, 50n])
  expect(await childSet(ix, c)).toEqual([RA, RB, RC])
  c.reorg(3, [[], [], [], []])
  await until(() => metrics(ix).reorgs > 0 && at(ix) === BigInt(c.head()))
  expect(await amounts(ix)).toEqual([])
  expect(await childSet(ix, c)).toEqual([RA])
  expect((await ix.store.own.selectFrom('links').select('child').execute()).map((r: any) => r.child)).toEqual([RA])
  // Linked again on the new fork: found again, with its (canonical) history.
  c.mine([link(RA, RC)])
  await until(() => at(ix) === BigInt(c.head()))
  expect(await amounts(ix)).toEqual([50n])
  expect(await childSet(ix, c)).toEqual([RA, RC])
})

test('recursive factory rebuild after a handler change replays from cache with no eth_getLogs, late tip history included', async () => {
  const c = chain(30, logsAt({
    2: [link(ROOT, RA)], 4: [inc(RD, 4n)], 6: [link(RA, RB)], 9: [inc(RB, 9n)], 12: [link(RB, RC)], 15: [inc(RC, 15n)], 18: [link(RD, RE)], 19: [inc(RE, 19n)],
  }))
  c.finalizedLag = 4
  const db = { ...sharedDb(), finalityCheckIntervalMs: 0 }
  const ix1 = registryIndexer(c, db, 'full')
  await ix1.start()
  c.mine([link(RC, RD), inc(RD, 31n)]) // D (and E through it) linked at the tip: late history
  for (let i = 0; i < 5; i++) { c.mine(); await Bun.sleep(40) }
  await until(() => at(ix1) === BigInt(c.head()) && ix1.store.getCachedTo(c.chainId) === BigInt(c.head() - 4))
  c.finalizedLag = 0
  c.mine()
  await until(() => at(ix1) === BigInt(c.head()) && ix1.store.getCachedTo(c.chainId) === BigInt(c.head()))
  await ix1.stop()
  const expected = [4n, 9n, 15n, 19n, 31n]
  expect(await amounts(ix1)).toEqual(expected)

  const before = c.getLogsCalls.length
  const ix2 = registryIndexer(c, { ...db, version: '2' }, 'full')
  expect(ix2.buildId).not.toBe(ix1.buildId)
  await ix2.start()
  await until(() => ix2.status().ready)
  expect(c.getLogsCalls.slice(before).filter((f) => f.address)).toEqual([])
  expect(await amounts(ix2)).toEqual(expected)
  expect(await childSet(ix2, c)).toEqual([RA, RB, RC, RD, RE])
})

test('factory config errors are reported at construction', () => {
  const mk = (factory: any) => () => createIndexer({ chains: { a: { id: 1, rpc: 'http://x' } }, database: ':memory:', schema, contracts: { R: { abi: registryAbi, chain: 'a', address: ROOT, startBlock: 0, factory } } } as any)
  expect(mk({ event: registryAbi[1], parameter: 'child' })).toThrow('factory needs an address or a contract')
  expect(mk({ contract: 'Nope', event: registryAbi[1], parameter: 'child' })).toThrow('factory contract Nope is not configured on chain a')
  expect(mk({ contract: 'R', event: registryAbi[1], parameter: 'child', history: 'all' })).toThrow("factory.history must be 'full' or 'fromDiscovery'")
})

test('a rebuild finds a grandchild linked by a child whose earliest link turns up in a later discovery round', async () => {
  // ROOT links A at 2 and C at 9; A links C at 4 (earlier, found a round later). C links D at 6; D emits at 7.
  const c = chain(12, logsAt({ 2: [link(ROOT, RA)], 4: [link(RA, RC)], 6: [link(RC, RD)], 7: [inc(RD, 7n)], 9: [link(ROOT, RC)], 10: [inc(RC, 10n)] }))
  c.finalizedLag = 0
  const db = sharedDb()
  const ix1 = registryIndexer(c, { ...db, stopAtBlock: 12 })
  await ix1.start()
  expect(await amounts(ix1)).toEqual([7n, 10n])
  await ix1.close()
  const before = c.getLogsCalls.length
  const ix2 = registryIndexer(c, { ...db, stopAtBlock: 12, version: '2' })
  await ix2.start()
  expect(c.getLogsCalls.slice(before).filter((f) => f.address)).toEqual([])
  expect(await childSet(ix2, c)).toEqual([RA, RC, RD])
  expect(await amounts(ix2)).toEqual([7n, 10n])
})

// ---------------------------------------------------------------- recursive factories: model check

/** Seeded random registry trees (links, cycles, unlinks, multi-parent), checked against a model of the rules. */
function randomTree(seed: number, blocks: number) {
  let x = seed * 2654435761 % 2 ** 32 || 1
  const rnd = (n: number) => { x ^= x << 13; x >>>= 0; x ^= x >>> 17; x ^= x << 5; x >>>= 0; return x % n }
  const nodes = [0, 1, 2, 3, 4, 5, 6, 7].map(reg)
  let amount = 0n
  const gen = (): MockLog[] => {
    const out: MockLog[] = []
    for (let k = rnd(4); k > 0; k--) {
      const r = rnd(10)
      if (r < 4) out.push(link(nodes[rnd(8)]!, r === 0 && rnd(3) === 0 ? '0x0000000000000000000000000000000000000000' : nodes[1 + rnd(7)]!))
      else out.push(inc(nodes[rnd(8)]!, ++amount))
    }
    return out
  }
  const pre = Array.from({ length: blocks }, (_, i) => (i === 0 ? [] : gen()))
  return { pre, gen }
}
/** The Inc amounts the rules say are indexed on chain `c`. */
function expectedAmounts(c: MockChain, history: 'full' | 'fromDiscovery') {
  const disc = new Map<string, number>([[ROOT, 0]])
  const logs = c.blocks.flatMap((b) => b.logs.map((l) => ({ ...l, block: b.number })))
  for (let changed = true; changed; ) {
    changed = false
    for (const l of logs) {
      if (!l.link || l.who === '0x0000000000000000000000000000000000000000' || l.who === ROOT) continue
      const p = disc.get(l.address!)
      if (p === undefined || (history === 'fromDiscovery' && l.block < p)) continue
      const b = history === 'full' ? 0 : l.block
      if (!(disc.get(l.who)! <= b)) { disc.set(l.who, b); changed = true }
    }
  }
  return logs.filter((l) => !l.link && disc.has(l.address!) && l.block >= disc.get(l.address!)!).map((l) => l.amount).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
}

const MODEL_SEEDS = process.env.MODEL_SEEDS ? Number(process.env.MODEL_SEEDS) : 4
for (const history of ['fromDiscovery', 'full'] as const) {
  test(`recursive factory model (${history}): backfill, rebuild, restart and the tip with a reorg agree with the rules`, async () => {
    for (let seed = 1; seed <= MODEL_SEEDS; seed++) {
      const { pre, gen } = randomTree(seed, 24)
      const ctx = `seed ${seed}`
      // Backfill only, then a rebuild of the same data from the cache.
      const c1 = chain(23, (i) => pre[i]!)
      c1.finalizedLag = 0
      const db = sharedDb()
      const want1 = expectedAmounts(c1, history)
      const ix1 = registryIndexer(c1, { ...db, stopAtBlock: 23, initialBlockRange: 3, maxBlockRange: 3 }, history)
      await ix1.start()
      expect([ctx, await amounts(ix1)]).toEqual([ctx, want1])
      await ix1.close()
      const ix2 = registryIndexer(c1, { ...db, stopAtBlock: 23, version: '2' }, history)
      await ix2.start()
      expect([ctx, await amounts(ix2)]).toEqual([ctx, want1])
      await ix2.close()
      // A restart midway, then the rest.
      const db3 = sharedDb()
      const ix3 = registryIndexer(c1, { ...db3, stopAtBlock: 9, initialBlockRange: 2, maxBlockRange: 2 }, history)
      await ix3.start()
      await ix3.close()
      const ix4 = registryIndexer(c1, { ...db3, stopAtBlock: 23, initialBlockRange: 2, maxBlockRange: 2 }, history)
      await ix4.start()
      expect([ctx, await amounts(ix4)]).toEqual([ctx, want1])
      await ix4.close()
      // Live: backfill, catch-up and the tip, with a reorg at the tip.
      const c2 = chain(16, (i) => pre[i]!)
      c2.finalizedLag = 4
      const ix5 = registryIndexer(c2, { initialBlockRange: 3, maxBlockRange: 3 }, history)
      await ix5.start()
      for (let i = 16; i < 24; i++) { c2.mine(pre[i]); await Bun.sleep(15) }
      await until(() => at(ix5) === BigInt(c2.head()))
      c2.reorg(3, [gen(), gen(), gen(), gen()])
      await until(() => metrics(ix5).reorgs > 0 && at(ix5) === BigInt(c2.head()))
      for (let i = 0; i < 3; i++) { c2.mine(gen()); await Bun.sleep(15) }
      await until(() => at(ix5) === BigInt(c2.head()))
      expect([ctx, await amounts(ix5)]).toEqual([ctx, expectedAmounts(c2, history)])
      await ix5.close()
      // Free connections and servers between seeds (afterEach only runs once per test).
      indexers.splice(0)
      chains.splice(0).forEach((x) => x.stop())
    }
  }, 120_000)
}

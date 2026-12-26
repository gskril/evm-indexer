import { afterAll } from 'bun:test'
import { SQL } from 'bun'

import { createIndexer, t, table } from '../src/index.ts'
import { COUNTER, counterAbi, MockChain, type MockLog } from './mock-chain.ts'
import { temporaryDatabases } from './temp-db.ts'

export const A = '0x00000000000000000000000000000000000000a1'
export const B = '0x00000000000000000000000000000000000000b2'

// TEST_DATABASE_URL=postgres://... runs every test against Postgres (one schema per database).
export const PG = process.env.TEST_DATABASE_URL
/** Call once per test file: it registers the file's own cleanup (a module-level one would run after the first file). */
export function testDatabases() {
  const schemas: string[] = []
  afterAll(async () => {
    if (!PG || schemas.length === 0) return
    const sql = new SQL(PG)
    for (const s of schemas) await sql.unsafe(`DROP SCHEMA IF EXISTS "${s}" CASCADE`)
    await sql.close()
  })
  const tmpFile = temporaryDatabases()
  /** A database that can be shared by several indexers (a file, or a Postgres schema). */
  const sharedDb = () => {
    if (!PG) return { database: tmpFile() }
    const databaseSchema = `t_${process.pid}_${schemas.length}_${Date.now() % 1e6}`
    schemas.push(databaseSchema)
    return { database: PG, databaseSchema }
  }
  const freshDb = () => (PG ? sharedDb() : { database: ':memory:' })
  return { sharedDb, freshDb }
}

export const schema = {
  totals: table({ who: t.hex().primaryKey(), total: t.bigint().notNull() }),
  incs: table({ id: t.text().primaryKey(), who: t.hex().notNull(), amount: t.bigint().notNull(), block: t.bigint().notNull() }),
}
const CHAIN_KEYS = new Set(['maxBlockRange', 'rpc', 'rpcOutageMs', 'ws', 'pollingIntervalMs', 'stopAtBlock', 'finalityCheckIntervalMs', 'wsStaleAfterMs', 'statusLogIntervalMs', 'initialBlockRange', 'maxChunkLogs', 'maxResponseBytes', 'concurrency', 'tipDistance', 'finality', 'useBloom'])
export function split(opts: Record<string, any>) {
  const chainOpts: Record<string, any> = {}
  const rest: Record<string, any> = {}
  for (const [k, v] of Object.entries(opts)) (CHAIN_KEYS.has(k) ? chainOpts : rest)[k] = v
  return { chainOpts, rest }
}

/** Starts mock chains and indexers; close() stops everything this harness started. */
export function harness(freshDb: ReturnType<typeof testDatabases>['freshDb']) {
  const chains: MockChain[] = []
  const indexers: any[] = []

  function chain(n: number, logsAt?: (i: number) => MockLog[], chainId?: number) {
    const c = new MockChain(n, logsAt, chainId).start()
    chains.push(c)
    return c
  }

  function indexer(c: MockChain, opts: Record<string, any> = {}, onInc?: (amount: bigint) => unknown) {
    const { chainOpts, rest } = split(opts)
    const ix = createIndexer({
      chains: { local: { id: c.chainId, rpc: c.url, tipDistance: 3, pollingIntervalMs: 30, ...chainOpts } },
      ...freshDb(),
      // Test files and outage tests overlap: the default 10 each can use up Postgres's 100 connections.
      pool: { max: 3 },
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

  async function close() {
    await Promise.all(indexers.splice(0).map((i) => i.close().catch(() => {})))
    chains.splice(0).forEach((c) => c.stop())
  }
  return { chains, indexers, chain, indexer, close }
}
export type Harness = ReturnType<typeof harness>

/** This instance's own tables, read through the typed Kysely builder. */
export const state = (ix: any) => read(ix.store.own)
/** The public views (what an API would query). */
export const viewState = (ix: any) => read(ix.db)
async function read(db: any) {
  const rows = await db.selectFrom('totals').selectAll().execute()
  const totals = new Map<string, bigint>(rows.map((r: any) => [r.who, r.total]))
  const incs = Number((await db.selectFrom('incs').select((eb: any) => eb.fn.countAll().as('c')).executeTakeFirst()).c)
  return { totals, incs }
}
export const truth = (c: MockChain) => ({ totals: c.totals(), incs: c.blocks.reduce((n, b) => n + b.logs.filter((l) => (l.address ?? COUNTER) === COUNTER).length, 0) })
export async function until(cond: () => boolean, ms = 5000) {
  const t0 = Date.now()
  while (!cond()) { if (Date.now() - t0 > ms) throw new Error('timeout'); await Bun.sleep(10) }
}
export const every3 = (i: number): MockLog[] => (i % 3 === 0 ? [{ who: i % 2 ? A : B, amount: BigInt(i) }] : [])
export const at = (ix: any) => ix.chain('local').cursor as bigint
export const metrics = (ix: any) => ix.chain('local').metrics

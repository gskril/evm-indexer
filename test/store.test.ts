import { afterAll, describe, expect, test } from 'bun:test'
import { SQL } from 'bun'
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { t, table } from '../src/index.ts'
import { Store } from '../src/store.ts'

// TEST_DATABASE_URL=postgres://... runs these against Postgres too.
const PG = process.env.TEST_DATABASE_URL
const schemas: string[] = []
afterAll(async () => {
  if (!PG || schemas.length === 0) return
  const sql = new SQL(PG)
  for (const s of schemas) await sql.unsafe(`DROP SCHEMA IF EXISTS "${s}" CASCADE`)
  await sql.close()
})
function db() {
  if (!PG) return { database: join(mkdtempSync(join(tmpdir(), 'evmidx-store-')), 's.db'), pgSchema: undefined }
  const pgSchema = `st_${process.pid}_${schemas.length}_${Date.now() % 1e6}`
  schemas.push(pgSchema)
  return { database: PG, pgSchema }
}

const schema = {
  acct: table({ id: t.hex().primaryKey(), v: t.bigint().notNull() }),
  named: table({ name: t.text().primaryKey(), v: t.int().notNull() }),
  doc: table({ id: t.int().primaryKey(), label: t.text(), body: t.json() }),
}
const open = (d: ReturnType<typeof db>, maxCacheRows = 0, keyFilterAfterMisses = 0) => Store.open(d.database, schema, { buildHash: 'b1', pgSchema: d.pgSchema, maxCacheRows, keyFilterAfterMisses, log: () => {} })
const hex = (i: number) => `0x${i.toString(16).padStart(40, '0')}` as const

async function unit(s: Store<typeof schema>, fn: () => Promise<void>) {
  s.begin(1, 1_000_000n)
  await fn()
  await s.commit()
}

test('json columns cannot be primary keys', () => {
  expect(() => table({ id: t.json<Record<string, number>>().primaryKey(), v: t.int() })).toThrow("can't be json")
})

test('keys committed while a key filter is being built are not lost', async () => {
  const d = db()
  let s = await open(d)
  // More than one scan page, so the build pages through the table.
  await unit(s, async () => {
    for (let i = 0; i < 25_000; i++) await s.insert('acct', { id: hex(2 * i + 2), v: 1n })
  })
  await s.close()
  s = await open(d) // tables not empty: the filter is built lazily on the first miss
  // Start a build, and while it runs commit a key that sorts before the scan's later pages.
  const building = s.find('acct', { id: hex(1) })
  await unit(s, () => s.insert('acct', { id: hex(3), v: 77n }))
  expect(await building).toBeUndefined()
  await unit(s, () => s.upsert('acct', { id: hex(3), v: 1n }, (r) => ({ v: r.v + 1n })))
  expect((await s.find('acct', { id: hex(3) }))?.v).toBe(78n)
  // Keys from the scan are present too.
  await unit(s, () => s.upsert('acct', { id: hex(40_000), v: 1n }, (r) => ({ v: r.v + 1n })))
  expect((await s.find('acct', { id: hex(40_000) }))?.v).toBe(2n)
  await s.close()
}, 60_000)

test('a key filter rules out absent rows and keeps present ones', async () => {
  const d = db()
  let s = await open(d)
  await unit(s, async () => {
    for (let i = 0; i < 100; i++) await s.insert('acct', { id: hex(i), v: BigInt(i) })
  })
  await s.close()
  s = await open(d)
  for (let i = 0; i < 100; i++) expect((await s.find('acct', { id: hex(i) }))?.v).toBe(BigInt(i))
  for (let i = 100; i < 200; i++) expect(await s.find('acct', { id: hex(i) })).toBeUndefined()
  await s.close()
})

test('a resumed store reads few keys without scanning the table, then builds the filter after enough misses', async () => {
  const d = db()
  let s = await open(d)
  await unit(s, async () => {
    for (let i = 0; i < 50; i++) await s.insert('acct', { id: hex(i), v: BigInt(i) })
  })
  await s.close()
  s = await open(d, 0, 5)
  const filters = (s as any).keyFilters as Map<string, unknown>
  for (let i = 0; i < 4; i++) expect((await s.find('acct', { id: hex(i) }))?.v).toBe(BigInt(i))
  expect(await s.find('acct', { id: hex(999) })).toBeUndefined() // 5th miss: builds the filter
  expect(filters.has('acct')).toBe(true)
  expect(await s.find('acct', { id: hex(1000) })).toBeUndefined()
  expect((await s.find('acct', { id: hex(49) }))?.v).toBe(49n)
  await s.close()
  s = await open(d, 0, 1000)
  for (let i = 0; i < 20; i++) await s.find('acct', { id: hex(i + 500) })
  expect(((s as any).keyFilters as Map<string, unknown>).has('acct')).toBe(false)
  await s.close()
})

test('keys written before a deferred filter build (committed, dirty, or during the scan) are kept', async () => {
  const d = db()
  let s = await open(d)
  await unit(s, async () => {
    for (let i = 0; i < 30; i++) await s.insert('acct', { id: hex(i), v: 1n })
  })
  await s.close()
  s = await open(d, 0, 5) // maxCacheRows 0: every commit evicts, so committed keys live only in the DB
  expect(await s.find('acct', { id: hex(100) })).toBeUndefined()
  expect(await s.find('acct', { id: hex(101) })).toBeUndefined()
  await unit(s, () => s.insert('acct', { id: hex(200), v: 2n })) // committed before the build
  s.begin(1, 1_000_000n)
  await s.upsert('acct', { id: hex(201), v: 3n }) // dirty when the build starts
  expect(await s.find('acct', { id: hex(102) })).toBeUndefined()
  const building = s.find('acct', { id: hex(103) }) // 5th miss: starts the scan
  await s.insert('acct', { id: hex(202), v: 4n }) // written while the scan runs
  expect(await building).toBeUndefined()
  await s.commit()
  expect(((s as any).keyFilters as Map<string, unknown>).has('acct')).toBe(true)
  for (const [i, v] of [[200, 2n], [201, 3n], [202, 4n], [7, 1n]] as const) expect((await s.find('acct', { id: hex(i) }))?.v).toBe(v)
  await s.close()
})

test('a full row cache drops its least recently used rows, not all of them', async () => {
  const d = db()
  const s = await open(d, 8)
  await unit(s, async () => {
    for (let i = 0; i < 8; i++) await s.insert('acct', { id: hex(i), v: BigInt(i) })
  })
  await unit(s, async () => {
    await s.find('acct', { id: hex(0) }) // recently used: kept
    await s.insert('acct', { id: hex(8), v: 8n }) // 9 rows > 8: trimmed to 6
  })
  const reads = s.stats.dbReads
  expect((await s.find('acct', { id: hex(0) }))?.v).toBe(0n)
  expect((await s.find('acct', { id: hex(8) }))?.v).toBe(8n)
  expect(s.stats.dbReads).toBe(reads)
  expect((await s.find('acct', { id: hex(1) }))?.v).toBe(1n) // dropped: read back from the database
  expect(s.stats.dbReads).toBe(reads + 1)
  await s.close()
})

test('preloaded tables answer lookups from memory', async () => {
  const d = db()
  let s = await open(d)
  await unit(s, async () => {
    for (let i = 0; i < 30; i++) await s.insert('acct', { id: hex(i), v: BigInt(i) })
  })
  await s.close()
  s = await Store.open(d.database, schema, { buildHash: 'b1', pgSchema: d.pgSchema, maxCacheRows: 100, keyFilterAfterMisses: 0, log: () => {} })
  await s.preload(['acct'])
  const reads = s.stats.dbReads
  expect((await s.find('acct', { id: hex(7) }))?.v).toBe(7n)
  expect(await s.find('acct', { id: hex(99) })).toBeUndefined()
  await unit(s, () => s.upsert('acct', { id: hex(7), v: 0n }, (r) => ({ v: r.v + 1n })))
  expect((await s.find('acct', { id: hex(7) }))?.v).toBe(8n)
  expect(s.stats.dbReads).toBe(reads)
  await s.close()
})

test('stale instances are dropped at startup; live, held and recent ones are kept', async () => {
  const d = db()
  const o = (buildHash: string) => Store.open(d.database, schema, { buildHash, pgSchema: d.pgSchema, leaseMs: 1500, log: () => {} })
  const old1 = await o('old1')
  await old1.close()
  const live = await o('live')
  expect(await live.publish()).toBe(true)
  await live.close()
  const old2 = await o('old2')
  await old2.close()
  const a = await o('cur')
  // A duplicate of this build, as older versions made for overlapping deploys.
  await a.k.insertInto('_builds').values({ id: 'curr1', hash: 'cur', owner: 'x', created_at: 0, started_at: 0, heartbeat_at: 0, tables: '[]' }).execute()
  // A duplicate whose heartbeat is recent (another process may hold it): kept.
  await a.k.insertInto('_builds').values({ id: 'curr2', hash: 'cur', owner: 'y', created_at: 0, started_at: 0, heartbeat_at: Date.now() - 60_000, tables: '[]' }).execute()
  const held = await o('held') // a running process of another build
  const dropped = await a.pruneStale(1)
  expect(dropped.sort()).toEqual(['curr1', 'old1'])
  expect((await a.builds()).map((x) => x.id).sort()).toEqual(['cur', 'curr2', 'held', 'live', 'old2'].sort())
  await held.close()
  await a.close()
})

test('text keys with lone surrogates match the stored (U+FFFD) value', async () => {
  const d = db()
  let s = await open(d)
  await unit(s, () => s.insert('named', { name: 'x\uFFFDy', v: 9 }))
  await s.close()
  s = await open(d) // filter built by scanning
  await unit(s, () => s.upsert('named', { name: 'x\uD800y', v: 1 }, (r) => ({ v: r.v + 1 })))
  expect((await s.find('named', { name: 'x\uFFFDy' }))?.v).toBe(10)
  await s.close()
})

test('NUL characters in text and json are rejected with the column name', async () => {
  const s = await open(db())
  s.begin(1, 1_000_000n)
  await expect(s.insert('named', { name: 'a\0b', v: 1 })).rejects.toThrow('named.name contains a NUL character')
  await expect(s.find('named', { name: 'a\0b' })).rejects.toThrow('named.name contains a NUL character')
  await expect(s.insert('doc', { id: 1, label: 'x', body: { n: ['ok', { 'k\0': 1 }] } })).rejects.toThrow('doc.body contains a NUL character')
  await expect(s.insert('doc', { id: 2, label: 'x', body: { n: { s: '\0' } } })).rejects.toThrow('doc.body contains a NUL character')
  await s.insert('doc', { id: 3, label: 'no nul here', body: { n: ['\\0', 1] } })
  await s.commit()
  expect((await s.find('doc', { id: 3 }))?.body).toEqual({ n: ['\\0', 1] })
  await s.close()
})

test('bulk writes keep text with array-literal syntax and big numbers intact', async () => {
  const d = db()
  const s = await open(d)
  const names = ['a,b', '{c}', 'say "hi"', 'back\\slash', 'NULL', '', ' padded ', 'x\ny', 'ünï']
  const big = 2n ** 255n + 12_345n
  await unit(s, async () => {
    for (const [i, name] of names.entries()) await s.insert('named', { name, v: i })
    await s.insert('acct', { id: hex(1), v: big })
    await s.insert('acct', { id: hex(2), v: -big })
  })
  await s.close()
  const r = await open(d) // fresh cache: reads come from the database
  for (const [i, name] of names.entries()) expect((await r.find('named', { name }))?.v).toBe(i)
  expect((await r.find('acct', { id: hex(1) }))?.v).toBe(big)
  expect((await r.find('acct', { id: hex(2) }))?.v).toBe(-big)
  await r.close()
})

test('pgArrayLiteral quotes every element and escapes quotes and backslashes', async () => {
  const { pgArrayLiteral, legacyPgParam } = await import('../src/dialects.ts')
  expect(pgArrayLiteral([])).toBe('{}')
  expect(pgArrayLiteral([1, 2n, true, null, undefined])).toBe('{"1","2","true",NULL,NULL}')
  expect(pgArrayLiteral(['a,b', '{c}', 'q"q', 'b\\s', 'NULL', ''])).toBe('{"a,b","{c}","q\\"q","b\\\\s","NULL",""}')
  expect(() => pgArrayLiteral([[1, 2]])).toThrow()
  expect(() => pgArrayLiteral([{ a: 1 }])).toThrow()
  // Bigints stay bigints (int8) unless they don't fit
  expect(legacyPgParam(5n)).toBe(5n)
  expect(legacyPgParam(2n ** 63n - 1n)).toBe(2n ** 63n - 1n)
  expect(legacyPgParam(2n ** 63n)).toBe('9223372036854775808')
  expect(legacyPgParam(-(2n ** 255n))).toBe((-(2n ** 255n)).toString())
  expect(legacyPgParam('x')).toBe('x')
})

describe.skipIf(!PG)('postgres pool', () => {
  test('recycles connections (idleTimeout, maxLifetime) and keeps serving queries', async () => {
    const { Kysely, sql: ksql } = await import('kysely')
    const { BunPostgresDialect } = await import('../src/dialects.ts')
    const db = new Kysely<any>({ dialect: new BunPostgresDialect(PG!, { max: 2, idleTimeout: 1, maxLifetime: 2 }) })
    const pid = async () => (await ksql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(db)).rows[0]!.pid
    const first = await pid()
    // A transaction that outlives maxLifetime still commits on its connection.
    const txPid = await db.transaction().execute(async (t) => {
      const a = (await ksql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(t)).rows[0]!.pid
      await Bun.sleep(2500)
      expect((await ksql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(t)).rows[0]!.pid).toBe(a)
      return a
    })
    await Bun.sleep(1500)
    expect(await pid()).not.toBe(first)
    // Both earlier backends are gone server-side (retired by maxLifetime / idleTimeout), checked from a separate client.
    const probe = new SQL(PG!)
    const alive = await probe`SELECT pid FROM pg_stat_activity WHERE pid IN (${first}, ${txPid})`
    expect(alive.length).toBe(0)
    await probe.close()
    await db.destroy()
  }, 15_000)
})

test('secondary indexes exist only once an instance goes live', async () => {
  const sch = { item: table({ id: t.int().primaryKey(), owner: t.hex() }, { indexes: [['owner']] }) }
  const d = db()
  const opts = { buildHash: 'b1', pgSchema: d.pgSchema, log: () => {} }
  const secondary = async (s: Store<typeof sch>) => {
    const phys = s.phys('item')
    const { sql } = await import('kysely')
    const rows = PG
      ? (await sql<{ n: string }>`SELECT indexname AS n FROM pg_indexes WHERE schemaname = ${d.pgSchema} AND tablename = ${phys} AND indexname NOT LIKE '%_pk'`.execute(s.k)).rows
      : (await sql<{ n: string }>`SELECT name AS n FROM sqlite_master WHERE type = 'index' AND tbl_name = ${phys} AND sql IS NOT NULL`.execute(s.k)).rows
    return rows.length
  }
  let s = await Store.open(d.database, sch, opts)
  expect(await secondary(s)).toBe(0) // backfilling: no index to maintain
  await s.ensureIndexes()
  expect(await secondary(s)).toBe(1)
  expect(await s.publish()).toBe(true)
  await s.close()
  s = await Store.open(d.database, sch, opts) // the live instance keeps them on restart
  expect(await secondary(s)).toBe(1)
  await s.close()
})

test.skipIf(!PG)('a live instance replaces an older plain btree even when its hash index is shared', async () => {
  const sch = { token: table({ id: t.int().primaryKey(), chainId: t.int().notNull(), name: t.text() }, { indexes: [['chainId', 'name'], ['name']] }) }
  const d = db()
  const opts = { buildHash: 'b1', pgSchema: d.pgSchema, log: () => {} }
  let s = await Store.open(d.database, sch, opts)
  await s.ensureIndexes()
  expect(await s.publish()).toBe(true)
  const phys = s.phys('token')
  await s.close()
  const pg = new SQL(PG!)
  await pg.unsafe(`CREATE INDEX "${phys}_name" ON "${d.pgSchema}"."${phys}" ("name")`) // as an older version made it
  s = await Store.open(d.database, sch, opts) // live: indexes are reconciled after open
  await s.reconciled
  await s.close()
  const names = (await pg.unsafe(`SELECT indexname FROM pg_indexes WHERE schemaname = '${d.pgSchema}' AND tablename = '${phys}'`)).map((r: any) => r.indexname)
  await pg.close()
  expect(names).not.toContain(`${phys}_name`)
  expect(names).toContain(`${phys}_name_hash`)
})

test.skipIf(!PG)('a short column gets a btree, replacing its hash index on a live instance', async () => {
  const d = db()
  const opts = { buildHash: 'b1', pgSchema: d.pgSchema, log: () => {} }
  const defs = async (s: Store<any>) => {
    const pg = new SQL(PG!)
    const rows = await pg.unsafe(`SELECT indexname AS n, indexdef AS d FROM pg_indexes WHERE schemaname = '${d.pgSchema}' AND tablename = '${s.phys('name')}' AND indexname NOT LIKE '%_pk'`)
    await pg.close()
    return rows.map((r: any) => `${r.n} ${r.d.includes('USING hash') ? 'hash' : 'btree'}`).sort()
  }
  const before = { name: table({ id: t.hex().primaryKey(), owner: t.hex(), label: t.text() }, { indexes: [['owner'], ['label']] }) }
  let s: Store<any> = await Store.open(d.database, before, opts)
  await s.ensureIndexes()
  expect(await s.publish()).toBe(true)
  const phys = s.phys('name')
  expect(await defs(s)).toEqual([`${phys}_label_hash hash`, `${phys}_owner_hash hash`])
  await s.close()
  const after = { name: table({ id: t.hex().primaryKey(), owner: t.hex().short(), label: t.text() }, { indexes: [['owner'], ['label']] }) }
  s = await Store.open(d.database, after, opts) // the live instance reconciles its indexes after open
  await s.reconciled
  expect(await defs(s)).toEqual([`${phys}_label_hash hash`, `${phys}_owner btree`])
  await s.close()
})

test('short() is only for text and hex columns', () => {
  expect(t.hex().short().notNull().isShort).toBe(true)
  expect(table({ id: t.hex().short().primaryKey() }).columns.id.isShort).toBe(true)
  expect(() => t.int().short()).toThrow('short() is for text and hex columns')
})

test('indexed text, hex and json columns accept values too big for a Postgres btree', async () => {
  const tokens = {
    token: table(
      { id: t.int().primaryKey(), chainId: t.int().notNull(), name: t.text(), data: t.hex(), meta: t.json<{ s: string }>() },
      { indexes: [['name'], ['chainId', 'name'], ['chainId', 'data'], ['meta']] },
    ),
  }
  const d = db()
  const opts = { buildHash: 'b1', pgSchema: d.pgSchema, maxCacheRows: 0, keyFilterAfterMisses: 0, log: () => {} }
  if (PG) {
    // A table from an older version, with a plain btree index: an instance that isn't live drops it.
    const s0 = await Store.open(d.database, tokens, opts)
    await s0.close()
    const sql = new SQL(PG)
    await sql.unsafe(`CREATE INDEX "token_old_name" ON "${d.pgSchema}"."${s0.phys('token')}" ("name")`)
    await sql.close()
  }
  const s = await Store.open(d.database, tokens, opts)
  const long = 'x'.repeat(8000)
  const data = `0x${'ab'.repeat(5000)}` as const
  await unit(s as any, async () => {
    await s.insert('token', { id: 1, chainId: 1, name: long, data, meta: { s: long } })
  })
  expect((await s.find('token', { id: 1 }))?.name).toBe(long)
  await s.ensureIndexes() // as before going live
  await s.close()
  if (PG) {
    const sql = new SQL(PG)
    const idx = await sql.unsafe(`SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = '${d.pgSchema}' AND tablename LIKE 'token%' ORDER BY indexname`)
    await sql.close()
    const defs: string[] = idx.map((r: any) => r.indexdef as string)
    // No btree covers an unbounded column; each one has a single hash index.
    for (const c of ['name', 'data', 'meta']) {
      expect(defs.filter((x) => x.includes(`"${c}"`) || x.includes(`(${c})`)).every((x) => x.includes('USING hash'))).toBe(true)
      expect(defs.filter((x) => x.includes('USING hash') && (x.includes(`"${c}"`) || x.includes(`(${c})`))).length).toBe(1)
    }
    // The mixed indexes share one btree over their bounded column.
    expect(defs.filter((x) => x.endsWith('USING btree ("chainId")')).length).toBe(1)
  }
})

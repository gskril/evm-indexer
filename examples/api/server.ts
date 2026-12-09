/**
 * A read-only HTTP API over the zksync-governance indexer, run as its own service.
 *
 * The indexer (examples/zksync-governance/index.ts) is the only writer. This process only reads
 * the views, so any number of copies can run behind a load balancer. It imports the schema and
 * nothing else from the indexer: no handlers, ABIs or RPC config.
 *
 *   DATABASE_URL=postgres://… bun examples/api/server.ts
 *
 * Env: DATABASE_URL (required: the indexer's database), DATABASE_SCHEMA (if the indexer sets one),
 * PORT (default 3000), PG_POOL_MAX (default 10, per instance), MAX_STALE_MS (default 120000),
 * LEASE_MS (the indexer's `leaseMs`, default 30000).
 *
 * From Node, swap `createReader` for `new Kysely({ dialect: new PostgresDialect({ pool }), plugins: [new IndexerPlugin(schema)] })`
 * (both from `@gregskril/evm-indexer/schema` and `kysely`); `readSnapshot` and `readSyncStatus` work the same.
 */
import { sql } from 'kysely'

import { createReader, jsonReplacer, readSnapshot, readSyncStatus, type SyncStatus } from '../../src/index.ts'
import { schema } from '../zksync-governance/schema.ts'

const env = process.env
if (!env.DATABASE_URL) throw new Error('DATABASE_URL is required (the indexer\'s database)')
const db = createReader(schema, { database: env.DATABASE_URL, databaseSchema: env.DATABASE_SCHEMA, max: Number(env.PG_POOL_MAX ?? 10) })
const maxStaleMs = Number(env.MAX_STALE_MS ?? 120_000)
const leaseMs = Number(env.LEASE_MS ?? 30_000)

function json(body: unknown, init: ResponseInit & { sync?: SyncStatus } = {}) {
  const headers = new Headers(init.headers)
  headers.set('content-type', 'application/json')
  // This indexer has one chain. With several, report each (e.g. `x-indexed-block-<chainId>`).
  const chain = init.sync?.chains[0]
  if (chain) {
    // Clients (and caches/CDNs) can see how fresh the response is without parsing it.
    headers.set('x-indexed-block', String(chain.block))
    if (chain.updatedAt !== null) headers.set('x-indexed-at', new Date(chain.updatedAt).toISOString())
  }
  // bigint columns (uint256) are serialized as decimal strings.
  return new Response(JSON.stringify(body, jsonReplacer), { ...init, headers })
}

const int = (v: string | null, def: number, min: number, max: number) => {
  const n = Math.floor(Number(v ?? def))
  return Number.isFinite(n) ? Math.min(Math.max(n, min), max) : def
}
const page = (u: URL) => ({ limit: int(u.searchParams.get('limit'), 20, 1, 100), offset: int(u.searchParams.get('offset'), 0, 0, 100_000) })
const routes: [RegExp, (m: RegExpMatchArray, u: URL) => Promise<Response>][] = [
  // Liveness of this process and its database connection only. Deliberately does NOT depend on the
  // indexer (not even on its views existing, which takes until the first backfill is done): if the
  // indexer stalls, the API keeps serving the last indexed state instead of every instance being
  // pulled from the load balancer at once.
  [/^\/health$/, async () => {
    await sql`SELECT 1`.execute(db)
    return json({ ok: true })
  }],

  // Freshness of the data, for dashboards, alerts and clients that want to show "as of block N".
  [/^\/sync$/, async () => {
    const sync = await readSyncStatus(db, { leaseMs })
    const chain = sync.chains[0]
    const staleMs = chain?.updatedAt != null ? Date.now() - chain.updatedAt : null
    const stale = !sync.writerAlive || staleMs === null || staleMs > maxStaleMs
    // 503 when stale, so this can be the target of an uptime alert (but not the load balancer's check).
    return json({ ...sync, staleMs, stale }, { status: stale ? 503 : 200, sync })
  }],

  [/^\/proposals$/, async (_, u) => {
    const { limit, offset } = page(u)
    const { data, sync } = await readSnapshot(db, ['proposal'], (trx) =>
      trx.selectFrom('proposal')
        .select(['id', 'title', 'proposer', 'createdAtTimestamp', 'startTimestamp', 'endTimestamp', 'forVotes', 'againstVotes', 'abstainVotes', 'queuedAtTimestamp', 'executedAtTimestamp', 'canceledAtTimestamp'])
        .orderBy('createdAtTimestamp', 'desc').limit(limit).offset(offset).execute(),
    )
    return json({ proposals: data }, { sync })
  }],

  [/^\/proposals\/(\d+)$/, async (m, u) => {
    const id = BigInt(m[1]!)
    const { limit, offset } = page(u)
    const { data, sync } = await readSnapshot(db, ['proposal', 'voteCastEvent'], async (trx) => {
      const proposal = await trx.selectFrom('proposal').selectAll().where('id', '=', id).executeTakeFirst()
      const votes = proposal
        ? await trx.selectFrom('voteCastEvent').select(['voter', 'support', 'weight', 'reason', 'timestamp', 'transaction'])
            .where('proposalId', '=', id).orderBy('weight', 'desc').limit(limit).offset(offset).execute()
        : []
      return { proposal, votes }
    })
    if (!data.proposal) return json({ error: 'not found' }, { status: 404, sync })
    return json(data, { sync })
  }],

  [/^\/delegates$/, async (_, u) => {
    const { limit, offset } = page(u)
    const { data, sync } = await readSnapshot(db, ['account'], (trx) =>
      trx.selectFrom('account').select(['address', 'votes']).where('votes', '>', 0n).orderBy('votes', 'desc').limit(limit).offset(offset).execute(),
    )
    return json({ delegates: data }, { sync })
  }],
]

const server = Bun.serve({
  port: Number(env.PORT ?? 3000),
  async fetch(req) {
    const u = new URL(req.url)
    if (req.method !== 'GET') return json({ error: 'method not allowed' }, { status: 405 })
    for (const [re, handler] of routes) {
      const m = u.pathname.match(re)
      if (!m) continue
      try {
        return await handler(m, u)
      } catch (e) {
        // The indexer hasn't published views yet: undefined_table, or invalid_schema_name before it
        // created its `databaseSchema` (Bun.SQL puts the SQLSTATE in `errno`).
        if (['42P01', '3F000'].includes((e as { errno?: string }).errno!)) return json({ error: 'not indexed yet' }, { status: 503 })
        console.error(`${u.pathname}: ${(e as Error).message}`)
        return json({ error: 'internal error' }, { status: 500 })
      }
    }
    return json({ error: 'not found' }, { status: 404 })
  },
})
console.log(`api on :${server.port}`)

process.on('SIGTERM', async () => {
  await server.stop() // finish in-flight requests
  await db.destroy()
  process.exit(0)
})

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
 * PORT (default 3000), PG_POOL_MAX (default 10, per instance), MAX_STALE_MS (default 120000).
 *
 * From Node, swap `createReader` for `new Kysely({ dialect: new PostgresDialect({ pool }), plugins: [new IndexerPlugin(schema)] })`
 * (both from `@gregskril/evm-indexer/schema` and `kysely`); `readSyncStatus` works the same.
 */
import { createReader, jsonReplacer, readSyncStatus, type SyncStatus } from '../../src/index.ts'
import { schema } from '../zksync-governance/schema.ts'

const env = process.env
if (!env.DATABASE_URL) throw new Error('DATABASE_URL is required (the indexer\'s database)')
const db = createReader(schema, { database: env.DATABASE_URL, databaseSchema: env.DATABASE_SCHEMA, max: Number(env.PG_POOL_MAX ?? 10) })
const maxStaleMs = Number(env.MAX_STALE_MS ?? 120_000)

type Db = typeof db
type Trx = Parameters<Parameters<ReturnType<Db['transaction']>['execute']>[0]>[0]

/**
 * Run the queries of one request against a single read-only snapshot, together with the sync
 * status, so the reported block is exactly the block the rows reflect (also across a view swap
 * during a deploy). Costs one transaction and three small primary-key reads per request.
 */
async function snapshot<T>(fn: (trx: Trx) => Promise<T>): Promise<{ data: T; sync: SyncStatus }> {
  return db.transaction().setIsolationLevel('repeatable read').setAccessMode('read only').execute(async (trx) => {
    const sync = await readSyncStatus(trx)
    return { data: await fn(trx), sync }
  })
}

function json(body: unknown, init: ResponseInit & { sync?: SyncStatus } = {}) {
  const headers = new Headers(init.headers)
  headers.set('content-type', 'application/json')
  const chain = init.sync?.chains[0]
  if (chain) {
    // Clients (and caches/CDNs) can see how fresh the response is without parsing it.
    headers.set('x-indexed-block', String(chain.block))
    if (chain.updatedAt !== null) headers.set('x-indexed-at', new Date(chain.updatedAt).toISOString())
  }
  // bigint columns (uint256) are serialized as decimal strings.
  return new Response(JSON.stringify(body, jsonReplacer), { ...init, headers })
}

const page = (u: URL) => ({ limit: Math.min(Math.max(Number(u.searchParams.get('limit') ?? 20) || 20, 1), 100), offset: Math.max(Number(u.searchParams.get('offset') ?? 0) || 0, 0) })
const routes: [RegExp, (m: RegExpMatchArray, u: URL) => Promise<Response>][] = [
  // Liveness of this process and its database connection. Deliberately does NOT depend on the
  // indexer: if the indexer stalls, the API keeps serving the last indexed state instead of
  // every instance being pulled from the load balancer at once.
  [/^\/health$/, async () => {
    await db.selectFrom('proposal').select('id').limit(1).execute()
    return json({ ok: true })
  }],

  // Freshness of the data, for dashboards, alerts and clients that want to show "as of block N".
  [/^\/sync$/, async () => {
    const sync = await readSyncStatus(db)
    const chain = sync.chains[0]
    const staleMs = chain?.updatedAt != null ? Date.now() - chain.updatedAt : null
    const stale = !sync.writerAlive || staleMs === null || staleMs > maxStaleMs
    // 503 when stale, so this can be the target of an uptime alert (but not the load balancer's check).
    return json({ ...sync, staleMs, stale }, { status: stale ? 503 : 200, sync })
  }],

  [/^\/proposals$/, async (_, u) => {
    const { limit, offset } = page(u)
    const { data, sync } = await snapshot((trx) =>
      trx.selectFrom('proposal')
        .select(['id', 'title', 'proposer', 'createdAtTimestamp', 'startTimestamp', 'endTimestamp', 'forVotes', 'againstVotes', 'abstainVotes', 'queuedAtTimestamp', 'executedAtTimestamp', 'canceledAtTimestamp'])
        .orderBy('createdAtTimestamp', 'desc').limit(limit).offset(offset).execute(),
    )
    return json({ proposals: data }, { sync })
  }],

  [/^\/proposals\/(\d+)$/, async (m, u) => {
    const id = BigInt(m[1]!)
    const { limit, offset } = page(u)
    const { data, sync } = await snapshot(async (trx) => {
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
    const { data, sync } = await snapshot((trx) =>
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

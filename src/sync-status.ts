/**
 * How fresh the data behind the views is, read from the database alone. For an API process
 * that doesn't run the indexer and can't reach its `/status` endpoint.
 *
 * No Bun or driver imports: works with any Kysely (Bun via `createReader`, Node via `pg`, ...).
 */
import { type Kysely, PostgresAdapter, sql, type Transaction } from 'kysely'

export type ChainSyncStatus = {
  chainId: number
  /** The chain's name in the indexer config. Null until the indexer has committed a block for it. */
  name: string | null
  /** Last block whose writes are visible through the views. */
  block: bigint
  /** Chain head the indexer had seen when it committed `block`. Null before it first saw a head. */
  head: bigint | null
  /** `head - block` (0 when at the head). Null when `head` is unknown. */
  lagBlocks: number | null
  /** When `block` was committed (ms since epoch). Null until the indexer has committed a block. */
  updatedAt: number | null
}

export type SyncStatus = {
  /** Instance (table set) the views point at. Null before any indexer has published views. */
  liveBuild: string | null
  /** Last heartbeat of the process that writes the live tables (ms since epoch). Null if none. */
  heartbeatAt: number | null
  /**
   * Whether a process is still writing the live tables: its heartbeat is newer than `leaseMs`.
   * False after the indexer exits or crashes, and briefly during a deploy between the old
   * process stopping and the new one taking the views. The data stays readable either way.
   */
  writerAlive: boolean
  chains: ChainSyncStatus[]
}

type Any = Kysely<any> | Transaction<any>

/**
 * Per-chain progress of the build the views point at, read from the indexer's bookkeeping tables.
 *
 * Pass the same `db` you query the views with (with `withSchema(...)` applied on Postgres if the
 * indexer uses a `databaseSchema`; `createReader` does that already). Returns an empty status
 * (`liveBuild: null`) when no indexer has run against the database yet; inside a Postgres
 * transaction that case throws instead, since the failed query aborts the transaction.
 *
 * To know the block a set of rows was read at, use `readSnapshot`, not this inside your own
 * transaction: on Postgres a view swap can land between the two reads (see `readSnapshot`).
 *
 * @param opts.leaseMs the indexer's `leaseMs` (default 30s), used for `writerAlive`
 */
export async function readSyncStatus(db: Any, opts: { leaseMs?: number; now?: number } = {}): Promise<SyncStatus> {
  const q = db as Kysely<any>
  const none: SyncStatus = { liveBuild: null, heartbeatAt: null, writerAlive: false, chains: [] }
  let liveBuild: string | null
  try {
    liveBuild = (await q.selectFrom('_meta').select('value').where('key', '=', 'live_build').executeTakeFirst())?.value ?? null
  } catch (e) {
    // No indexer has run against this database (or schema) yet. A Postgres transaction is aborted
    // by the failed query, so there the caller has to see the error, not an empty status.
    if (isMissingTable(e) && !(q.isTransaction && isPostgres(q))) return none
    throw e
  }
  if (liveBuild === null) return none

  const build = await q.selectFrom('_builds').select('heartbeat_at').where('id', '=', liveBuild).executeTakeFirst()
  // Released leases are written as 0.
  const heartbeatAt = build && Number(build.heartbeat_at) > 0 ? Number(build.heartbeat_at) : null
  const now = opts.now ?? Date.now()
  const writerAlive = heartbeatAt !== null && now - heartbeatAt <= (opts.leaseMs ?? 30_000)

  // Keys are `cursor:<instance>:<chainId>` and `sync:<instance>:<chainId>`. Instance ids are [a-z0-9]+,
  // so they can't contain LIKE wildcards or ':'.
  const rows: { key: string; value: string }[] = await q
    .selectFrom('_meta')
    .select(['key', 'value'])
    .where((eb: any) => eb.or([eb('key', 'like', `cursor:${liveBuild}:%`), eb('key', 'like', `sync:${liveBuild}:%`)]))
    .execute()
  const byChain = new Map<number, { cursor?: string; sync?: { name?: string; head?: string | null; at?: number } }>()
  for (const r of rows) {
    const [kind, , id] = r.key.split(':')
    const chainId = Number(id)
    const e = byChain.get(chainId) ?? byChain.set(chainId, {}).get(chainId)!
    if (kind === 'cursor') e.cursor = r.value
    else e.sync = JSON.parse(r.value)
  }
  const chains: ChainSyncStatus[] = []
  for (const [chainId, e] of byChain) {
    if (e.cursor === undefined) continue
    const block = BigInt(e.cursor)
    const head = e.sync?.head != null ? BigInt(e.sync.head) : null
    chains.push({
      chainId,
      name: e.sync?.name ?? null,
      block,
      head,
      lagBlocks: head === null ? null : Number(head > block ? head - block : 0n),
      updatedAt: e.sync?.at ?? null,
    })
  }
  chains.sort((a, b) => a.chainId - b.chainId)
  return { liveBuild, heartbeatAt, writerAlive, chains }
}

/**
 * Run `fn` against one consistent read-only snapshot, together with the sync status that snapshot
 * reflects: `sync.chains[i].block` is exactly the block the rows `fn` reads are at.
 *
 *   const { sync, data } = await readSnapshot(db, ['delegate'], (trx) =>
 *     trx.selectFrom('delegate').selectAll().orderBy('votes', 'desc').limit(10).execute())
 *
 * `tables` lists the views `fn` reads. On Postgres they are locked (ACCESS SHARE) before the
 * snapshot is taken. Without that, a view swap committing mid-transaction would be visible: Postgres
 * resolves a view's definition from the latest catalog, not the transaction's snapshot, so `fn`
 * could read the new build's tables while the status still describes the old one. The lock only
 * conflicts with the swap itself (DROP VIEW), which waits for the transaction and then retries;
 * keep `fn` short. On SQLite the schema is part of the snapshot and `tables` is not needed.
 *
 * Throws if the views don't exist yet (no indexer has gone live on this database).
 */
export async function readSnapshot<DB, T>(
  db: Kysely<DB>,
  tables: readonly (keyof DB & string)[],
  fn: (trx: Transaction<DB>, sync: SyncStatus) => Promise<T>,
  opts: { leaseMs?: number } = {},
): Promise<{ sync: SyncStatus; data: T }> {
  const pg = isPostgres(db)
  for (let attempt = 0; ; attempt++) {
    try {
      return await db.transaction().setIsolationLevel('repeatable read').setAccessMode('read only').execute(async (trx) => {
        // LOCK is not a snapshot-taking statement, so the snapshot starts after the locks are held.
        if (pg && tables.length) await sql`LOCK TABLE ${sql.raw(tables.map((t) => qualified(trx, t)).join(', '))} IN ACCESS SHARE MODE`.execute(trx)
        const sync = await readSyncStatus(trx, opts)
        return { sync, data: await fn(trx, sync) }
      })
    } catch (e) {
      // Locking several views can deadlock with a swap that drops them in another order; Postgres
      // breaks the deadlock by failing one side. Ours is safe to retry.
      if (attempt < 2 && isDeadlock(e)) continue
      throw e
    }
  }
}

/**
 * A view's name as the query builder would write it: quoted, and schema-qualified by `withSchema`
 * (which doesn't apply to identifiers inside raw `sql`).
 */
function qualified(db: Any, table: string) {
  const compiled = (db as Kysely<any>).selectFrom(table).selectAll().compile().sql
  const m = /^select \* from (.+)$/.exec(compiled)
  if (!m) throw new Error(`readSnapshot: unexpected SQL for table ${table}: ${compiled}`)
  return m[1]!
}

function isPostgres(db: Any) {
  const a = db.getExecutor().adapter
  // By name as well, in case the app's Kysely is a different copy from this package's.
  return a instanceof PostgresAdapter || a.constructor?.name === 'PostgresAdapter'
}

/** Whether `e` carries this SQLSTATE: Bun.SQL puts it in `errno` (and its own code in `code`), `pg` in `code`. */
const hasSqlState = (e: unknown, state: string) => {
  const err = e as { code?: unknown; errno?: unknown }
  return err?.code === state || err?.errno === state
}
const isDeadlock = (e: unknown) => hasSqlState(e, '40P01')

const isMissingTable = (e: unknown) => {
  // Postgres undefined_table, or SQLite's message.
  return hasSqlState(e, '42P01') || /no such table: _meta\b/.test(String((e as { message?: unknown })?.message))
}

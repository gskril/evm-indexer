/**
 * How fresh the data behind the views is, read from the database alone. For an API process
 * that doesn't run the indexer and can't reach its `/status` endpoint.
 *
 * No Bun or driver imports: works with any Kysely (Bun via `createReader`, Node via `pg`, ...).
 */
import type { Kysely, Transaction } from 'kysely'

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
 * indexer uses a `databaseSchema`; `createReader` does that already). To get the block your rows
 * were read at, run this and your queries in one transaction:
 *
 *   await db.transaction().setIsolationLevel('repeatable read').setAccessMode('read only').execute(async (trx) => {
 *     const sync = await readSyncStatus(trx)
 *     const rows = await trx.selectFrom('delegate').selectAll().execute()
 *   })
 *
 * Postgres needs `repeatable read` for that (each statement gets its own snapshot otherwise).
 * On SQLite (WAL), any transaction reads from one snapshot; `read only` keeps the reader from
 * taking the write lock with `createReader`'s dialect.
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
    // No indexer has run against this database (or schema) yet.
    if (isMissingTable(e)) return none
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

const isMissingTable = (e: unknown) => {
  const err = e as { code?: unknown; errno?: unknown; message?: unknown }
  // Postgres undefined_table (Bun.SQL puts the SQLSTATE in `errno`, `pg` in `code`), or SQLite's message.
  return err?.code === '42P01' || err?.errno === '42P01' || /no such table: _meta\b/.test(String(err?.message))
}

/**
 * Store on Kysely, over SQLite (bun:sqlite) or Postgres (Bun.SQL). The engine and
 * handlers only see this class; the backend is chosen from the `database` string
 * (a postgres:// URL, or a SQLite file path).
 *
 * Writes:
 * - Handler writes go to an in-memory unit of work and are flushed, together with
 *   the raw-log cache, block hashes, coverage and the sync cursor, in ONE batched
 *   transaction per chunk. A crash never leaves derived state ahead of or behind
 *   the cursor.
 * - Rows read or written stay in an in-memory cache. While a table's cache is
 *   complete (it started empty and nothing has been evicted), a miss means "no
 *   such row" and costs no query, which keeps backfill and rebuilds fast. After
 *   that, a per-table Bloom filter of primary keys rules out most lookups of rows
 *   that don't exist (e.g. a new account), so only possible hits query the database.
 * - Writes in blocks above the chain's finalized block record the previous row in
 *   `_undo`, so a reorg can be reverted exactly.
 *
 * Deployments (several processes may share one database, e.g. during a
 * zero-downtime deploy):
 * - Each instance owns its tables, `<table>__<instance>`, plus its own undo log,
 *   block hashes, factory children and pending (unfinalized) logs. An instance id
 *   is the build hash, with a suffix if another live process already holds that
 *   build's tables (lease + heartbeat in `_builds`).
 * - Readers query plain views, `<table>`, which point at the live instance. Views
 *   are swapped atomically when a new instance reaches the head of every chain;
 *   the most recently started instance wins.
 * - `_logs`, `_coverage` and `_rpc_cache` are shared caches. `_logs` and
 *   `_coverage` only ever hold finalized data, so a reorg seen by one process never
 *   changes what another reads; unfinalized logs live in `_pending_logs` until
 *   they are finalized.
 *
 * Every per-chain table carries `chain_id`.
 */
import { type ColumnType, CompiledQuery, type Generated, Kysely, type RawBuilder, type Transaction, sql } from 'kysely'

import { BunPostgresDialect, BunSqliteDialect, isPostgresUrl, type PgPoolOptions } from './dialects.ts'
import { KeyFilter } from './keyfilter.ts'
import {
  type ColumnKind,
  type Database,
  IndexerPlugin,
  type Insert,
  type Key,
  type Patch,
  type Row,
  type Schema,
  decodeValue,
  encodeSqliteBigint,
  jsonReplacer,
} from './schema.ts'

/** What handlers get as `db`. */
export type Db<S extends Schema> = Pick<Store<S>, 'find' | 'insert' | 'upsert' | 'update' | 'delete'>

export type LogRow = { block: bigint; logIndex: number; blockHash: string; ts: bigint; txHash: string; address: string; topics: string[]; data: string }
export type CoverageFilter = { key: string; from: bigint; to: bigint }

export type StoreOptions = {
  /** Build hash (schema + config + handler code). */
  buildHash: string
  /** Postgres schema for all tables and views. Default `public`. */
  pgSchema?: string
  /** An instance whose heartbeat is older than this is considered gone. Default 30s. */
  leaseMs?: number
  /** Called once when the heartbeat finds that a newer process with the same build took over this instance. */
  onLeaseLost?: () => void
  /** Trim the row cache (least recently used rows first) after a flush when it holds more rows than this. Default 250k. */
  maxCacheRows?: number
  /**
   * Build a non-empty table's key filter only after this many lookups missed the row cache (default
   * 1000). Building scans every primary key, so a process resuming near the head, which looks up a
   * few keys a minute, never reads whole tables (and never fills the database's page cache with them).
   */
  keyFilterAfterMisses?: number
  /** Postgres pool settings (see PgPoolOptions). */
  pool?: PgPoolOptions
  log?: (msg: string) => void
}

// int8 columns come back as strings from Postgres.
type Num = ColumnType<number | string, number, number>
type LogTable = { chain_id: Num; block: Num; log_index: Num; block_hash: string; ts: Num; tx_hash: string; address: string; topics: string; data: string }
type Internal = {
  _meta: { key: string; value: string }
  _builds: { id: string; hash: string; owner: string; created_at: Num; started_at: Num; heartbeat_at: Num; tables: string }
  _undo: { seq: Generated<number>; build: string; chain_id: Num; block: Num; tbl: string; pk: string; prev: string | null }
  _blocks: { build: string; chain_id: Num; number: Num; hash: string }
  _logs: LogTable
  _pending_logs: LogTable & { build: string }
  _rpc_cache: { key: string; result: string }
  _children: { build: string; chain_id: Num; address: string; contract: string; block: Num }
  _coverage: { chain_id: Num; filter: string; from: Num; to: Num }
}

const FORMAT = '4'
const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/
const PG_TYPE: Record<ColumnKind, string> = { text: 'text', hex: 'text', bigint: 'numeric(78,0)', int: 'bigint', bool: 'boolean', json: 'jsonb' }
const PG_ARRAY: Record<ColumnKind, [string, string]> = { text: ['text[]', ''], hex: ['text[]', ''], bigint: ['numeric[]', ''], int: ['int8[]', ''], bool: ['boolean[]', ''], json: ['text[]', '::jsonb'] }
/** Column kinds whose values have no size bound, so can outgrow a Postgres btree entry. */
const UNBOUNDED = new Set<ColumnKind>(['text', 'hex', 'json'])
const LOG_COLS = ['chain_id', 'block', 'log_index', 'block_hash', 'ts', 'tx_hash', 'address', 'topics', 'data'] as const
const LOG_KINDS: ColumnKind[] = ['int', 'int', 'int', 'text', 'int', 'text', 'text', 'text', 'text']

type Dirty = { kind: 'insert' | 'upsert' | 'delete'; row: Record<string, unknown> }
type AnyRow = Record<string, unknown>
/**
 * A patch returned from a callback, with unknown columns rejected (TS doesn't excess-check
 * callback returns). Columns of the row are allowed, so `{ ...existing, votes }` works (primary-key
 * values are overwritten by the key). Computed keys (`{ [col]: v }`) widen to an index signature
 * and are left as is.
 */
type Exact<R, P> = string extends keyof R ? R : R & Record<Exclude<keyof R, keyof P>, never>
type Exec = Kysely<Internal> | Transaction<Internal>

export class Store<S extends Schema = Schema> {
  /** Internal-table query builder (schema-qualified on Postgres). */
  readonly k: Kysely<Internal>
  readonly dialect: 'sqlite' | 'postgres'
  readonly id: string
  private readonly buildHash: string
  /** Lease token: identifies this process as the holder of the instance's tables. */
  readonly owner = crypto.randomUUID()
  /** Set when another process has taken over this instance's tables; every write then fails. */
  leaseLost = false
  /** True when this process took the instance over from a running process with the same build. */
  tookOver = false
  /** Row lookups that went to the database (row cache and key filter missed), the time they took, and row cache evictions (full clears or trims). */
  readonly stats = { dbReads: 0, dbReadMs: 0, evictions: 0, rowWriteMs: 0, logWriteMs: 0 }
  /** Block currently being processed; undo entries are recorded when it is above the unit's finalized block. */
  currentBlock = 0n
  private base: Kysely<any>
  private pgSchema: string
  private unitChain?: { chainId: number; finalized: bigint }
  private cachedTo = new Map<number, bigint>()
  private _liveBuild?: string
  private closed = false
  /** The index a concurrent build is creating right now (cancelled by close()). */
  private building?: string
  /** Whether this instance's secondary indexes exist (see dropSecondaryIndexes). */
  private indexesBuilt = false
  /** Resolves once a live instance (Postgres) has reconciled its indexes with the schema after open. */
  reconciled: Promise<void> = Promise.resolve()
  private startedAt = Date.now()
  private heartbeat?: ReturnType<typeof setInterval>
  private pkCols: Record<string, string[]> = {}
  private kinds: Record<string, Record<string, ColumnKind>> = {}
  private leaseMs: number
  private maxCacheRows: number
  private log: (msg: string) => void
  private onLeaseLost?: () => void
  private _reader?: Kysely<Database<S>>
  // unit of work
  private cache = new Map<string, Map<string, AnyRow | null>>()
  private cacheRows = 0
  private complete = new Set<string>()
  /**
   * Per table, a Bloom filter over every primary key the table holds (built from the table, plus
   * every key written since). A lookup it rules out costs no query even after the cache was
   * evicted, which matters when each query is a network round trip. Missing = not built yet.
   */
  private keyFilters = new Map<string, KeyFilter>()
  private keyFilterBuilds = new Map<string, Promise<KeyFilter>>()
  /** Cache misses per table that went to the database while it had no key filter. */
  private keyFilterMisses = new Map<string, number>()
  private keyFilterAfterMisses: number
  /** Bumped when a table's filter is invalidated, so a build that was in flight is discarded. */
  private keyFilterGen = new Map<string, number>()
  /** Keys written while a table's filter is being built; merged in when it's installed. */
  private keyFilterPending = new Map<string, Set<string>>()
  private dirty = new Map<string, Map<string, Dirty>>()
  private undo: unknown[][] = []
  private undoSeen = new Set<string>()
  private logs: LogRow[] = []
  private pending: LogRow[] = []
  private ops: ((q: Transaction<Internal>) => Promise<void>)[] = []
  private metaWrites = new Map<string, string>()
  private hashWrites = new Map<bigint, string>()
  private pendingCachedTo?: bigint

  private constructor(base: Kysely<any>, dialect: 'sqlite' | 'postgres', readonly schema: S, id: string, opts: StoreOptions) {
    this.base = base
    this.dialect = dialect
    this.pgSchema = opts.pgSchema ?? 'public'
    this.k = (dialect === 'postgres' ? base.withSchema(this.pgSchema) : base) as Kysely<Internal>
    this.id = id
    this.buildHash = opts.buildHash
    this.leaseMs = opts.leaseMs ?? 30_000
    this.maxCacheRows = opts.maxCacheRows ?? 250_000
    this.keyFilterAfterMisses = opts.keyFilterAfterMisses ?? 1000
    this.log = opts.log ?? (() => {})
    this.onLeaseLost = opts.onLeaseLost
    for (const [name, def] of Object.entries(schema)) {
      this.pkCols[name] = def.primaryKey
      this.kinds[name] = Object.fromEntries(Object.entries(def.columns).map(([c, col]) => [c, col.kind]))
    }
  }

  /** Open the database, create shared tables, and claim an instance (table set) for this build. */
  static async open<S extends Schema>(database: string, schema: S, opts: StoreOptions): Promise<Store<S>> {
    if (!/^[a-z0-9]{1,16}$/.test(opts.buildHash)) throw new Error(`invalid build hash ${opts.buildHash}`)
    for (const [name, def] of Object.entries(schema)) {
      if (!/^[A-Za-z][A-Za-z0-9_]*$/.test(name) || name.includes('__')) throw new Error(`invalid table name ${name}`)
      // Physical names are `<table>__<instance>` (+ `_pk`) and must stay under Postgres's 63-byte limit.
      if (name.length > 40) throw new Error(`table name ${name} is longer than 40 characters`)
      for (const c of Object.keys(def.columns)) if (!IDENT.test(c)) throw new Error(`invalid column name ${name}.${c}`)
    }
    const pgSchema = opts.pgSchema ?? 'public'
    if (!IDENT.test(pgSchema)) throw new Error(`invalid schema name ${pgSchema}`)
    const pg = isPostgresUrl(database)
    const base = new Kysely<any>({ dialect: pg ? new BunPostgresDialect(database, opts.pool) : new BunSqliteDialect(database) })
    const leaseMs = opts.leaseMs ?? 30_000
    const now = Date.now()
    let store!: Store<S>
    try {
      await base.transaction().execute(async (raw) => {
        if (pg) {
          await sql`SELECT pg_advisory_xact_lock(${lockKey(pgSchema)}::bigint)`.execute(raw)
          await sql`CREATE SCHEMA IF NOT EXISTS ${sql.id(pgSchema)}`.execute(raw)
        }
        const q = (pg ? raw.withSchema(pgSchema) : raw) as unknown as Transaction<Internal>
        await createShared(q, pg)
        const fmt = (await q.selectFrom('_meta').select('value').where('key', '=', 'format').executeTakeFirst())?.value
        if (fmt === undefined) {
          if (await q.selectFrom('_meta').select('key').limit(1).executeTakeFirst()) throw new Error('database was created by an older version of this library; use a new database')
          await q.insertInto('_meta').values({ key: 'format', value: FORMAT }).execute()
        } else if (fmt !== FORMAT) throw new Error(`unsupported database format ${fmt} (expected ${FORMAT}); use a new database`)

        // Claim an instance: reuse this build's tables (restart / rollback). If a process with the same
        // build still holds them (an overlapping deploy), take them over: the newer process wins, and the
        // older one's next write fails the lease check, so it stops instead of replaying into new tables.
        const rows = await q.selectFrom('_builds').select(['id', 'heartbeat_at']).where('hash', '=', opts.buildHash).execute()
        const free = rows.filter((r) => now - Number(r.heartbeat_at) > leaseMs)
        let id = opts.buildHash
        let held = false
        if (rows.length > 0) {
          // The most advanced one (sum of chain cursors as a rough measure), held or not: a stale
          // instance far behind a running one would mean replaying what the running one already has.
          // On a tie, prefer a free one so nothing is taken over needlessly.
          const score = async (bid: string) => (await q.selectFrom('_meta').select('value').where('key', 'like', `cursor:${bid}:%`).execute()).reduce((a, r) => a + BigInt(r.value), 0n)
          const ranked = await Promise.all(rows.map(async (r) => ({ id: r.id, held: !free.includes(r), score: await score(r.id) })))
          ranked.sort((a, b) => (a.score !== b.score ? (b.score > a.score ? 1 : -1) : Number(a.held) - Number(b.held)))
          ;({ id, held } = ranked[0]!)
        }
        store = new Store(base, pg ? 'postgres' : 'sqlite', schema, id, opts)
        store.startedAt = now
        store.tookOver = held
        const tables = JSON.stringify(Object.keys(schema))
        await q
          .insertInto('_builds')
          .values({ id, hash: opts.buildHash, owner: store.owner, created_at: now, started_at: now, heartbeat_at: now, tables })
          .onConflict((oc) => oc.column('id').doUpdateSet({ owner: store.owner, started_at: now, heartbeat_at: now, tables }))
          .execute()
        await store.createTables(raw)
        const live = (await q.selectFrom('_meta').select('value').where('key', '=', 'live_build').executeTakeFirst())?.value
        // A live instance keeps (or gets) its indexes; any other drops them until it goes live. On
        // Postgres a live instance reconciles them after open, concurrently, so readers never wait.
        if (live !== id) await store.dropSecondaryIndexes(raw)
        else if (!pg) await store.createIndexes(raw)
        store.indexesBuilt = live === id
        for (const t of Object.keys(schema)) {
          const any = await sql`SELECT 1 FROM ${store.tableRef(t)} LIMIT 1`.execute(raw)
          if (any.rows.length === 0) {
            store.complete.add(t)
            if (store.filterable(t)) store.keyFilters.set(t, new KeyFilter())
          }
        }
        for (const r of await q.selectFrom('_meta').select(['key', 'value']).where('key', 'like', `cached_to:${id}:%`).execute()) {
          store.cachedTo.set(Number(r.key.split(':')[2]), BigInt(r.value))
        }
        store._liveBuild = (await q.selectFrom('_meta').select('value').where('key', '=', 'live_build').executeTakeFirst())?.value
      })
    } catch (e) {
      await base.destroy()
      throw e
    }
    store.heartbeat = setInterval(() => void store.beat(), Math.max(500, Math.floor(leaseMs / 3)))
    store.heartbeat.unref?.()
    if (pg && store.indexesBuilt) {
      store.reconciled = store.buildIndexesConcurrently(store.log).catch((e) => {
        if (!store.closed) store.log(`reconciling indexes failed (the existing ones keep serving): ${(e as Error).message}`)
      })
    }
    return store
  }

  private async createTables(raw: Transaction<any>) {
    const pg = this.dialect === 'postgres'
    const ddl = pg ? raw.schema.withSchema(this.pgSchema) : raw.schema
    for (const [name, def] of Object.entries(this.schema)) {
      let ct = ddl.createTable(this.phys(name)).ifNotExists()
      for (const [c, col] of Object.entries(def.columns)) {
        const type = pg ? PG_TYPE[col.kind as ColumnKind] : col.kind === 'int' || col.kind === 'bool' ? 'integer' : 'text'
        ct = ct.addColumn(c, sql.raw(type) as any, (b) => (col.isNotNull ? b.notNull() : b))
      }
      await ct.addPrimaryKeyConstraint(`${this.phys(name)}_pk`.slice(0, 60), def.primaryKey as any).execute()
    }
  }

  private async secondaryIndexes(raw: Transaction<any>, phys: string) {
    const rows = this.dialect === 'postgres'
      ? (await sql<{ n: string }>`SELECT c.relname AS n FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace ns ON ns.oid = t.relnamespace WHERE ns.nspname = ${this.pgSchema} AND t.relname = ${phys} AND NOT i.indisprimary`.execute(raw)).rows
      : (await sql<{ n: string }>`SELECT name AS n FROM sqlite_master WHERE type = 'index' AND tbl_name = ${phys} AND sql IS NOT NULL`.execute(raw)).rows
    return rows.map((r) => r.n)
  }

  /**
   * Secondary indexes (the schema's `indexes`) only serve readers, and readers only see the live
   * instance. Every write has to update them, which made backfill writes several times slower, so an
   * instance that isn't live has none: they are built once by ensureIndexes(), just before it goes live.
   */
  private async dropSecondaryIndexes(raw: Transaction<any>) {
    for (const name of Object.keys(this.schema)) {
      for (const n of await this.secondaryIndexes(raw, this.phys(name))) await sql`DROP INDEX IF EXISTS ${this.dialect === 'postgres' ? sql.id(this.pgSchema, n) : sql.id(n)}`.execute(raw)
    }
    this.indexesBuilt = false
  }

  /**
   * Build the schema's secondary indexes if missing (true if it built them). Called before this
   * instance goes live. On Postgres they are built CONCURRENTLY, one at a time: writes to the tables
   * (following the head meanwhile) aren't blocked. A build that failed leaves an invalid index,
   * which is dropped and rebuilt.
   */
  async ensureIndexes(log?: (msg: string) => void) {
    if (this.indexesBuilt) return false
    if (this.dialect !== 'postgres') {
      await this.k.transaction().execute(async (raw) => {
        await this.createIndexes(raw as unknown as Transaction<any>)
      })
    } else {
      await this.buildIndexesConcurrently(log)
    }
    this.indexesBuilt = true
    return true
  }

  /**
   * Postgres: build any missing index CONCURRENTLY, one at a time, then drop (CONCURRENTLY) the
   * secondary indexes that aren't in the schema anymore, such as a hash index on a column now marked
   * `.short()`. Neither blocks readers or writers.
   */
  private async buildIndexesConcurrently(log?: (msg: string) => void) {
    for (const ix of uniqueIndexes(this.indexSpecs())) {
      if (this.closed) throw new Error('store closed while building indexes')
      const state = (await sql<{ valid: boolean }>`SELECT i.indisvalid AS valid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace ns ON ns.oid = c.relnamespace WHERE ns.nspname = ${this.pgSchema} AND c.relname = ${ix.name}`.execute(this.base)).rows[0]
      if (state?.valid) continue
      if (state) await sql`DROP INDEX CONCURRENTLY IF EXISTS ${sql.id(this.pgSchema, ix.name)}`.execute(this.base)
      if (this.closed) throw new Error('store closed while building indexes')
      const t0 = Date.now()
      this.building = ix.name
      try {
        await sql`CREATE INDEX CONCURRENTLY IF NOT EXISTS ${sql.id(ix.name)} ON ${sql.id(this.pgSchema, ix.table)} ${ix.hash ? sql`USING hash ` : sql``}(${sql.join(ix.cols.map((c) => sql.ref(c)))})`.execute(this.base)
      } finally {
        this.building = undefined
      }
      log?.(`built index ${ix.name} in ${((Date.now() - t0) / 1000).toFixed(1)}s`)
    }
    const keep = new Set(uniqueIndexes(this.indexSpecs()).map((ix) => ix.name))
    // IF NOT EXISTS skips an index another process is still building: drop nothing until all are valid.
    const valid = (await sql<{ n: string }>`SELECT c.relname AS n FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace ns ON ns.oid = c.relnamespace WHERE ns.nspname = ${this.pgSchema} AND i.indisvalid`.execute(this.base)).rows
    const missing = [...keep].filter((n) => !valid.some((r) => r.n === n))
    if (missing.length) throw new Error(`indexes not valid yet: ${missing.join(', ')}`)
    for (const name of Object.keys(this.schema)) {
      for (const n of await this.secondaryIndexes(this.base as any, this.phys(name))) {
        if (keep.has(n) || this.closed) continue
        await sql`DROP INDEX CONCURRENTLY IF EXISTS ${sql.id(this.pgSchema, n)}`.execute(this.base)
        log?.(`dropped index ${n} (no longer in the schema)`)
      }
    }
  }

  /**
   * The schema's secondary indexes. A Postgres btree entry can't exceed ~2.7 KB, so one long
   * text/hex/json value (a spam token name, calldata) would fail the write and stop the indexer.
   * Columns of those kinds get a hash index instead: no size limit, and it serves `=` / `in` lookups
   * (not ranges or ORDER BY). Columns marked `.short()` keep btrees: a hash index with many equal
   * values is very slow to build and update. Hash indexes are single-column, so a mixed index becomes a btree over
   * its bounded columns plus one hash index per unbounded column. Both are named by their columns,
   * so indexes that overlap share them. The planner combines them with a bitmap AND.
   */
  private indexSpecs() {
    const pg = this.dialect === 'postgres'
    const out: { name: string; table: string; cols: string[]; hash: boolean }[] = []
    for (const [name, def] of Object.entries(this.schema)) {
      const table = this.phys(name)
      const nameOf = (s: string) => (s.length > 60 ? `${table.slice(0, 40)}_${hashStr(s)}` : s)
      for (const idx of def.indexes as string[][]) {
        const base = nameOf(`${table}_${idx.join('_')}`)
        const unbounded = pg ? idx.filter((c) => UNBOUNDED.has(def.columns[c]!.kind as ColumnKind) && !def.columns[c]!.isShort) : []
        if (unbounded.length === 0) {
          out.push({ name: base, table, cols: idx, hash: false })
          continue
        }
        const bounded = idx.filter((c) => !unbounded.includes(c))
        if (bounded.length) out.push({ name: nameOf(`${table}_${bounded.join('_')}`), table, cols: bounded, hash: false })
        for (const c of unbounded) out.push({ name: nameOf(`${table}_${c}_hash`), table, cols: [c], hash: true })
      }
    }
    // Overlapping indexes share a name: build each once.
    return out
  }

  /** SQLite: create the schema's indexes and drop ones it no longer has. */
  private async createIndexes(raw: Transaction<any>) {
    const specs = uniqueIndexes(this.indexSpecs())
    for (const ix of specs) {
      await sql`CREATE INDEX IF NOT EXISTS ${sql.id(ix.name)} ON ${sql.id(ix.table)} (${sql.join(ix.cols.map((c) => sql.ref(c)))})`.execute(raw)
    }
    const keep = new Set(specs.map((ix) => ix.name))
    for (const name of Object.keys(this.schema)) {
      for (const n of await this.secondaryIndexes(raw, this.phys(name))) if (!keep.has(n)) await sql`DROP INDEX IF EXISTS ${sql.id(n)}`.execute(raw)
    }
  }

  private async beat() {
    try {
      const r = await this.k.updateTable('_builds').set({ heartbeat_at: Date.now() }).where('id', '=', this.id).where('owner', '=', this.owner).executeTakeFirst()
      if (r.numUpdatedRows === 0n && !this.leaseLost) {
        this.leaseLost = true
        this.log(`lost the lease on instance ${this.id}: another process took over its tables`)
        this.onLeaseLost?.()
      }
      this._liveBuild = (await this.k.selectFrom('_meta').select('value').where('key', '=', 'live_build').executeTakeFirst())?.value
    } catch (e) {
      this.log(`heartbeat failed: ${(e as Error).message}`)
    }
  }

  /** Give up the lease so the next process with this build can resume these tables immediately. */
  async release() {
    clearInterval(this.heartbeat)
    this.heartbeat = undefined
    await this.k.updateTable('_builds').set({ heartbeat_at: 0 }).where('id', '=', this.id).where('owner', '=', this.owner).execute().catch(() => {})
  }
  async close() {
    this.closed = true
    // An index build can run for many minutes, and closing the pool waits for it: cancel it (it's
    // rebuilt next time; the invalid index it leaves is dropped then).
    if (this.building && this.dialect === 'postgres') {
      await sql`SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND datname = current_database() AND query LIKE ${`CREATE INDEX CONCURRENTLY IF NOT EXISTS "${this.building}"%`}`.execute(this.base).catch(() => {})
    }
    await this.reconciled
    await this.release()
    await this.base.destroy()
  }

  /**
   * Fencing: inside a write transaction, confirm this process still holds the lease (a process
   * that stalled past `leaseMs` may have been replaced). Row-locked on Postgres, so a takeover
   * can't commit in between.
   */
  private async assertLease(q: Transaction<Internal>) {
    let sel = q.selectFrom('_builds').select('owner').where('id', '=', this.id)
    if (this.dialect === 'postgres') sel = sel.forUpdate()
    const r = await sel.executeTakeFirst()
    if (r?.owner !== this.owner) {
      this.leaseLost = true
      throw new LeaseLostError(`instance ${this.id} was taken over by another process; refusing to write`)
    }
  }

  // ---------- names ----------
  /** Physical table name backing logical `table` for this instance (unquoted, unqualified). */
  phys(table: string) {
    return `${table}__${this.id}`
  }
  private qualified(name: string) {
    return this.dialect === 'postgres' ? `${this.pgSchema}.${name}` : name
  }
  /** Raw-SQL reference to this instance's physical table. */
  tableRef(table: string): RawBuilder<unknown> {
    return sql.table(this.qualified(this.phys(table)))
  }
  /** Raw-SQL reference to a public view, or an internal table. */
  viewRef(table: string): RawBuilder<unknown> {
    return sql.table(this.qualified(table))
  }
  /** Typed, read-only query builder over the public views (what an API would query). */
  get reader(): Kysely<Database<S>> {
    return (this._reader ??= (this.dialect === 'postgres' ? this.base.withSchema(this.pgSchema) : this.base).withPlugin(new IndexerPlugin(this.schema, { dialect: this.dialect })) as Kysely<Database<S>>)
  }
  /** Same, over this instance's own tables (tests, or before this instance is live). */
  get own(): Kysely<Database<S>> {
    const id = this.id
    const names = new Set(Object.keys(this.schema))
    let aliases = new Set<string>()
    const collectAliases = (n: any) => {
      if (!n || typeof n !== 'object') return
      if (n.kind === 'AliasNode' && n.node?.kind === 'TableNode') aliases.add(n.alias.name)
      for (const v of Object.values(n)) if (v && typeof v === 'object') collectAliases(v)
    }
    const rename = (n: any): any => {
      if (!n || typeof n !== 'object') return n
      if (Array.isArray(n)) return Object.freeze(n.map(rename))
      // `t.col` where `t` is an alias declared in the query refers to the alias, not a table.
      if (n.kind === 'ReferenceNode' && aliases.has(n.table?.table?.identifier?.name)) return n
      if (n.kind === 'TableNode' && names.has(n.table?.identifier?.name)) {
        return Object.freeze({ ...n, table: Object.freeze({ ...n.table, identifier: Object.freeze({ ...n.table.identifier, name: `${n.table.identifier.name}__${id}` }) }) })
      }
      const out: any = {}
      for (const [k, v] of Object.entries(n)) out[k] = typeof v === 'object' ? rename(v) : v
      return Object.freeze(out)
    }
    return this.reader.withPlugin({
      transformQuery: (args) => {
        aliases = new Set()
        collectAliases(args.node)
        return rename(args.node)
      },
      transformResult: async (args) => args.result,
    }) as Kysely<Database<S>>
  }
  get liveBuild(): string | undefined {
    return this._liveBuild
  }

  // ---------- meta ----------
  async getMeta(key: string): Promise<string | undefined> {
    return (await this.k.selectFrom('_meta').select('value').where('key', '=', key).executeTakeFirst())?.value
  }
  async setMeta(key: string, value: string) {
    await this.k.insertInto('_meta').values({ key, value }).onConflict((oc) => oc.column('key').doUpdateSet({ value })).execute()
  }
  async cursor(chainId: number): Promise<bigint | undefined> {
    const v = await this.getMeta(`cursor:${this.id}:${chainId}`)
    return v === undefined ? undefined : BigInt(v)
  }
  /** Buffered in the open unit of work if it belongs to `chainId`, else written now. */
  private async chainMeta(chainId: number, key: string, value: string) {
    if (this.unitChain?.chainId === chainId) return void this.metaWrites.set(key, value)
    await this.fenced((q) => q.insertInto('_meta').values({ key, value }).onConflict((oc) => oc.column('key').doUpdateSet({ value })).execute())
  }
  /** A standalone write to this instance's state, in a transaction that checks the lease first. */
  private async fenced(fn: (q: Transaction<Internal>) => Promise<unknown>) {
    await this.k.transaction().execute(async (q) => {
      await this.assertLease(q)
      await fn(q)
    })
  }
  setCursor(chainId: number, n: bigint) {
    return this.chainMeta(chainId, `cursor:${this.id}:${chainId}`, String(n))
  }
  /** Freshness for readers (`readSyncStatus`): the head seen and the time, committed with the cursor. */
  setSyncInfo(chainId: number, sync: SyncInfo) {
    return this.chainMeta(chainId, `sync:${this.id}:${chainId}`, syncValue(sync))
  }
  /** Highest block whose logs (for this instance's filters) are in the shared `_logs` cache. */
  getCachedTo(chainId: number) {
    return this.cachedTo.get(chainId)
  }
  setCachedTo(chainId: number, n: bigint) {
    // Inside a unit the in-memory value (the reorg floor) moves only once the unit commits.
    if (this.unitChain?.chainId === chainId) this.pendingCachedTo = n
    else this.cachedTo.set(chainId, n)
    return this.chainMeta(chainId, `cached_to:${this.id}:${chainId}`, String(n))
  }

  // ---------- unit of work ----------
  /** Open a unit of work for one chain. The caller serialises units (one at a time). */
  begin(chainId: number, finalized: bigint) {
    if (this.unitChain) throw new Error('unit of work already open')
    this.unitChain = { chainId, finalized }
  }
  async commit() {
    const u = this.unitChain
    if (!u) throw new Error('no unit of work open')
    try {
      await this.k.transaction().execute(async (q) => {
        await this.assertLease(q)
        let t = performance.now()
        await this.flushRows(q)
        this.stats.rowWriteMs += performance.now() - t
        if (this.undo.length) await this.bulkInsert(q, '_undo', ['build', 'chain_id', 'block', 'tbl', 'pk', 'prev'], ['text', 'int', 'int', 'text', 'text', 'text'], this.undo, sql``)
        t = performance.now()
        if (this.logs.length) await this.bulkInsert(q, '_logs', [...LOG_COLS], LOG_KINDS, this.logs.map((l) => logValues(u.chainId, l)), sql`ON CONFLICT DO NOTHING`)
        this.stats.logWriteMs += performance.now() - t
        if (this.pending.length) await this.bulkInsert(q, '_pending_logs', ['build', ...LOG_COLS], ['text', ...LOG_KINDS], this.pending.map((l) => [this.id, ...logValues(u.chainId, l)]), sql`ON CONFLICT DO NOTHING`)
        for (const op of this.ops) await op(q)
        if (this.hashWrites.size) {
          await this.bulkInsert(q, '_blocks', ['build', 'chain_id', 'number', 'hash'], ['text', 'int', 'int', 'text'], [...this.hashWrites].map(([n, h]) => [this.id, u.chainId, Number(n), h]), sql`ON CONFLICT (build, chain_id, number) DO UPDATE SET hash = excluded.hash`)
        }
        if (this.metaWrites.size) await this.bulkInsert(q, '_meta', ['key', 'value'], ['text', 'text'], [...this.metaWrites], sql`ON CONFLICT (key) DO UPDATE SET value = excluded.value`)
      })
    } catch (e) {
      this.rollback()
      throw e
    }
    if (this.pendingCachedTo !== undefined) this.cachedTo.set(u.chainId, this.pendingCachedTo)
    this.resetUnit()
    if (this.cacheRows > this.maxCacheRows) this.trimCache()
  }
  rollback() {
    this.resetUnit()
    // The cache may hold rows from the discarded unit.
    this.evict()
  }
  private resetUnit() {
    this.unitChain = undefined
    this.dirty.clear()
    this.undo = []
    this.undoSeen.clear()
    this.logs = []
    this.pending = []
    this.ops = []
    this.metaWrites.clear()
    this.hashWrites.clear()
    this.pendingCachedTo = undefined
  }
  private evict() {
    if (this.cacheRows > 0) this.stats.evictions++
    this.cache.clear()
    this.cacheRows = 0
    this.complete.clear()
  }
  /** Change the row cache limit. The cache is trimmed to fit after the next commit (when every cached row is clean). */
  setMaxCacheRows(n: number) {
    const prev = this.maxCacheRows
    this.maxCacheRows = n
    return prev
  }
  /**
   * Drop the least recently used rows until the cache is at 3/4 of maxCacheRows. Clearing it all
   * would also drop the hot rows (popular parents, resolvers) and each would cost a query again.
   * Only called right after a commit, so every cached row is clean.
   */
  private trimCache() {
    this.stats.evictions++
    const target = Math.floor(this.maxCacheRows * 0.75)
    const drop = this.cacheRows - target
    for (const [table, t] of this.cache) {
      // Each table gives up its share; Maps iterate in insertion order and hits re-insert, so oldest first.
      let n = Math.ceil((drop * t.size) / this.cacheRows)
      if (n > 0) this.complete.delete(table)
      for (const key of t.keys()) {
        if (n-- <= 0) break
        t.delete(key)
      }
    }
    this.cacheRows = 0
    for (const t of this.cache.values()) this.cacheRows += t.size
  }

  private async flushRows(q: Transaction<Internal>) {
    const qa = q as unknown as Transaction<any>
    for (const [table, rows] of this.dirty) {
      const cols = Object.keys(this.kinds[table]!)
      const kinds = cols.map((c) => this.kinds[table]![c]!)
      const pk = this.pkCols[table]!
      const inserts: unknown[][] = []
      const upserts: unknown[][] = []
      for (const d of rows.values()) {
        const enc = this.enc(table, d.row)
        if (d.kind === 'delete') {
          let del = qa.deleteFrom(sql.table(this.qualified(this.phys(table))) as any)
          for (const c of pk) del = del.where(sql.ref(c), '=', enc[c])
          await del.execute()
        } else (d.kind === 'insert' ? inserts : upserts).push(cols.map((c) => enc[c] ?? null))
      }
      const set = cols.filter((c) => !pk.includes(c))
      const onConflict = sql.raw(`ON CONFLICT (${pk.map((c) => `"${c}"`).join(', ')}) DO ${set.length ? `UPDATE SET ${set.map((c) => `"${c}" = excluded."${c}"`).join(', ')}` : 'NOTHING'}`)
      // Plain INSERT: the primary key enforces insert() semantics without a read per row.
      if (inserts.length) await this.bulkInsert(q, this.phys(table), cols, kinds, inserts, sql``).catch((e) => { throw conflictError(table, e) })
      if (upserts.length) await this.bulkInsert(q, this.phys(table), cols, kinds, upserts, onConflict)
    }
  }

  /** Multi-row insert. On Postgres: one array parameter per column via unnest (constant SQL, prepared once). */
  private async bulkInsert(q: Exec, table: string, cols: string[], kinds: ColumnKind[], rows: unknown[][], suffix: RawBuilder<unknown>) {
    if (rows.length === 0) return
    const ref = sql.table(this.qualified(table))
    const colList = sql.join(cols.map((c) => sql.ref(c)))
    if (this.dialect === 'postgres') {
      const sel = sql.join(kinds.map((k, i) => sql.raw(`c${i}${PG_ARRAY[k][1]}`)))
      const aliases = sql.join(cols.map((_, i) => sql.ref(`c${i}`)))
      for (let i = 0; i < rows.length; i += 50_000) {
        const chunk = rows.slice(i, i + 50_000)
        const arrays = sql.join(cols.map((_, j) => sql`${sql.val(chunk.map((r) => r[j] ?? null))}::${sql.raw(PG_ARRAY[kinds[j]!][0])}`))
        await sql`INSERT INTO ${ref} (${colList}) SELECT ${sel} FROM unnest(${arrays}) AS u(${aliases}) ${suffix}`.execute(q)
      }
      return
    }
    const per = Math.max(1, Math.floor(30_000 / cols.length))
    const prefix = sql`INSERT INTO ${ref} (${colList}) VALUES `.compile(q).sql
    const tail = suffix.compile(q)
    const tuple = `(${Array(cols.length).fill('?').join(', ')})`
    for (let i = 0; i < rows.length; i += per) {
      const chunk = rows.slice(i, i + per)
      // SQLite binds positional placeholders directly. Skip allocating a query tree per value.
      const values = Array(chunk.length).fill(tuple).join(', ')
      const parameters = chunk.flat()
      for (const param of tail.parameters) parameters.push(param)
      await q.executeQuery(CompiledQuery.raw(`${prefix}${values} ${tail.sql}`, parameters))
    }
  }

  // ---------- encoding ----------
  private enc(table: string, row: AnyRow): AnyRow {
    const kinds = this.kinds[table]!
    const pg = this.dialect === 'postgres'
    const out: AnyRow = {}
    for (const [c, v] of Object.entries(row)) {
      const t = kinds[c]
      if (!t) throw new Error(`unknown column ${table}.${c}`)
      out[c] = v === null || v === undefined ? null
        : t === 'bigint' ? (pg ? BigInt(v as any).toString() : encodeSqliteBigint(BigInt(v as any)))
        : t === 'bool' ? (pg ? !!v : v ? 1 : 0)
        : t === 'json' ? JSON.stringify(v, jsonReplacer)
        : t === 'hex' ? String(v).toLowerCase()
        : t === 'int' ? Number(v)
        : v
    }
    return out
  }
  /** Decode a row read from this instance's tables. */
  decode<T extends keyof S & string>(table: T, row: AnyRow | undefined | null): Row<S[T]> | undefined {
    if (!row) return undefined
    const kinds = this.kinds[table]
    if (!kinds) throw new Error(`unknown table ${table}`)
    const out: AnyRow = {}
    for (const [c, v] of Object.entries(row)) out[c] = kinds[c] ? decodeValue(kinds[c]!, v, this.dialect) : v
    return out as Row<S[T]>
  }
  /** Normalise a handler-supplied row to what reading it back would return. */
  private norm(table: string, row: AnyRow): AnyRow {
    const kinds = this.kinds[table]
    if (!kinds) throw new Error(`unknown table ${table}`)
    const out: AnyRow = {}
    for (const [c, v] of Object.entries(row)) {
      const t = kinds[c]
      if (!t) throw new Error(`unknown column ${table}.${c}`)
      if (v === undefined) continue
      if ((t === 'text' || t === 'json') && hasNul(v)) throw nulError(table, c)
      out[c] = v === null ? null
        : t === 'bigint' ? BigInt(v as any)
        : t === 'bool' ? !!v
        : t === 'json' ? JSON.parse(JSON.stringify(v, jsonReplacer))
        : t === 'hex' ? String(v).toLowerCase()
        : t === 'int' ? Number(v)
        // Drivers bind lone surrogates as U+FFFD; normalize so keys match what's stored.
        : t === 'text' && typeof v === 'string' ? wellFormed(v)
        : v
    }
    return out
  }
  private full(table: string, row: AnyRow): AnyRow {
    const out: AnyRow = {}
    for (const c of Object.keys(this.kinds[table]!)) out[c] = row[c] ?? null
    return out
  }
  private keyOf(table: string, row: AnyRow): { key: string; pk: AnyRow } {
    const cols = this.pkCols[table]
    if (!cols) throw new Error(`unknown table ${table}`)
    const pk: AnyRow = {}
    for (const c of cols) {
      if (row[c] === undefined || row[c] === null) throw new Error(`missing primary key ${table}.${c}`)
      pk[c] = row[c]
    }
    const n = this.norm(table, pk)
    return { key: JSON.stringify(Object.values(n), jsonReplacer), pk: n }
  }

  // ---------- row cache ----------
  private cached(table: string, key: string): AnyRow | null | undefined {
    const t = this.cache.get(table)
    if (t?.has(key)) {
      // Move to the end: trimCache() drops from the front.
      const row = t.get(key)!
      t.delete(key)
      t.set(key, row)
      return row
    }
    return this.complete.has(table) ? null : undefined
  }
  private setCached(table: string, key: string, row: AnyRow | null) {
    let t = this.cache.get(table)
    if (!t) this.cache.set(table, (t = new Map()))
    if (!t.has(key)) this.cacheRows++
    t.set(key, row)
  }
  /**
   * Load rows that handlers are about to look up, in a few batched queries instead of one query per
   * row. Keys already cached, or ruled out by the key filter, cost nothing. A key not found is cached
   * as absent. Only a performance hint: handlers' own lookups stay correct without it.
   */
  async prefetch(table: string, pks: AnyRow[]) {
    const cols = this.pkCols[table]
    if (!cols) throw new Error(`unknown table ${table}`)
    const filter = this.keyFilters.get(table)
    const want = new Map<string, AnyRow>()
    for (const raw of pks) {
      const { key, pk } = this.keyOf(table, raw)
      if (want.has(key) || this.cached(table, key) !== undefined) continue
      if (filter && !filter.has(key)) {
        this.setCached(table, key, null)
        continue
      }
      want.set(key, pk)
    }
    const keys = [...want.keys()]
    for (let i = 0; i < keys.length; i += PREFETCH_BATCH) {
      const batch = keys.slice(i, i + PREFETCH_BATCH)
      const tuple = (pk: AnyRow) => {
        const enc = this.enc(table, pk)
        return sql`(${sql.join(cols.map((c) => sql`${enc[c]}`))})`
      }
      const gen = this.keyFilterGen.get(table) ?? 0
      const t0 = performance.now()
      const rows = (await sql<AnyRow>`SELECT * FROM ${this.tableRef(table)} WHERE (${sql.join(cols.map((c) => sql.ref(c)))}) IN (${sql.join(batch.map((k) => tuple(want.get(k)!)))})`.execute(this.base)).rows
      this.stats.dbReads++
      this.stats.dbReadMs += performance.now() - t0
      // Defensive (callers hold the indexer lock): a truncate or revert meanwhile would make this stale.
      if ((this.keyFilterGen.get(table) ?? 0) !== gen) return
      const found = new Map<string, AnyRow>()
      for (const r of rows) {
        const row = this.decode(table, r) as AnyRow
        found.set(this.keyOf(table, row).key, row)
      }
      // Never overwrite what's already cached.
      for (const k of batch) if (this.cached(table, k) === undefined) this.setCached(table, k, found.get(k) ?? null)
    }
  }
  private async load(table: string, key: string, pk: AnyRow): Promise<AnyRow | null> {
    const hit = this.cached(table, key)
    if (hit !== undefined) return hit
    const filter = await this.keyFilter(table)
    // Only an installed filter is trusted: one invalidated while it was built may miss rows.
    if (filter && this.keyFilters.get(table) === filter && !filter.has(key)) {
      this.setCached(table, key, null)
      return null
    }
    const enc = this.enc(table, pk)
    const where = sql.join(Object.entries(enc).map(([c, v]) => sql`${sql.ref(c)} = ${v}`), sql` AND `)
    const gen = this.keyFilterGen.get(table) ?? 0
    const t0 = performance.now()
    const r = (await sql<AnyRow>`SELECT * FROM ${this.tableRef(table)} WHERE ${where}`.execute(this.base)).rows[0]
    this.stats.dbReads++
    this.stats.dbReadMs += performance.now() - t0
    // A truncate or revert ran meanwhile: the result may be stale, so look again.
    if ((this.keyFilterGen.get(table) ?? 0) !== gen) return this.load(table, key, pk)
    const row = r ? (this.decode(table, r) as AnyRow) : null
    this.setCached(table, key, row)
    return row
  }
  private dropKeyFilter(table: string) {
    this.keyFilters.delete(table)
    this.keyFilterBuilds.delete(table)
    this.keyFilterPending.delete(table)
    // A reorg in live mode shouldn't trigger a full key scan; wait for misses to pile up again.
    this.keyFilterMisses.delete(table)
    this.keyFilterGen.set(table, (this.keyFilterGen.get(table) ?? 0) + 1)
  }
  /**
   * Key filters are kept for tables whose primary-key columns page and compare reliably in SQL
   * (hex, text, int, bigint). Others (bool) always query.
   */
  filterable(table: string) {
    return this.pkCols[table]!.every((c) => ['hex', 'text', 'int', 'bigint'].includes(this.kinds[table]![c]!))
  }
  /** The table's key filter, built by scanning its primary keys in pages once lookups miss often enough. */
  private keyFilter(table: string): KeyFilter | Promise<KeyFilter> | undefined {
    if (!this.filterable(table)) return undefined
    const f = this.keyFilters.get(table)
    if (f) return f
    let p = this.keyFilterBuilds.get(table)
    if (!p) {
      const misses = (this.keyFilterMisses.get(table) ?? 0) + 1
      this.keyFilterMisses.set(table, misses)
      if (misses < this.keyFilterAfterMisses) return undefined
      const gen = this.keyFilterGen.get(table) ?? 0
      p = this.buildKeyFilter(table, gen)
      p.catch(() => {
        if (this.keyFilterBuilds.get(table) === p) {
          this.keyFilterBuilds.delete(table)
          this.keyFilterPending.delete(table)
        }
      })
      this.keyFilterBuilds.set(table, p)
    }
    return p
  }
  private async buildKeyFilter(table: string, gen: number): Promise<KeyFilter> {
    const t0 = Date.now()
    const cols = this.pkCols[table]!
    const f = new KeyFilter()
    // Before the first await: keys not yet flushed (a commit may land behind the scan's cursor and
    // clear them), and from here on every key put() writes until the filter is installed.
    const pending = new Set<string>()
    for (const [key, d] of this.dirty.get(table) ?? []) if (d.kind !== 'delete') pending.add(key)
    for (const [key, row] of this.cache.get(table) ?? []) if (row) pending.add(key)
    this.keyFilterPending.set(table, pending)
    const colList = sql.join(cols.map((c) => sql.ref(c)))
    let last: unknown[] | undefined
    for (;;) {
      const after = last ? sql`WHERE (${colList}) > (${sql.join(last.map((v) => sql`${v}`))})` : sql``
      const rows = (await sql<AnyRow>`SELECT ${colList} FROM ${this.tableRef(table)} ${after} ORDER BY ${colList} LIMIT ${KEY_SCAN_PAGE}`.execute(this.base)).rows
      for (const r of rows) f.add(this.keyOf(table, this.decode(table, r) as AnyRow).key)
      if (rows.length < KEY_SCAN_PAGE) break
      const end = rows[rows.length - 1]!
      last = cols.map((c) => end[c])
    }
    for (const key of pending) f.add(key)
    // Install synchronously with the additions above, so no write can fall in between. A build
    // invalidated meanwhile (revert, truncate) is discarded.
    if ((this.keyFilterGen.get(table) ?? 0) === gen) {
      this.keyFilters.set(table, f)
      this.keyFilterBuilds.delete(table)
      this.keyFilterPending.delete(table)
    }
    if (f.size > 10_000) this.log(`key filter for ${table}: ${f.size} keys in ${Date.now() - t0}ms (${Math.round(f.bytes / 1024)} KiB)`)
    return f
  }
  private put(table: string, key: string, pk: AnyRow, prev: AnyRow | null, next: AnyRow | null, kind: Dirty['kind']) {
    const u = this.unitChain
    if (!u) throw new Error('writes are only allowed inside handlers and setup')
    if (this.currentBlock > u.finalized) {
      const k = `${table}|${key}|${this.currentBlock}`
      if (!this.undoSeen.has(k)) {
        this.undoSeen.add(k)
        this.undo.push([this.id, u.chainId, Number(this.currentBlock), table, JSON.stringify(pk, jsonReplacer), prev ? JSON.stringify(prev, jsonReplacer) : null])
      }
    }
    this.setCached(table, key, next)
    // A key with a previous row is already in the filter (or the pending set).
    if (next && !prev) {
      const f = this.keyFilters.get(table)
      if (f) f.add(key)
      else this.keyFilterPending.get(table)?.add(key)
    }
    let d = this.dirty.get(table)
    if (!d) this.dirty.set(table, (d = new Map()))
    const was = d.get(key)?.kind
    d.set(key, { kind: kind === 'delete' ? 'delete' : was === 'insert' ? 'insert' : kind, row: next ?? pk })
  }

  // ---------- handler-facing API ----------
  async find<T extends keyof S & string>(table: T, key: Key<S[T]>): Promise<Row<S[T]> | undefined> {
    const k = this.keyOf(table, key as AnyRow)
    const row = await this.load(table, k.key, k.pk)
    return row ? (structuredClone(row) as Row<S[T]>) : undefined
  }
  /** Insert a new row. Throws if the primary key exists (checked at flush when not cached). */
  async insert<T extends keyof S & string>(table: T, row: Insert<S[T]>): Promise<void> {
    const k = this.keyOf(table, row as AnyRow)
    const hit = this.cached(table, k.key)
    if (hit) throw conflictError(table, new Error(JSON.stringify(k.pk, jsonReplacer)))
    const next = this.full(table, this.norm(table, row as AnyRow))
    // Not cached: assume absent; the plain INSERT at flush fails the chunk if it isn't.
    this.put(table, k.key, k.pk, null, next, hit === null ? 'upsert' : 'insert')
  }
  /** Insert, or merge `update` (object or fn of the existing row) into the existing row. */
  async upsert<T extends keyof S & string, R extends Patch<S[T]> | Row<S[T]> | Partial<Row<S[T]>>>(table: T, row: Insert<S[T]>, update?: Patch<S[T]> | ((existing: Row<S[T]>) => Exact<R, Row<S[T]>>)): Promise<void> {
    const k = this.keyOf(table, row as AnyRow)
    const prev = await this.load(table, k.key, k.pk)
    let next: AnyRow
    if (prev) {
      const patch = typeof update === 'function' ? update(structuredClone(prev) as Row<S[T]>) : (update ?? row)
      next = { ...prev, ...this.norm(table, patch as AnyRow), ...k.pk }
    } else next = this.full(table, this.norm(table, row as AnyRow))
    this.put(table, k.key, k.pk, prev, next, 'upsert')
  }
  /** Update an existing row. Returns false (and does nothing) if it doesn't exist. */
  async update<T extends keyof S & string, R extends Patch<S[T]> | Row<S[T]> | Partial<Row<S[T]>>>(table: T, key: Key<S[T]>, patch: Patch<S[T]> | ((existing: Row<S[T]>) => Exact<R, Row<S[T]>>)): Promise<boolean> {
    const k = this.keyOf(table, key as AnyRow)
    const prev = await this.load(table, k.key, k.pk)
    if (!prev) return false
    const p = typeof patch === 'function' ? patch(structuredClone(prev) as Row<S[T]>) : patch
    this.put(table, k.key, k.pk, prev, { ...prev, ...this.norm(table, p as AnyRow), ...k.pk }, 'upsert')
    return true
  }
  /** Delete a row. Returns false if it didn't exist. */
  async delete<T extends keyof S & string>(table: T, key: Key<S[T]>): Promise<boolean> {
    const k = this.keyOf(table, key as AnyRow)
    const prev = await this.load(table, k.key, k.pk)
    if (!prev) return false
    this.put(table, k.key, k.pk, prev, null, 'delete')
    return true
  }

  // ---------- reorg support ----------
  /**
   * Revert this instance's writes for `chainId` in blocks > `block` (newest first),
   * drop its unfinalized data for that chain past `block`, and set its cursor to
   * `block`. Shared caches only hold finalized data, so they are untouched.
   */
  /** Revert this chain's writes above `block`. `sync` is recorded with the new cursor, for readers. */
  async revertTo(chainId: number, block: bigint, sync?: SyncInfo): Promise<number> {
    const n = Number(block)
    let count = 0
    const touched = new Set<string>()
    await this.k.transaction().execute(async (q) => {
      await this.assertLease(q)
      const rows = await q.selectFrom('_undo').select(['tbl', 'pk', 'prev']).where('build', '=', this.id).where('chain_id', '=', chainId).where('block', '>', n).orderBy('seq', 'desc').execute()
      count = rows.length
      for (const r of rows) {
        const table = r.tbl
        if (!this.schema[table]) continue
        const pk = this.enc(table, JSON.parse(r.pk))
        const where = sql.join(Object.entries(pk).map(([c, v]) => sql`${sql.ref(c)} = ${v}`), sql` AND `)
        await sql`DELETE FROM ${this.tableRef(table)} WHERE ${where}`.execute(q)
        if (r.prev !== null) {
          const cols = Object.keys(this.kinds[table]!)
          const enc = this.enc(table, JSON.parse(r.prev))
          await this.bulkInsert(q, this.phys(table), cols, cols.map((c) => this.kinds[table]![c]!), [cols.map((c) => enc[c] ?? null)], sql``)
        }
      }
      for (const r of rows) touched.add(r.tbl)
      for (const t of touched) this.dropKeyFilter(t)
      await q.deleteFrom('_undo').where('build', '=', this.id).where('chain_id', '=', chainId).where('block', '>', n).execute()
      await q.deleteFrom('_pending_logs').where('build', '=', this.id).where('chain_id', '=', chainId).where('block', '>', n).execute()
      await q.deleteFrom('_blocks').where('build', '=', this.id).where('chain_id', '=', chainId).where('number', '>', n).execute()
      await q.deleteFrom('_children').where('build', '=', this.id).where('chain_id', '=', chainId).where('block', '>', n).execute()
      const meta: [string, string][] = [[`cursor:${this.id}:${chainId}`, String(block)]]
      if (sync) meta.push([`sync:${this.id}:${chainId}`, syncValue(sync)])
      for (const [key, value] of meta) await q.insertInto('_meta').values({ key, value }).onConflict((oc) => oc.column('key').doUpdateSet({ value })).execute()
    })
    // Again after commit: a filter built while the transaction was open saw the pre-revert rows.
    for (const t of touched) this.dropKeyFilter(t)
    this.evict()
    return count
  }
  async pruneFinalized(chainId: number, finalized: bigint) {
    const f = Number(finalized)
    await this.k.deleteFrom('_undo').where('build', '=', this.id).where('chain_id', '=', chainId).where('block', '<=', f).execute()
    // Keep the finalized block's own hash as an anchor for parent checks.
    await this.k.deleteFrom('_blocks').where('build', '=', this.id).where('chain_id', '=', chainId).where('number', '<', f).execute()
  }
  async putBlockHash(chainId: number, n: bigint, hash: string) {
    if (this.unitChain?.chainId === chainId) return void this.hashWrites.set(n, hash)
    await this.fenced((q) => q.insertInto('_blocks').values({ build: this.id, chain_id: chainId, number: Number(n), hash }).onConflict((oc) => oc.columns(['build', 'chain_id', 'number']).doUpdateSet({ hash })).execute())
  }
  async getBlockHash(chainId: number, n: bigint): Promise<string | undefined> {
    return (await this.k.selectFrom('_blocks').select('hash').where('build', '=', this.id).where('chain_id', '=', chainId).where('number', '=', Number(n)).executeTakeFirst())?.hash
  }
  /** Stored checkpoints at or below `n`, newest first. */
  async checkpointsBelow(chainId: number, n: bigint, limit: number): Promise<{ number: bigint; hash: string }[]> {
    const rows = await this.k.selectFrom('_blocks').select(['number', 'hash']).where('build', '=', this.id).where('chain_id', '=', chainId).where('number', '<=', Number(n)).orderBy('number', 'desc').limit(limit).execute()
    return rows.map((r) => ({ number: BigInt(r.number), hash: r.hash }))
  }

  // ---------- raw-log cache ----------
  /** Finalized logs go to the shared cache; unfinalized ones to this instance's pending table. */
  putLog(l: LogRow) {
    const u = this.unitChain
    if (!u) throw new Error('putLog outside a unit of work')
    ;(l.block <= u.finalized ? this.logs : this.pending).push(l)
  }
  /** Write finalized logs straight to the shared cache (gap filling). */
  async cacheLogs(chainId: number, logs: LogRow[]) {
    if (logs.length === 0) return
    await this.k.transaction().execute((q) => this.bulkInsert(q, '_logs', [...LOG_COLS], LOG_KINDS, logs.map((l) => logValues(chainId, l)), sql`ON CONFLICT DO NOTHING`))
  }
  /**
   * Move this instance's pending logs for `chainId` up to `upTo` (now finalized) into
   * the shared cache and extend coverage over (cachedTo, upTo].
   */
  async promote(chainId: number, upTo: bigint, filters: CoverageFilter[], anchorHash?: string) {
    const from = this.cachedTo.get(chainId)
    if (from !== undefined && upTo <= from) return
    const cols = sql.join(LOG_COLS.map((c) => sql.ref(c)))
    await this.k.transaction().execute(async (q) => {
      await this.assertLease(q)
      await sql`INSERT INTO ${this.viewRef('_logs')} (${cols}) SELECT ${cols} FROM ${this.viewRef('_pending_logs')} WHERE build = ${this.id} AND chain_id = ${chainId} AND block <= ${Number(upTo)} ON CONFLICT DO NOTHING`.execute(q)
      await q.deleteFrom('_pending_logs').where('build', '=', this.id).where('chain_id', '=', chainId).where('block', '<=', Number(upTo)).execute()
      if (from !== undefined) await this.coverOp(q, chainId, filters, from + 1n, upTo)
      // Anchor a canonical checkpoint at the boundary, then prune what can no longer be reorged.
      if (anchorHash) await q.insertInto('_blocks').values({ build: this.id, chain_id: chainId, number: Number(upTo), hash: anchorHash }).onConflict((oc) => oc.columns(['build', 'chain_id', 'number']).doUpdateSet({ hash: anchorHash })).execute()
      await q.deleteFrom('_undo').where('build', '=', this.id).where('chain_id', '=', chainId).where('block', '<=', Number(upTo)).execute()
      await q.deleteFrom('_blocks').where('build', '=', this.id).where('chain_id', '=', chainId).where('number', '<', Number(upTo)).execute()
      const key = `cached_to:${this.id}:${chainId}`
      await q.insertInto('_meta').values({ key, value: String(upTo) }).onConflict((oc) => oc.column('key').doUpdateSet({ value: String(upTo) })).execute()
    })
    this.cachedTo.set(chainId, upTo)
  }
  private toLogs(rows: any[]): LogRow[] {
    return rows.map((r) => ({ block: BigInt(r.block), logIndex: Number(r.log_index), blockHash: r.block_hash, ts: BigInt(r.ts), txHash: r.tx_hash, address: r.address, topics: JSON.parse(r.topics), data: r.data }))
  }
  async logsBetween(chainId: number, after: bigint, upTo: bigint): Promise<LogRow[]> {
    return this.toLogs(await this.k.selectFrom('_logs').selectAll().where('chain_id', '=', chainId).where('block', '>', Number(after)).where('block', '<=', Number(upTo)).orderBy('block').orderBy('log_index').execute())
  }
  /** This instance's unfinalized logs for a chain up to `upTo`. */
  async pendingLogs(chainId: number, upTo: bigint): Promise<LogRow[]> {
    return this.toLogs(await this.k.selectFrom('_pending_logs').selectAll().where('build', '=', this.id).where('chain_id', '=', chainId).where('block', '<=', Number(upTo)).orderBy('block').orderBy('log_index').execute())
  }
  async logsByAddress(chainId: number, address: string, from: bigint, to: bigint): Promise<LogRow[]> {
    return this.toLogs(await this.k.selectFrom('_logs').selectAll().where('chain_id', '=', chainId).where('address', '=', address).where('block', '>=', Number(from)).where('block', '<=', Number(to)).orderBy('block').orderBy('log_index').execute())
  }
  /** Block of the `offset`-th cached log in (after, upTo], for chunking replays. */
  async nthLogBlock(chainId: number, after: bigint, upTo: bigint, offset: number): Promise<bigint | undefined> {
    const r = await this.k.selectFrom('_logs').select('block').where('chain_id', '=', chainId).where('block', '>', Number(after)).where('block', '<=', Number(upTo)).orderBy('block').orderBy('log_index').limit(1).offset(offset).executeTakeFirst()
    return r ? BigInt(r.block) : undefined
  }

  // ---------- rpc cache & children ----------
  async rpcCacheGet(key: string): Promise<string | undefined> {
    return (await this.k.selectFrom('_rpc_cache').select('result').where('key', '=', key).executeTakeFirst())?.result
  }
  async rpcCachePut(key: string, result: string) {
    await this.k.insertInto('_rpc_cache').values({ key, result }).onConflict((oc) => oc.doNothing()).execute()
  }
  /**
   * Record factory children. Buffered in the open unit of work if it belongs to `chainId` (so a failed
   * chunk leaves no stray children), else written now. A child recorded again keeps its earliest block.
   */
  async putChildren(chainId: number, children: { address: string; contract: string; block: bigint }[]) {
    if (children.length === 0) return
    const rows = new Map<string, unknown[]>()
    for (const c of children) {
      const address = c.address.toLowerCase()
      const k = `${address}|${c.contract}`
      const prev = rows.get(k)
      if (!prev || Number(c.block) < (prev[4] as number)) rows.set(k, [this.id, chainId, address, c.contract, Number(c.block)])
    }
    const write = (q: Exec) => this.bulkInsert(q, '_children', ['build', 'chain_id', 'address', 'contract', 'block'], ['text', 'int', 'text', 'text', 'int'], [...rows.values()],
      sql`ON CONFLICT (build, chain_id, address, contract) DO UPDATE SET block = excluded.block WHERE excluded.block < ${sql.ref('_children.block')}`)
    if (this.unitChain?.chainId === chainId) return void this.ops.push(write)
    await this.fenced(write)
  }
  async children(chainId: number): Promise<{ address: string; contract: string; block: bigint }[]> {
    return (await this.k.selectFrom('_children').select(['address', 'contract', 'block']).where('build', '=', this.id).where('chain_id', '=', chainId).execute()).map((r) => ({ address: r.address, contract: r.contract, block: BigInt(r.block) }))
  }

  // ---------- log-cache coverage ----------
  async getCoverage(chainId: number, filter: string): Promise<{ from: bigint; to: bigint } | undefined> {
    const r = await this.k.selectFrom('_coverage').select(['from', 'to']).where('chain_id', '=', chainId).where('filter', '=', filter).executeTakeFirst()
    return r ? { from: BigInt(r.from), to: BigInt(r.to) } : undefined
  }
  /** Highest block the chain's log cache is complete to for any filter. */
  async maxCoverage(chainId: number): Promise<bigint | undefined> {
    const r = await this.k.selectFrom('_coverage').select((eb) => eb.fn.max('to').as('m')).where('chain_id', '=', chainId).executeTakeFirst()
    return r?.m === null || r?.m === undefined ? undefined : BigInt(r.m)
  }
  /** Record (in the current unit, or now) that the log cache is complete for `filters` over [from, to]. */
  async extendCoverage(chainId: number, filters: CoverageFilter[], from: bigint, to: bigint) {
    if (this.unitChain?.chainId === chainId) return void this.ops.push((q) => this.coverOp(q, chainId, filters, from, to))
    await this.k.transaction().execute((q) => this.coverOp(q, chainId, filters, from, to))
  }
  /**
   * Merge [from, to] (clamped to each filter's span) into the coverage table: union with an
   * overlapping/adjacent span; a disjoint span is replaced only by a longer one. One read
   * (row-locked on Postgres) and one write for all filters.
   */
  private async coverOp(q: Transaction<Internal>, chainId: number, filters: CoverageFilter[], from: bigint, to: bigint) {
    const spans = new Map<string, [bigint, bigint]>()
    for (const f of filters) {
      if (f.from > to || f.to < from) continue
      spans.set(f.key, [f.from > from ? f.from : from, f.to < to ? f.to : to])
    }
    if (spans.size === 0) return
    const keys = [...spans.keys()]
    const existing = new Map<string, [bigint, bigint]>()
    for (let i = 0; i < keys.length; i += 500) {
      let sel = q.selectFrom('_coverage').select(['filter', 'from', 'to']).where('chain_id', '=', chainId).where('filter', 'in', keys.slice(i, i + 500))
      if (this.dialect === 'postgres') sel = sel.forUpdate()
      for (const r of await sel.execute()) existing.set(r.filter, [BigInt(r.from), BigInt(r.to)])
    }
    const writes: unknown[][] = []
    for (const [key, [lo0, hi0]] of spans) {
      let lo = lo0, hi = hi0
      const e = existing.get(key)
      if (e) {
        const [cf, ct] = e
        if (ct >= lo0 - 1n && cf <= hi0 + 1n) { if (cf < lo) lo = cf; if (ct > hi) hi = ct }
        else if (ct - cf >= hi0 - lo0) continue
        if (lo === cf && hi === ct) continue
      }
      writes.push([chainId, key, Number(lo), Number(hi)])
    }
    await this.bulkInsert(q, '_coverage', ['chain_id', 'filter', 'from', 'to'], ['int', 'text', 'int', 'int'], writes, sql`ON CONFLICT (chain_id, filter) DO UPDATE SET "from" = excluded."from", "to" = excluded."to"`)
  }

  // ---------- builds & views ----------
  /**
   * Point the public views at this instance's tables, atomically. Refuses (returns
   * false) if a more recently started instance is already live.
   */
  async publish(): Promise<boolean> {
    let ok = false
    await this.k.transaction().execute(async (q) => {
      if (this.dialect === 'postgres') {
        // Don't queue behind long-running readers holding view locks; retried later.
        await sql`SET LOCAL lock_timeout = '5s'`.execute(q)
        // Advisory lock before the lease row lock: the same order as claiming an instance.
        await sql`SELECT pg_advisory_xact_lock(${lockKey(this.pgSchema)}::bigint)`.execute(q)
      }
      await this.assertLease(q)
      const meta = async (k: string) => (await q.selectFrom('_meta').select('value').where('key', '=', k).executeTakeFirst())?.value
      const live = await meta('live_build')
      if (live === this.id) { ok = true; return }
      if (live) {
        const r = await q.selectFrom('_builds').select('started_at').where('id', '=', live).executeTakeFirst()
        if (r && Number(r.started_at) > this.startedAt) { this._liveBuild = live; return }
      }
      for (const v of JSON.parse((await meta('views')) ?? '[]') as string[]) await sql`DROP VIEW IF EXISTS ${this.viewRef(v)}`.execute(q)
      for (const t of Object.keys(this.schema)) await sql`CREATE VIEW ${this.viewRef(t)} AS SELECT * FROM ${this.tableRef(t)}`.execute(q)
      for (const [key, value] of [['views', JSON.stringify(Object.keys(this.schema))], ['live_build', this.id]] as const) {
        await q.insertInto('_meta').values({ key, value }).onConflict((oc) => oc.column('key').doUpdateSet({ value })).execute()
      }
      ok = true
    })
    if (ok) this._liveBuild = this.id
    return ok
  }
  async builds(): Promise<{ id: string; hash: string; startedAt: number; heartbeatAt: number }[]> {
    const rows = await this.k.selectFrom('_builds').select(['id', 'hash', 'started_at', 'heartbeat_at']).orderBy('started_at', 'desc').execute()
    return rows.map((r) => ({ id: r.id, hash: r.hash, startedAt: Number(r.started_at), heartbeatAt: Number(r.heartbeat_at) }))
  }
  /** Drop an instance's tables and bookkeeping. Never this one, the live one, or one held by a running process. */
  async dropBuild(id: string) {
    await this.k.transaction().execute(async (q) => {
      if (this.dialect === 'postgres') await sql`SELECT pg_advisory_xact_lock(${lockKey(this.pgSchema)}::bigint)`.execute(q)
      const live = (await q.selectFrom('_meta').select('value').where('key', '=', 'live_build').executeTakeFirst())?.value
      if (id === this.id || id === live) throw new Error(`refusing to drop active build ${id}`)
      const row = await q.selectFrom('_builds').select(['tables', 'heartbeat_at']).where('id', '=', id).executeTakeFirst()
      if (row && Date.now() - Number(row.heartbeat_at) <= this.leaseMs) throw new Error(`refusing to drop build ${id}: held by a running process`)
      for (const t of row ? (JSON.parse(row.tables) as string[]) : []) await sql`DROP TABLE IF EXISTS ${this.viewRef(`${t}__${id}`)}`.execute(q)
      for (const t of ['_undo', '_pending_logs', '_blocks', '_children'] as const) await q.deleteFrom(t).where('build', '=', id).execute()
      await q.deleteFrom('_meta').where((eb) => eb.or([eb('key', 'like', `cursor:${id}:%`), eb('key', 'like', `cached_to:${id}:%`), eb('key', 'like', `sync:${id}:%`)])).execute()
      await q.deleteFrom('_builds').where('id', '=', id).execute()
    })
  }
  /**
   * At startup: drop instances nothing will use again. Other instances of this build (`<hash>r1`…)
   * that no process holds are no further along than this one, which was ranked best, so they go. Of
   * other builds, keep the `keep` most recent, as go-live would. Never this instance, the live one,
   * or one held: dropBuild re-checks under the lock, and here an instance must also have been
   * silent for 10 minutes, so another process's longer leaseMs, clock skew or a missed heartbeat
   * can't make a running instance look free. Best effort: a refused or failed drop is logged.
   */
  async pruneStale(keep: number): Promise<string[]> {
    const now = Date.now()
    const silent = Math.max(this.leaseMs, 10 * 60_000)
    const free = (await this.builds()).filter((b) => b.id !== this.id && b.id !== this._liveBuild && now - b.heartbeatAt > silent)
    const dropped: string[] = []
    for (const b of [...free.filter((b) => b.hash === this.buildHash), ...free.filter((b) => b.hash !== this.buildHash).slice(keep)]) {
      try {
        await this.dropBuild(b.id)
        dropped.push(b.id)
      } catch (e) {
        this.log(`not dropping stale instance ${b.id}: ${(e as Error).message}`)
      }
    }
    return dropped
  }
  /**
   * Load whole tables into the row cache, so backfill lookups don't query the database. Run once at
   * startup, before any write: nothing can write to this instance while it loads, so a table loaded
   * whole is complete (a miss means "no such row", until rows are trimmed; its key filter, built
   * from the same rows, covers lookups after that). Skips a table that wouldn't fit under maxCacheRows.
   */
  async preload(tables: string[]) {
    for (const table of tables) {
      const cols = this.pkCols[table]
      if (!cols) throw new Error(`preload: unknown table ${table}`)
      if (this.complete.has(table)) continue
      const t0 = Date.now()
      const n = Number((await sql<{ n: string | number }>`SELECT count(*) AS n FROM ${this.tableRef(table)}`.execute(this.base)).rows[0]!.n)
      if (this.cacheRows + n > this.maxCacheRows) {
        this.log(`not preloading ${table}: ${n} rows won't fit in the row cache (maxCacheRows ${this.maxCacheRows})`)
        continue
      }
      const f = new KeyFilter()
      const colList = sql.join(cols.map((c) => sql.ref(c)))
      let last: unknown[] | undefined
      for (;;) {
        const after = last ? sql`WHERE (${colList}) > (${sql.join(last.map((v) => sql`${v}`))})` : sql``
        const rows = (await sql<AnyRow>`SELECT * FROM ${this.tableRef(table)} ${after} ORDER BY ${colList} LIMIT ${KEY_SCAN_PAGE}`.execute(this.base)).rows
        for (const r of rows) {
          const row = this.decode(table, r) as AnyRow
          const { key } = this.keyOf(table, row)
          this.setCached(table, key, row)
          f.add(key)
        }
        if (rows.length < KEY_SCAN_PAGE) break
        const end = rows[rows.length - 1]!
        last = cols.map((c) => end[c])
      }
      this.complete.add(table)
      if (this.filterable(table)) this.keyFilters.set(table, f)
      this.log(`preloaded ${n} rows of ${table} in ${((Date.now() - t0) / 1000).toFixed(1)}s`)
    }
  }
  /** Keep the live instance, this one, any held by a running process, and the `keep` most recent others. */
  async pruneBuilds(keep: number): Promise<string[]> {
    const now = Date.now()
    const others = (await this.builds()).filter((b) => b.id !== this.id && b.id !== this._liveBuild && now - b.heartbeatAt > this.leaseMs)
    const dropped = others.slice(keep).map((b) => b.id)
    for (const id of dropped) await this.dropBuild(id)
    return dropped
  }
  /** Empty this instance's tables and undo log (for reindex). */
  async truncate() {
    await this.k.transaction().execute(async (q) => {
      await this.assertLease(q)
      for (const t of Object.keys(this.schema)) await sql`DELETE FROM ${this.tableRef(t)}`.execute(q)
      await q.deleteFrom('_undo').where('build', '=', this.id).execute()
    })
    this.evict()
    for (const t of Object.keys(this.schema)) {
      this.complete.add(t)
      this.dropKeyFilter(t)
      if (this.filterable(t)) this.keyFilters.set(t, new KeyFilter())
    }
  }
  /** Cheap liveness probe for /health. */
  async ping() {
    await sql`SELECT 1`.execute(this.base)
  }
}

/** What readers see about a chain's progress (`readSyncStatus`): its name and the head seen at the commit. */
export type SyncInfo = { name: string; head: bigint | undefined }
const syncValue = (s: SyncInfo) => JSON.stringify({ name: s.name, head: s.head === undefined ? null : String(s.head), at: Date.now() })

const wellFormed = (s: string) => {
  const w = s as string & { isWellFormed(): boolean; toWellFormed(): string }
  return w.isWellFormed() ? s : w.toWellFormed()
}
/**
 * Postgres can't store U+0000 in text or jsonb, and on-chain strings (ENS names, text records) can contain it.
 * Changing the value silently could make two different on-chain strings look the same, so reject it on every
 * dialect and let the handler decide how to represent it.
 */
const nulError = (table: string, column: string) =>
  new Error(`${table}.${column} contains a NUL character (U+0000), which Postgres can't store. Remove or encode it in the handler before writing.`)
const hasNul = (v: unknown): boolean =>
  typeof v === 'string' ? v.includes('\0')
  : Array.isArray(v) ? v.some(hasNul)
  : v !== null && typeof v === 'object' ? Object.entries(v).some(([k, x]) => k.includes('\0') || hasNul(x))
  : false

/** Primary keys read per query when building a key filter. */
const KEY_SCAN_PAGE = 20_000
const PREFETCH_BATCH = 1000
/** Indexes that overlap share a name: build each once. */
const uniqueIndexes = <T extends { name: string }>(specs: T[]) => specs.filter((ix, i) => specs.findIndex((o) => o.name === ix.name) === i)

async function createShared(q: Transaction<Internal>, pg: boolean) {
  const s = q.schema
  const big = 'bigint' as const
  await s.createTable('_meta').ifNotExists().addColumn('key', 'text', (c) => c.primaryKey()).addColumn('value', 'text', (c) => c.notNull()).execute()
  await s.createTable('_builds').ifNotExists()
    .addColumn('id', 'text', (c) => c.primaryKey()).addColumn('hash', 'text', (c) => c.notNull()).addColumn('owner', 'text', (c) => c.notNull())
    .addColumn('created_at', big, (c) => c.notNull()).addColumn('started_at', big, (c) => c.notNull()).addColumn('heartbeat_at', big, (c) => c.notNull())
    .addColumn('tables', 'text', (c) => c.notNull()).execute()
  await s.createTable('_undo').ifNotExists()
    .addColumn('seq', pg ? 'bigserial' : 'integer', (c) => (pg ? c.primaryKey() : c.primaryKey().autoIncrement()))
    .addColumn('build', 'text', (c) => c.notNull()).addColumn('chain_id', big, (c) => c.notNull()).addColumn('block', big, (c) => c.notNull())
    .addColumn('tbl', 'text', (c) => c.notNull()).addColumn('pk', 'text', (c) => c.notNull()).addColumn('prev', 'text').execute()
  await s.createIndex('_undo_build_chain_block').ifNotExists().on('_undo').columns(['build', 'chain_id', 'block']).execute()
  await s.createTable('_blocks').ifNotExists()
    .addColumn('build', 'text', (c) => c.notNull()).addColumn('chain_id', big, (c) => c.notNull()).addColumn('number', big, (c) => c.notNull()).addColumn('hash', 'text', (c) => c.notNull())
    .addPrimaryKeyConstraint('_blocks_pk', ['build', 'chain_id', 'number']).execute()
  const logCols = (b: any) =>
    b.addColumn('chain_id', big, (c: any) => c.notNull()).addColumn('block', big, (c: any) => c.notNull()).addColumn('log_index', big, (c: any) => c.notNull())
      .addColumn('block_hash', 'text', (c: any) => c.notNull()).addColumn('ts', big, (c: any) => c.notNull()).addColumn('tx_hash', 'text', (c: any) => c.notNull())
      .addColumn('address', 'text', (c: any) => c.notNull()).addColumn('topics', 'text', (c: any) => c.notNull()).addColumn('data', 'text', (c: any) => c.notNull())
  await logCols(s.createTable('_logs').ifNotExists()).addPrimaryKeyConstraint('_logs_pk', ['chain_id', 'block', 'log_index']).execute()
  await s.createIndex('_logs_chain_address_block').ifNotExists().on('_logs').columns(['chain_id', 'address', 'block']).execute()
  await logCols(s.createTable('_pending_logs').ifNotExists().addColumn('build', 'text', (c) => c.notNull())).addPrimaryKeyConstraint('_pending_logs_pk', ['build', 'chain_id', 'block', 'log_index']).execute()
  await s.createTable('_rpc_cache').ifNotExists().addColumn('key', 'text', (c) => c.primaryKey()).addColumn('result', 'text', (c) => c.notNull()).execute()
  await s.createTable('_children').ifNotExists()
    .addColumn('build', 'text', (c) => c.notNull()).addColumn('chain_id', big, (c) => c.notNull()).addColumn('address', 'text', (c) => c.notNull())
    .addColumn('contract', 'text', (c) => c.notNull()).addColumn('block', big, (c) => c.notNull())
    .addPrimaryKeyConstraint('_children_pk', ['build', 'chain_id', 'address', 'contract']).execute()
  await s.createTable('_coverage').ifNotExists()
    .addColumn('chain_id', big, (c) => c.notNull()).addColumn('filter', 'text', (c) => c.notNull()).addColumn('from', big, (c) => c.notNull()).addColumn('to', big, (c) => c.notNull())
    .addPrimaryKeyConstraint('_coverage_pk', ['chain_id', 'filter']).execute()
}

function logValues(chainId: number, l: LogRow): unknown[] {
  return [chainId, Number(l.block), l.logIndex, l.blockHash, Number(l.ts), l.txHash, l.address, JSON.stringify(l.topics), l.data]
}
export class LeaseLostError extends Error {}
function conflictError(table: string, e: unknown) {
  return new Error(`insert conflict on ${table}: ${(e as Error).message}`)
}
function lockKey(schema: string) {
  let h = 0n
  for (const c of `evm-indexer:${schema}`) h = (h * 31n + BigInt(c.charCodeAt(0))) & 0x7fffffffffffffffn
  return String(h)
}
function hashStr(s: string) {
  let h = 0
  for (let i = 0; i < s.length; i++) h = (Math.imul(h, 31) + s.charCodeAt(i)) | 0
  return (h >>> 0).toString(16)
}

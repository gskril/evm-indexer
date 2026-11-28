/**
 * Store on top of SQLite (bun:sqlite) or Postgres (Bun.SQL). The engine and
 * handlers only see this class; the backend is chosen from the `database`
 * string (a postgres:// URL, or a SQLite file path).
 *
 * Writes:
 * - Handler writes go to an in-memory unit of work and are flushed, together
 *   with the raw-log cache, block hashes, coverage and the sync cursor, in ONE
 *   batched transaction per chunk. A crash never leaves derived state ahead of
 *   or behind the cursor, and Postgres sees a few large statements per chunk
 *   instead of one round trip per handler call.
 * - Rows read or written stay in an in-memory cache. While a table's cache is
 *   complete (it started empty and nothing has been evicted), a miss means "no
 *   such row" and costs no query, which keeps backfill and rebuilds fast.
 * - Writes in blocks above the finalized block record the previous row in
 *   `_undo`, so a reorg can be reverted exactly.
 *
 * Deployments (several processes may share one database, e.g. during a
 * zero-downtime deploy):
 * - Each instance owns its tables, `<table>__<instance>`, plus its own undo
 *   log, block hashes, factory children and pending (unfinalized) logs. An
 *   instance id is the build hash, with a suffix if another live process
 *   already holds that build's tables (lease + heartbeat in `_builds`).
 * - Readers query plain views, `<table>`, which point at the live instance.
 *   Views are swapped atomically when a new instance reaches the chain head;
 *   the most recently started instance wins, so an old process can't take
 *   them back.
 * - `_logs`, `_coverage` and `_rpc_cache` are shared caches. `_logs` and
 *   `_coverage` only ever hold finalized data, so a reorg seen by one process
 *   never changes what another process reads; unfinalized logs live in
 *   `_pending_logs` and move into `_logs` once finalized.
 */
import { type Backend, PostgresBackend, type Queryable, type Row, SqliteBackend, isPostgresUrl } from './backend.ts'

export type { Row }
export type ColumnType = 'text' | 'hex' | 'bigint' | 'int' | 'bool' | 'json'
export type TableDef = {
  columns: Record<string, ColumnType>
  primaryKey: string | string[]
  indexes?: string[][]
}
export type Schema = Record<string, TableDef>
/** What handlers get as `db`. */
export type Db = Pick<Store, 'find' | 'insert' | 'upsert' | 'update' | 'delete'>

export type LogRow = { block: bigint; logIndex: number; blockHash: string; ts: bigint; txHash: string; address: string; topics: string[]; data: string }
export type CoverageFilter = { key: string; from: bigint; to: bigint }

export type StoreOptions = {
  /** Build hash (schema + config + handler code). */
  buildHash: string
  /** Postgres schema for all tables and views. Default `public`. */
  pgSchema?: string
  /** An instance whose heartbeat is older than this is considered gone. Default 30s. */
  leaseMs?: number
  /** Evict the row cache after a flush when it holds more rows than this. Default 250k. */
  maxCacheRows?: number
  log?: (msg: string) => void
}

const FORMAT = '2'
// bigint columns are fixed-width text in SQLite so ORDER BY / comparisons work
// (INTEGER is only 64-bit; token amounts overflow it). Postgres uses numeric(78,0).
const BIG_WIDTH = 80
function encBig(v: bigint): string {
  if (v < 0n) return '-' + (10n ** BigInt(BIG_WIDTH) + v).toString().padStart(BIG_WIDTH, '0')
  return v.toString().padStart(BIG_WIDTH, '0')
}
function decBig(s: string): bigint {
  if (s.startsWith('-')) return BigInt(s.slice(1)) - 10n ** BigInt(BIG_WIDTH)
  return BigInt(s)
}
const jsonReplacer = (_: string, v: unknown) => (typeof v === 'bigint' ? v.toString() : v)
const PG_TYPE: Record<ColumnType, string> = { text: 'text', hex: 'text', bigint: 'numeric(78,0)', int: 'bigint', bool: 'boolean', json: 'jsonb' }
const PG_CAST: Record<ColumnType, string> = { text: 'text', hex: 'text', bigint: 'numeric', int: 'int8', bool: 'boolean', json: 'text::jsonb' }
const LOG_COLS = ['block', 'log_index', 'block_hash', 'ts', 'tx_hash', 'address', 'topics', 'data']
const LOG_CASTS = ['int8', 'int4', 'text', 'int8', 'text', 'text', 'text', 'text']

type Dirty = { kind: 'insert' | 'upsert' | 'delete'; row: Row | null }

export class Store {
  readonly backend: Backend
  readonly id: string
  currentBlock = 0n
  finalized = 0n
  /** Highest block whose logs (for this instance's filters) are in the shared `_logs` cache. */
  cachedTo?: bigint
  private _liveBuild?: string
  private startedAt = Date.now()
  private heartbeat?: ReturnType<typeof setInterval>
  private pkCols: Record<string, string[]> = {}
  private leaseMs: number
  private maxCacheRows: number
  private log: (msg: string) => void
  // unit of work
  private inUnit = false
  private cache = new Map<string, Map<string, Row | null>>()
  private cacheRows = 0
  private complete = new Set<string>()
  private dirty = new Map<string, Map<string, Dirty>>()
  private undo: unknown[][] = []
  private undoSeen = new Set<string>()
  private logs: LogRow[] = []
  private pending: LogRow[] = []
  private ops: ((q: Queryable) => Promise<void>)[] = []
  private metaWrites = new Map<string, string>()
  private hashWrites = new Map<bigint, string>()

  private constructor(backend: Backend, readonly schema: Schema, id: string, opts: StoreOptions) {
    this.backend = backend
    this.id = id
    this.leaseMs = opts.leaseMs ?? 30_000
    this.maxCacheRows = opts.maxCacheRows ?? 250_000
    this.log = opts.log ?? (() => {})
    for (const [name, def] of Object.entries(schema)) this.pkCols[name] = Array.isArray(def.primaryKey) ? def.primaryKey : [def.primaryKey]
  }

  /** Open the database, create shared tables, and claim an instance (table set) for this build. */
  static async open(database: string, schema: Schema, opts: StoreOptions): Promise<Store> {
    if (!/^[a-z0-9]+$/.test(opts.buildHash)) throw new Error(`invalid build hash ${opts.buildHash}`)
    for (const name of Object.keys(schema)) {
      if (!/^[A-Za-z][A-Za-z0-9_]*$/.test(name) || name.includes('__')) throw new Error(`invalid table name ${name}`)
    }
    const backend: Backend = isPostgresUrl(database) ? new PostgresBackend(database, opts.pgSchema) : new SqliteBackend(database)
    const leaseMs = opts.leaseMs ?? 30_000
    const now = Date.now()
    let store!: Store
    await backend.tx(async (q) => {
      if (backend instanceof PostgresBackend) await q.run(`CREATE SCHEMA IF NOT EXISTS "${backend.schema}"`)
      await createShared(backend, q)
      const fmt = (await q.all(`SELECT value FROM ${backend.name('_meta')} WHERE key = 'format'`))[0]?.value
      if (fmt === undefined) {
        const any = await q.all(`SELECT 1 FROM ${backend.name('_meta')} LIMIT 1`)
        if (any.length > 0) throw new Error('database was created by an older version of this library; use a new database')
        await q.run(`INSERT INTO ${backend.name('_meta')} (key, value) VALUES ('format', ?)`, [FORMAT])
      } else if (fmt !== FORMAT) throw new Error(`unsupported database format ${fmt}`)

      // Claim an instance: reuse this build's tables if no live process holds them (restart /
      // rollback), else take a fresh set (another process with the same build is still running).
      const rows = await q.all(`SELECT id, heartbeat_at FROM ${backend.name('_builds')} WHERE hash = ?`, [opts.buildHash])
      const free = rows.filter((r) => now - Number(r.heartbeat_at) > leaseMs)
      let id: string
      if (free.length > 0) {
        const cursors = await Promise.all(free.map(async (r) => BigInt((await q.all(`SELECT value FROM ${backend.name('_meta')} WHERE key = ?`, [`cursor:${r.id}`]))[0]?.value ?? -1)))
        id = free[cursors.indexOf(cursors.reduce((a, b) => (b > a ? b : a)))]!.id
      } else {
        const taken = new Set(rows.map((r) => r.id))
        id = opts.buildHash
        for (let n = 1; taken.has(id); n++) id = `${opts.buildHash}r${n}`
      }
      store = new Store(backend, schema, id, opts)
      store.startedAt = now
      await q.run(
        `INSERT INTO ${backend.name('_builds')} (id, hash, created_at, started_at, heartbeat_at, tables) VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT (id) DO UPDATE SET started_at = excluded.started_at, heartbeat_at = excluded.heartbeat_at, tables = excluded.tables`,
        [id, opts.buildHash, now, now, now, JSON.stringify(Object.keys(schema))],
      )
      await store.createTables(q)
      for (const t of Object.keys(schema)) {
        if ((await q.all(`SELECT 1 FROM ${store.table(t)} LIMIT 1`)).length === 0) store.complete.add(t)
      }
      const cached = (await q.all(`SELECT value FROM ${backend.name('_meta')} WHERE key = ?`, [`cached_to:${id}`]))[0]?.value
      store.cachedTo = cached === undefined ? undefined : BigInt(cached)
      store._liveBuild = (await q.all(`SELECT value FROM ${backend.name('_meta')} WHERE key = 'live_build'`))[0]?.value
    }, { lock: true })
    store.heartbeat = setInterval(() => void store.beat(), Math.max(1000, Math.floor(leaseMs / 3)))
    store.heartbeat.unref?.()
    return store
  }

  private async createTables(q: Queryable) {
    const pg = this.backend.dialect === 'postgres'
    for (const [name, def] of Object.entries(this.schema)) {
      const cols = Object.entries(def.columns).map(([c, t]) => `"${c}" ${pg ? PG_TYPE[t] : t === 'int' || t === 'bool' ? 'INTEGER' : 'TEXT'}`)
      await q.run(`CREATE TABLE IF NOT EXISTS ${this.table(name)} (${cols.join(', ')}, PRIMARY KEY (${this.pkCols[name]!.map((c) => `"${c}"`).join(', ')}))`)
      for (const idx of def.indexes ?? []) {
        let iname = `${this.phys(name)}_${idx.join('_')}`
        if (iname.length > 60) iname = `${this.phys(name).slice(0, 40)}_${hashStr(iname)}`
        await q.run(`CREATE INDEX IF NOT EXISTS "${iname}" ON ${this.table(name)} (${idx.map((c) => `"${c}"`).join(', ')})`)
      }
    }
  }

  private async beat() {
    try {
      await this.backend.run(`UPDATE ${this.n('_builds')} SET heartbeat_at = ? WHERE id = ?`, [Date.now(), this.id])
      this._liveBuild = (await this.backend.all(`SELECT value FROM ${this.n('_meta')} WHERE key = 'live_build'`))[0]?.value
    } catch (e) {
      this.log(`heartbeat failed: ${(e as Error).message}`)
    }
  }

  /** Give up the lease so the next process with this build can resume these tables immediately. */
  async release() {
    clearInterval(this.heartbeat)
    this.heartbeat = undefined
    await this.backend.run(`UPDATE ${this.n('_builds')} SET heartbeat_at = 0 WHERE id = ?`, [this.id]).catch(() => {})
  }
  async close() {
    await this.release()
    await this.backend.close()
  }

  // ---------- names ----------
  private n(name: string) {
    return this.backend.name(name)
  }
  /** Physical table name backing logical `table` for this instance (unquoted). */
  phys(table: string) {
    return `${table}__${this.id}`
  }
  /** Quoted, qualified physical table for raw SQL. */
  table(table: string) {
    return this.n(this.phys(table))
  }
  /** Quoted, qualified public view for raw SQL. */
  view(table: string) {
    return this.n(table)
  }
  all(sql: string, params?: unknown[]) {
    return this.backend.all(sql, params)
  }
  get liveBuild(): string | undefined {
    return this._liveBuild
  }

  // ---------- meta ----------
  async getMeta(key: string): Promise<string | undefined> {
    return (await this.backend.all(`SELECT value FROM ${this.n('_meta')} WHERE key = ?`, [key]))[0]?.value
  }
  /** Buffered in the current unit of work if one is open, else written immediately. */
  setMeta(key: string, value: string) {
    if (this.inUnit) {
      this.metaWrites.set(key, value)
      return Promise.resolve()
    }
    return this.backend.run(`INSERT INTO ${this.n('_meta')} (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`, [key, value])
  }
  async cursor(): Promise<bigint | undefined> {
    const v = await this.getMeta(`cursor:${this.id}`)
    return v === undefined ? undefined : BigInt(v)
  }
  setCursor(n: bigint) {
    return this.setMeta(`cursor:${this.id}`, String(n))
  }
  setCachedTo(n: bigint) {
    this.cachedTo = n
    return this.setMeta(`cached_to:${this.id}`, String(n))
  }
  private write(op: (q: Queryable) => Promise<void>): Promise<void> {
    if (this.inUnit) {
      this.ops.push(op)
      return Promise.resolve()
    }
    return op(this.backend)
  }

  // ---------- unit of work ----------
  begin() {
    if (this.inUnit) throw new Error('unit of work already open')
    this.inUnit = true
  }
  async commit() {
    if (!this.inUnit) throw new Error('no unit of work open')
    try {
      await this.backend.tx(async (q) => {
        await this.flushRows(q)
        if (this.undo.length) await this.insertMany(q, '_undo', ['build', 'block', 'tbl', 'pk', 'prev'], ['text', 'int8', 'text', 'text', 'text'], this.undo, '')
        if (this.logs.length) await this.insertMany(q, '_logs', LOG_COLS, LOG_CASTS, this.logs.map(logValues), 'ON CONFLICT DO NOTHING')
        if (this.pending.length) await this.insertMany(q, '_pending_logs', ['build', ...LOG_COLS], ['text', ...LOG_CASTS], this.pending.map((l) => [this.id, ...logValues(l)]), 'ON CONFLICT DO NOTHING')
        for (const op of this.ops) await op(q)
        if (this.hashWrites.size) await this.insertMany(q, '_blocks', ['build', 'number', 'hash'], ['text', 'int8', 'text'], [...this.hashWrites].map(([n, h]) => [this.id, Number(n), h]), 'ON CONFLICT (build, number) DO UPDATE SET hash = excluded.hash')
        if (this.metaWrites.size) await this.insertMany(q, '_meta', ['key', 'value'], ['text', 'text'], [...this.metaWrites], 'ON CONFLICT (key) DO UPDATE SET value = excluded.value')
      })
    } catch (e) {
      this.rollback()
      throw e
    }
    this.resetUnit()
    if (this.cacheRows > this.maxCacheRows) this.evict()
  }
  rollback() {
    this.resetUnit()
    // The cache may hold rows from the discarded unit.
    this.evict()
  }
  private resetUnit() {
    this.inUnit = false
    this.dirty.clear()
    this.undo = []
    this.undoSeen.clear()
    this.logs = []
    this.pending = []
    this.ops = []
    this.metaWrites.clear()
    this.hashWrites.clear()
  }
  private evict() {
    this.cache.clear()
    this.cacheRows = 0
    this.complete.clear()
  }

  private async flushRows(q: Queryable) {
    for (const [table, rows] of this.dirty) {
      const cols = Object.keys(this.schema[table]!.columns)
      const casts = cols.map((c) => PG_CAST[this.schema[table]!.columns[c]!])
      const pk = this.pkCols[table]!
      const inserts: unknown[][] = []
      const upserts: unknown[][] = []
      const deletes: Row[] = []
      for (const d of rows.values()) {
        if (d.kind === 'delete') deletes.push(this.enc(table, d.row!))
        else {
          const enc = this.enc(table, d.row!)
          ;(d.kind === 'insert' ? inserts : upserts).push(cols.map((c) => enc[c] ?? null))
        }
      }
      const set = cols.filter((c) => !pk.includes(c)).map((c) => `"${c}" = excluded."${c}"`)
      const onConflict = `ON CONFLICT (${pk.map((c) => `"${c}"`).join(', ')}) DO ${set.length ? `UPDATE SET ${set.join(', ')}` : 'NOTHING'}`
      for (const d of deletes) await q.run(`DELETE FROM ${this.table(table)} WHERE ${pk.map((c) => `"${c}" = ?`).join(' AND ')}`, pk.map((c) => d[c]))
      // Plain INSERT: the primary key enforces insert() semantics without a read per row.
      if (inserts.length) await this.insertMany(q, this.phys(table), cols, casts, inserts, '').catch((e) => { throw conflictError(table, e) })
      if (upserts.length) await this.insertMany(q, this.phys(table), cols, casts, upserts, onConflict)
    }
  }

  private async insertMany(q: Queryable, table: string, cols: string[], casts: string[], rows: unknown[][], suffix: string) {
    if (rows.length === 0) return
    const colList = cols.map((c) => `"${c}"`).join(', ')
    if (this.backend.dialect === 'postgres') {
      // One array parameter per column: constant SQL text (prepared once), ~2-3x faster than multi-row VALUES.
      const arr = casts.map((c, i) => `?::${c.split('::')[0]}[]`)
      const sel = casts.map((c, i) => (c.includes('::') ? `c${i}::${c.split('::')[1]}` : `c${i}`))
      const sql = `INSERT INTO ${this.n(table)} (${colList}) SELECT ${sel.join(', ')} FROM unnest(${arr.join(', ')}) AS u(${cols.map((_, i) => `c${i}`).join(', ')}) ${suffix}`
      for (let i = 0; i < rows.length; i += 50_000) {
        const chunk = rows.slice(i, i + 50_000)
        await q.run(sql, cols.map((_, j) => chunk.map((r) => r[j] ?? null)))
      }
      return
    }
    const tuple = `(${cols.map(() => '?').join(', ')})`
    const per = Math.max(1, Math.floor(30_000 / cols.length))
    for (let i = 0; i < rows.length; i += per) {
      const chunk = rows.slice(i, i + per)
      await q.run(`INSERT INTO ${this.n(table)} (${colList}) VALUES ${chunk.map(() => tuple).join(', ')} ${suffix}`, chunk.flat())
    }
  }

  // ---------- encoding ----------
  private enc(table: string, row: Row): Row {
    const def = this.schema[table]!
    const pg = this.backend.dialect === 'postgres'
    const out: Row = {}
    for (const [c, v] of Object.entries(row)) {
      const t = def.columns[c]
      if (!t) throw new Error(`unknown column ${table}.${c}`)
      out[c] = v === null || v === undefined ? null
        : t === 'bigint' ? (pg ? BigInt(v).toString() : encBig(BigInt(v)))
        : t === 'bool' ? (pg ? !!v : v ? 1 : 0)
        : t === 'json' ? JSON.stringify(v, jsonReplacer)
        : t === 'hex' ? String(v).toLowerCase()
        : t === 'int' ? Number(v)
        : v
    }
    return out
  }
  /** Decode a row as read from the database. */
  decode(table: string, row: Row | null | undefined): Row | undefined {
    if (!row) return undefined
    const def = this.schema[table]
    if (!def) throw new Error(`unknown table ${table}`)
    const out: Row = {}
    for (const [c, v] of Object.entries(row)) {
      const t = def.columns[c]
      out[c] = v === null ? null
        : t === 'bigint' ? (this.backend.dialect === 'postgres' ? BigInt(v) : decBig(v))
        : t === 'bool' ? !!v
        : t === 'json' ? (typeof v === 'string' ? JSON.parse(v) : v)
        : t === 'int' ? Number(v)
        : v
    }
    return out
  }
  /** Normalise a handler-supplied row to what reading it back would return. */
  private norm(table: string, row: Row): Row {
    const def = this.schema[table]
    if (!def) throw new Error(`unknown table ${table}`)
    const out: Row = {}
    for (const [c, v] of Object.entries(row)) {
      const t = def.columns[c]
      if (!t) throw new Error(`unknown column ${table}.${c}`)
      out[c] = v === null || v === undefined ? null
        : t === 'bigint' ? BigInt(v)
        : t === 'bool' ? !!v
        : t === 'json' ? JSON.parse(JSON.stringify(v, jsonReplacer))
        : t === 'hex' ? String(v).toLowerCase()
        : t === 'int' ? Number(v)
        : v
    }
    return out
  }
  private keyOf(table: string, row: Row): { key: string; pk: Row } {
    if (!this.pkCols[table]) throw new Error(`unknown table ${table}`)
    const pk: Row = {}
    for (const c of this.pkCols[table]!) {
      if (row[c] === undefined || row[c] === null) throw new Error(`missing primary key ${table}.${c}`)
      pk[c] = row[c]
    }
    const n = this.norm(table, pk)
    return { key: JSON.stringify(Object.values(n), jsonReplacer), pk: n }
  }

  // ---------- row cache ----------
  private cached(table: string, key: string): Row | null | undefined {
    const t = this.cache.get(table)
    if (t?.has(key)) return t.get(key)!
    return this.complete.has(table) ? null : undefined
  }
  private setCached(table: string, key: string, row: Row | null) {
    let t = this.cache.get(table)
    if (!t) this.cache.set(table, (t = new Map()))
    if (!t.has(key)) this.cacheRows++
    t.set(key, row)
  }
  private async load(table: string, key: string, pk: Row): Promise<Row | null> {
    const hit = this.cached(table, key)
    if (hit !== undefined) return hit
    const enc = this.enc(table, pk)
    const cols = Object.keys(enc)
    const r = (await this.backend.all(`SELECT * FROM ${this.table(table)} WHERE ${cols.map((c) => `"${c}" = ?`).join(' AND ')}`, cols.map((c) => enc[c])))[0]
    const row = r ? this.decode(table, r)! : null
    this.setCached(table, key, row)
    return row
  }
  private put(table: string, key: string, pk: Row, prev: Row | null, next: Row | null, kind: Dirty['kind']) {
    if (!this.inUnit) throw new Error('writes are only allowed inside handlers and setup')
    if (this.currentBlock > this.finalized) {
      const u = `${table}|${key}|${this.currentBlock}`
      if (!this.undoSeen.has(u)) {
        this.undoSeen.add(u)
        this.undo.push([this.id, Number(this.currentBlock), table, JSON.stringify(pk, jsonReplacer), prev ? JSON.stringify(prev, jsonReplacer) : null])
      }
    }
    this.setCached(table, key, next)
    let d = this.dirty.get(table)
    if (!d) this.dirty.set(table, (d = new Map()))
    const was = d.get(key)?.kind
    d.set(key, { kind: kind === 'delete' ? 'delete' : was === 'insert' ? 'insert' : kind, row: next ?? pk })
  }

  // ---------- handler-facing API (logical table names) ----------
  async find(table: string, key: Row): Promise<Row | undefined> {
    const k = this.keyOf(table, key)
    const row = await this.load(table, k.key, k.pk)
    return row ? { ...row } : undefined
  }
  /** Insert a new row. Throws if the primary key exists (checked at flush when not cached). */
  async insert(table: string, row: Row): Promise<void> {
    const k = this.keyOf(table, row)
    const hit = this.cached(table, k.key)
    if (hit) throw conflictError(table, new Error(JSON.stringify(k.pk, jsonReplacer)))
    const next = this.norm(table, row)
    // Not cached: assume absent; the plain INSERT at flush fails the chunk if it isn't.
    this.put(table, k.key, k.pk, null, next, hit === null ? 'upsert' : 'insert')
  }
  /** Insert, or merge `update` (object or fn of existing row) into the existing row. */
  async upsert(table: string, row: Row, update?: Row | ((existing: Row) => Row)): Promise<void> {
    const k = this.keyOf(table, row)
    const prev = await this.load(table, k.key, k.pk)
    const next = prev ? { ...prev, ...this.norm(table, typeof update === 'function' ? update({ ...prev }) : (update ?? row)) } : this.norm(table, row)
    this.put(table, k.key, k.pk, prev, next, 'upsert')
  }
  /** Update an existing row. Returns false (and does nothing) if it doesn't exist. */
  async update(table: string, key: Row, patch: Row | ((existing: Row) => Row)): Promise<boolean> {
    const k = this.keyOf(table, key)
    const prev = await this.load(table, k.key, k.pk)
    if (!prev) return false
    const next = { ...prev, ...this.norm(table, typeof patch === 'function' ? patch({ ...prev }) : patch) }
    this.put(table, k.key, k.pk, prev, next, 'upsert')
    return true
  }
  async delete(table: string, key: Row): Promise<void> {
    const k = this.keyOf(table, key)
    const prev = await this.load(table, k.key, k.pk)
    if (!prev) return
    this.put(table, k.key, k.pk, prev, null, 'delete')
  }

  // ---------- reorg support ----------
  /**
   * Revert this instance's writes in blocks > `block` (newest first), drop its
   * unfinalized data past `block`, and set its cursor to `block`. Shared caches
   * only hold finalized data, so they are untouched.
   */
  async revertTo(block: bigint): Promise<number> {
    const n = Number(block)
    let count = 0
    await this.backend.tx(async (q) => {
      const rows = await q.all(`SELECT tbl, pk, prev FROM ${this.n('_undo')} WHERE build = ? AND block > ? ORDER BY seq DESC`, [this.id, n])
      count = rows.length
      for (const r of rows) {
        const table = r.tbl as string
        if (!this.schema[table]) continue
        const pk = this.enc(table, JSON.parse(r.pk))
        const pkc = Object.keys(pk)
        if (r.prev === null) await q.run(`DELETE FROM ${this.table(table)} WHERE ${pkc.map((c) => `"${c}" = ?`).join(' AND ')}`, pkc.map((c) => pk[c]))
        else {
          const cols = Object.keys(this.schema[table]!.columns)
          const enc = this.enc(table, JSON.parse(r.prev))
          const set = cols.filter((c) => !pkc.includes(c)).map((c) => `"${c}" = excluded."${c}"`)
          const pg = this.backend.dialect === 'postgres'
          const ph = cols.map((c) => (pg ? `?::${PG_CAST[this.schema[table]!.columns[c]!]}` : '?'))
          await q.run(
            `INSERT INTO ${this.table(table)} (${cols.map((c) => `"${c}"`).join(', ')}) VALUES (${ph.join(', ')}) ON CONFLICT (${pkc.map((c) => `"${c}"`).join(', ')}) DO ${set.length ? `UPDATE SET ${set.join(', ')}` : 'NOTHING'}`,
            cols.map((c) => enc[c] ?? null),
          )
        }
      }
      for (const [t, col] of [['_undo', 'block'], ['_pending_logs', 'block'], ['_blocks', 'number'], ['_children', 'block']] as const) {
        await q.run(`DELETE FROM ${this.n(t)} WHERE build = ? AND ${col} > ?`, [this.id, n])
      }
      await q.run(`INSERT INTO ${this.n('_meta')} (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`, [`cursor:${this.id}`, String(block)])
    })
    this.evict()
    return count
  }
  async pruneFinalized(finalized: bigint) {
    await this.backend.run(`DELETE FROM ${this.n('_undo')} WHERE build = ? AND block <= ?`, [this.id, Number(finalized)])
    // Keep the finalized block's own hash as an anchor for parent checks.
    await this.backend.run(`DELETE FROM ${this.n('_blocks')} WHERE build = ? AND number < ?`, [this.id, Number(finalized)])
  }
  putBlockHash(n: bigint, hash: string) {
    if (this.inUnit) {
      this.hashWrites.set(n, hash)
      return Promise.resolve()
    }
    return this.backend.run(`INSERT INTO ${this.n('_blocks')} (build, number, hash) VALUES (?, ?, ?) ON CONFLICT (build, number) DO UPDATE SET hash = excluded.hash`, [this.id, Number(n), hash])
  }
  async getBlockHash(n: bigint): Promise<string | undefined> {
    return (await this.backend.all(`SELECT hash FROM ${this.n('_blocks')} WHERE build = ? AND number = ?`, [this.id, Number(n)]))[0]?.hash
  }
  /** Stored checkpoints at or below `n`, newest first. */
  async checkpointsBelow(n: bigint, limit: number): Promise<{ number: bigint; hash: string }[]> {
    const rows = await this.backend.all(`SELECT number, hash FROM ${this.n('_blocks')} WHERE build = ? AND number <= ? ORDER BY number DESC LIMIT ?`, [this.id, Number(n), limit])
    return rows.map((r) => ({ number: BigInt(r.number), hash: r.hash }))
  }

  // ---------- raw-log cache ----------
  /** Finalized logs go to the shared cache; unfinalized ones to this instance's pending table. */
  putLog(l: LogRow) {
    if (!this.inUnit) throw new Error('putLog outside a unit of work')
    ;(l.block <= this.finalized ? this.logs : this.pending).push(l)
  }
  /** Write finalized logs straight to the shared cache (gap filling). */
  async cacheLogs(logs: LogRow[]) {
    if (logs.length === 0) return
    await this.backend.tx((q) => this.insertMany(q, '_logs', LOG_COLS, LOG_CASTS, logs.map(logValues), 'ON CONFLICT DO NOTHING'))
  }
  /**
   * Move this instance's pending logs up to `upTo` (now finalized) into the
   * shared cache and extend coverage over (cachedTo, upTo].
   */
  async promote(upTo: bigint, filters: CoverageFilter[]) {
    const from = this.cachedTo
    if (from !== undefined && upTo <= from) return
    const cols = LOG_COLS.map((c) => `"${c}"`).join(', ')
    await this.backend.tx(async (q) => {
      await q.run(`INSERT INTO ${this.n('_logs')} (${cols}) SELECT ${cols} FROM ${this.n('_pending_logs')} WHERE build = ? AND block <= ? ON CONFLICT DO NOTHING`, [this.id, Number(upTo)])
      await q.run(`DELETE FROM ${this.n('_pending_logs')} WHERE build = ? AND block <= ?`, [this.id, Number(upTo)])
      if (from !== undefined) await this.coverOp(q, filters, from + 1n, upTo)
      await q.run(`INSERT INTO ${this.n('_meta')} (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`, [`cached_to:${this.id}`, String(upTo)])
    })
    this.cachedTo = upTo
  }
  private rowsToLogs(rows: Row[]) {
    return rows.map((r) => ({ block: BigInt(r.block), logIndex: Number(r.log_index), blockHash: r.block_hash, ts: BigInt(r.ts), txHash: r.tx_hash, address: r.address, topics: JSON.parse(r.topics), data: r.data }) as LogRow)
  }
  async logsBetween(after: bigint, upTo: bigint): Promise<LogRow[]> {
    return this.rowsToLogs(await this.backend.all(`SELECT * FROM ${this.n('_logs')} WHERE block > ? AND block <= ? ORDER BY block, log_index`, [Number(after), Number(upTo)]))
  }
  /** This instance's unfinalized logs up to `upTo`. */
  async pendingLogs(upTo: bigint): Promise<LogRow[]> {
    return this.rowsToLogs(await this.backend.all(`SELECT * FROM ${this.n('_pending_logs')} WHERE build = ? AND block <= ? ORDER BY block, log_index`, [this.id, Number(upTo)]))
  }
  async logsByAddress(address: string, from: bigint, to: bigint): Promise<LogRow[]> {
    return this.rowsToLogs(await this.backend.all(`SELECT * FROM ${this.n('_logs')} WHERE address = ? AND block >= ? AND block <= ? ORDER BY block, log_index`, [address, Number(from), Number(to)]))
  }
  /** Block of the `offset`-th cached log in (after, upTo], for chunking replays. */
  async nthLogBlock(after: bigint, upTo: bigint, offset: number): Promise<bigint | undefined> {
    const r = (await this.backend.all(`SELECT block FROM ${this.n('_logs')} WHERE block > ? AND block <= ? ORDER BY block, log_index LIMIT 1 OFFSET ?`, [Number(after), Number(upTo), offset]))[0]
    return r ? BigInt(r.block) : undefined
  }

  // ---------- rpc cache & children ----------
  async rpcCacheGet(key: string): Promise<string | undefined> {
    return (await this.backend.all(`SELECT result FROM ${this.n('_rpc_cache')} WHERE key = ?`, [key]))[0]?.result
  }
  async rpcCachePut(key: string, result: string) {
    await this.backend.run(`INSERT INTO ${this.n('_rpc_cache')} (key, result) VALUES (?, ?) ON CONFLICT DO NOTHING`, [key, result])
  }
  async putChild(address: string, contract: string, block: bigint) {
    await this.backend.run(`INSERT INTO ${this.n('_children')} (build, address, contract, block) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, [this.id, address.toLowerCase(), contract, Number(block)])
  }
  async children(): Promise<{ address: string; contract: string; block: bigint }[]> {
    return (await this.backend.all(`SELECT address, contract, block FROM ${this.n('_children')} WHERE build = ?`, [this.id])).map((r) => ({ address: r.address, contract: r.contract, block: BigInt(r.block) }))
  }

  // ---------- log-cache coverage ----------
  async getCoverage(filter: string): Promise<{ from: bigint; to: bigint } | undefined> {
    const r = (await this.backend.all(`SELECT "from", "to" FROM ${this.n('_coverage')} WHERE filter = ?`, [filter]))[0]
    return r ? { from: BigInt(r.from), to: BigInt(r.to) } : undefined
  }
  /** Highest block the log cache is complete to for any filter. */
  async maxCoverage(): Promise<bigint | undefined> {
    const r = (await this.backend.all(`SELECT max("to") AS m FROM ${this.n('_coverage')}`))[0]
    return r?.m === null || r?.m === undefined ? undefined : BigInt(r.m)
  }
  /** Record (in the current unit, or now) that the log cache is complete for `filters` over [from, to]. */
  extendCoverage(filters: CoverageFilter[], from: bigint, to: bigint) {
    return this.write((q) => this.coverOp(q, filters, from, to))
  }
  /**
   * Merge [from, to] (clamped to each filter's span) into the coverage table: union with an
   * overlapping/adjacent span; a disjoint span is replaced only by a longer one. One read
   * (row-locked on Postgres) and one write for all filters.
   */
  private async coverOp(q: Queryable, filters: CoverageFilter[], from: bigint, to: bigint) {
    const spans = new Map<string, [bigint, bigint]>()
    for (const f of filters) {
      if (f.from > to || f.to < from) continue
      spans.set(f.key, [f.from > from ? f.from : from, f.to < to ? f.to : to])
    }
    if (spans.size === 0) return
    const keys = [...spans.keys()]
    const lock = this.backend.dialect === 'postgres' ? ' FOR UPDATE' : ''
    const existing = new Map<string, [bigint, bigint]>()
    for (let i = 0; i < keys.length; i += 500) {
      const part = keys.slice(i, i + 500)
      for (const r of await q.all(`SELECT filter, "from", "to" FROM ${this.n('_coverage')} WHERE filter IN (${part.map(() => '?').join(', ')})${lock}`, part)) existing.set(r.filter, [BigInt(r.from), BigInt(r.to)])
    }
    const writes: unknown[][] = []
    for (const [key, [from, to]] of spans) {
      let lo = from, hi = to
      const e = existing.get(key)
      if (e) {
        const [cf, ct] = e
        if (ct >= from - 1n && cf <= to + 1n) { if (cf < lo) lo = cf; if (ct > hi) hi = ct }
        else if (ct - cf >= to - from) continue
        if (lo === cf && hi === ct) continue
      }
      writes.push([key, Number(lo), Number(hi)])
    }
    await this.insertMany(q, '_coverage', ['filter', 'from', 'to'], ['text', 'int8', 'int8'], writes, 'ON CONFLICT (filter) DO UPDATE SET "from" = excluded."from", "to" = excluded."to"')
  }
  async mergeCoverageNow(filters: CoverageFilter[], from: bigint, to: bigint) {
    await this.backend.tx((q) => this.coverOp(q, filters, from, to))
  }

  // ---------- builds & views ----------
  /**
   * Point the public views at this instance's tables, atomically. Refuses (returns
   * false) if a more recently started instance is already live.
   */
  async publish(): Promise<boolean> {
    let ok = false
    await this.backend.tx(async (q) => {
      const meta = async (k: string) => (await q.all(`SELECT value FROM ${this.n('_meta')} WHERE key = ?`, [k]))[0]?.value as string | undefined
      const live = await meta('live_build')
      if (live === this.id) { ok = true; return }
      if (live) {
        const r = (await q.all(`SELECT started_at FROM ${this.n('_builds')} WHERE id = ?`, [live]))[0]
        if (r && Number(r.started_at) > this.startedAt) { this._liveBuild = live; return }
      }
      for (const v of JSON.parse((await meta('views')) ?? '[]') as string[]) await q.run(`DROP VIEW IF EXISTS ${this.n(v)}`)
      for (const t of Object.keys(this.schema)) await q.run(`CREATE VIEW ${this.n(t)} AS SELECT * FROM ${this.table(t)}`)
      const set = `INSERT INTO ${this.n('_meta')} (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`
      await q.run(set, ['views', JSON.stringify(Object.keys(this.schema))])
      await q.run(set, ['live_build', this.id])
      ok = true
    }, { lock: true })
    if (ok) this._liveBuild = this.id
    return ok
  }
  async builds(): Promise<{ id: string; hash: string; startedAt: number; heartbeatAt: number; cursor?: bigint }[]> {
    const rows = await this.backend.all(`SELECT id, hash, started_at, heartbeat_at FROM ${this.n('_builds')} ORDER BY started_at DESC`)
    return Promise.all(rows.map(async (r) => {
      const c = await this.getMeta(`cursor:${r.id}`)
      return { id: r.id, hash: r.hash, startedAt: Number(r.started_at), heartbeatAt: Number(r.heartbeat_at), cursor: c === undefined ? undefined : BigInt(c) }
    }))
  }
  /** Drop an instance's tables and bookkeeping. Never this one, the live one, or one held by a running process. */
  async dropBuild(id: string) {
    await this.backend.tx(async (q) => {
      const live = (await q.all(`SELECT value FROM ${this.n('_meta')} WHERE key = 'live_build'`))[0]?.value
      if (id === this.id || id === live) throw new Error(`refusing to drop active build ${id}`)
      const row = (await q.all(`SELECT tables, heartbeat_at FROM ${this.n('_builds')} WHERE id = ?`, [id]))[0]
      if (row && Date.now() - Number(row.heartbeat_at) <= this.leaseMs) throw new Error(`refusing to drop build ${id}: held by a running process`)
      for (const t of row ? (JSON.parse(row.tables) as string[]) : []) await q.run(`DROP TABLE IF EXISTS ${this.n(`${t}__${id}`)}`)
      for (const t of ['_undo', '_pending_logs', '_blocks', '_children']) await q.run(`DELETE FROM ${this.n(t)} WHERE build = ?`, [id])
      await q.run(`DELETE FROM ${this.n('_meta')} WHERE key IN (?, ?)`, [`cursor:${id}`, `cached_to:${id}`])
      await q.run(`DELETE FROM ${this.n('_builds')} WHERE id = ?`, [id])
    }, { lock: true })
  }
  /** Keep the live instance, this one, any held by a running process, and the `keep` most recent others. */
  async pruneBuilds(keep: number): Promise<string[]> {
    const now = Date.now()
    const others = (await this.builds()).filter((b) => b.id !== this.id && b.id !== this._liveBuild && now - b.heartbeatAt > this.leaseMs)
    const dropped = others.slice(keep).map((b) => b.id)
    for (const id of dropped) await this.dropBuild(id)
    return dropped
  }
  /** Empty this instance's tables (for reindex). */
  async truncate() {
    await this.backend.tx(async (q) => {
      for (const t of Object.keys(this.schema)) await q.run(`DELETE FROM ${this.table(t)}`)
      await q.run(`DELETE FROM ${this.n('_undo')} WHERE build = ?`, [this.id])
    })
    this.evict()
    for (const t of Object.keys(this.schema)) this.complete.add(t)
  }
  /** Cheap liveness probe for /health. */
  async ping() {
    await this.backend.all('SELECT 1')
  }
}

async function createShared(b: Backend, q: Queryable) {
  const pg = b.dialect === 'postgres'
  const n = (x: string) => b.name(x)
  const logCols = 'block BIGINT NOT NULL, log_index INTEGER NOT NULL, block_hash TEXT NOT NULL, ts BIGINT NOT NULL, tx_hash TEXT NOT NULL, address TEXT NOT NULL, topics TEXT NOT NULL, data TEXT NOT NULL'
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_meta')} (key TEXT PRIMARY KEY, value TEXT NOT NULL)`)
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_builds')} (id TEXT PRIMARY KEY, hash TEXT NOT NULL, created_at BIGINT NOT NULL, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, tables TEXT NOT NULL)`)
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_undo')} (seq ${pg ? 'BIGSERIAL PRIMARY KEY' : 'INTEGER PRIMARY KEY AUTOINCREMENT'}, build TEXT NOT NULL, block BIGINT NOT NULL, tbl TEXT NOT NULL, pk TEXT NOT NULL, prev TEXT)`)
  await q.run(`CREATE INDEX IF NOT EXISTS "_undo_build_block" ON ${n('_undo')} (build, block)`)
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_blocks')} (build TEXT NOT NULL, number BIGINT NOT NULL, hash TEXT NOT NULL, PRIMARY KEY (build, number))`)
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_logs')} (${logCols}, PRIMARY KEY (block, log_index))`)
  await q.run(`CREATE INDEX IF NOT EXISTS "_logs_address_block" ON ${n('_logs')} (address, block)`)
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_pending_logs')} (build TEXT NOT NULL, ${logCols}, PRIMARY KEY (build, block, log_index))`)
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_rpc_cache')} (key TEXT PRIMARY KEY, result TEXT NOT NULL)`)
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_children')} (build TEXT NOT NULL, address TEXT NOT NULL, contract TEXT NOT NULL, block BIGINT NOT NULL, PRIMARY KEY (build, address, contract))`)
  await q.run(`CREATE TABLE IF NOT EXISTS ${n('_coverage')} (filter TEXT PRIMARY KEY, "from" BIGINT NOT NULL, "to" BIGINT NOT NULL)`)
}

function logValues(l: LogRow): unknown[] {
  return [Number(l.block), l.logIndex, l.blockHash, Number(l.ts), l.txHash, l.address, JSON.stringify(l.topics), l.data]
}
function conflictError(table: string, e: unknown) {
  return new Error(`insert conflict on ${table}: ${(e as Error).message}`)
}
function hashStr(s: string) {
  let h = 0
  for (let i = 0; i < s.length; i++) h = (Math.imul(h, 31) + s.charCodeAt(i)) | 0
  return (h >>> 0).toString(16)
}

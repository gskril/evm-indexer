/**
 * Kysely dialects on Bun's built-in drivers: bun:sqlite and Bun.SQL (Postgres).
 * No extra runtime dependencies.
 */
import { Database } from 'bun:sqlite'
import { SQL } from 'bun'
import {
  type CompiledQuery,
  type DatabaseConnection,
  type Dialect,
  type Driver,
  type Kysely,
  PostgresAdapter,
  PostgresIntrospector,
  PostgresQueryCompiler,
  type QueryResult,
  SqliteAdapter,
  SqliteIntrospector,
  SqliteQueryCompiler,
  type TransactionSettings,
} from 'kysely'

/** Serialises async critical sections within this process. */
export class Mutex {
  private tail: Promise<void> = Promise.resolve()
  lock(): Promise<() => void> {
    let release!: () => void
    const next = new Promise<void>((r) => (release = r))
    const prev = this.tail
    this.tail = prev.then(() => next)
    return prev.then(() => release)
  }
  async run<T>(fn: () => Promise<T>): Promise<T> {
    const release = await this.lock()
    try {
      return await fn()
    } finally {
      release()
    }
  }
}

// ---------------------------------------------------------------- SQLite

// bun:sqlite waits for file locks synchronously, which would freeze the event loop if two
// connections to one file in this process waited on each other. One mutex per file instead.
const fileMutexes = new Map<string, Mutex>()

class BunSqliteConnection implements DatabaseConnection {
  private stmts = new Map<string, ReturnType<Database['prepare']>>()
  constructor(readonly db: Database) {}
  private clearStatements() {
    for (const st of this.stmts.values()) st.finalize()
    this.stmts.clear()
  }
  close() {
    this.clearStatements()
    this.db.close()
  }
  async executeQuery<R>(q: CompiledQuery): Promise<QueryResult<R>> {
    // Bulk inserts can have thousands of parameters and distinct SQL for each row count.
    // Finalize large statements promptly to release their native allocations and bindings.
    const reuse = q.parameters.length <= 200
    let stmt = reuse ? this.stmts.get(q.sql) : undefined
    if (!stmt) {
      stmt = this.db.prepare(q.sql)
      if (reuse) {
        if (this.stmts.size >= 500) this.clearStatements()
        this.stmts.set(q.sql, stmt)
      }
    }
    try {
      const params = q.parameters.map((p) => (typeof p === 'boolean' ? (p ? 1 : 0) : p)) as any[]
      if (stmt.columnNames.length > 0) return { rows: stmt.all(...params) as R[] }
      const r = stmt.run(...params)
      // DDL can invalidate cached statements.
      if (/^\s*(create|drop|alter)\b/i.test(q.sql)) this.clearStatements()
      return { rows: [], numAffectedRows: BigInt(r.changes), insertId: BigInt(r.lastInsertRowid) }
    } finally {
      if (!reuse) stmt.finalize()
    }
  }
  // biome-ignore lint/correctness/useYield: streaming is not supported
  async *streamQuery(): AsyncIterableIterator<QueryResult<never>> {
    throw new Error('streaming is not supported')
  }
}

class BunSqliteDriver implements Driver {
  private conn?: BunSqliteConnection
  private mutex: Mutex
  private release?: () => void
  constructor(private path: string) {
    const shared = path !== ':memory:' && path !== ''
    this.mutex = shared ? (fileMutexes.get(path) ?? fileMutexes.set(path, new Mutex()).get(path)!) : new Mutex()
  }
  async init() {
    const db = new Database(this.path, { create: true })
    db.run('PRAGMA journal_mode = WAL')
    db.run('PRAGMA synchronous = NORMAL')
    db.run('PRAGMA busy_timeout = 5000')
    this.conn = new BunSqliteConnection(db)
  }
  async acquireConnection() {
    this.release = await this.mutex.lock()
    return this.conn!
  }
  async beginTransaction(c: DatabaseConnection, settings: TransactionSettings = {}) {
    // IMMEDIATE takes the write lock up front, so two processes never deadlock upgrading. A read-only
    // transaction (e.g. an API reading the views) starts DEFERRED: a WAL snapshot, without the lock.
    const sql = settings.accessMode === 'read only' ? 'BEGIN DEFERRED' : 'BEGIN IMMEDIATE'
    await c.executeQuery({ sql, parameters: [], query: undefined as never, queryId: undefined as never })
  }
  async commitTransaction(c: DatabaseConnection) {
    await c.executeQuery({ sql: 'COMMIT', parameters: [], query: undefined as never, queryId: undefined as never })
  }
  async rollbackTransaction(c: DatabaseConnection) {
    if ((c as BunSqliteConnection).db.inTransaction) await c.executeQuery({ sql: 'ROLLBACK', parameters: [], query: undefined as never, queryId: undefined as never })
  }
  async releaseConnection() {
    const r = this.release
    this.release = undefined
    r?.()
  }
  async destroy() {
    this.conn?.close()
  }
}

export class BunSqliteDialect implements Dialect {
  constructor(private path: string) {}
  createAdapter() { return new SqliteAdapter() }
  createDriver() { return new BunSqliteDriver(this.path) }
  createIntrospector(db: Kysely<any>) { return new SqliteIntrospector(db) }
  createQueryCompiler() { return new SqliteQueryCompiler() }
}

// ---------------------------------------------------------------- Postgres

/**
 * A Postgres array literal (`{"a","b",NULL}`) for a one-dimensional array of scalars. Every
 * element is quoted, with `"` and `\` escaped.
 */
export function pgArrayLiteral(values: readonly unknown[]): string {
  const items = values.map((v) => {
    if (v === null || v === undefined) return 'NULL'
    if (typeof v === 'object') throw new Error('pgArrayLiteral: only arrays of strings, numbers, bigints and booleans are supported')
    return `"${String(v).replace(/[\\"]/g, '\\$&')}"`
  })
  return `{${items.join(',')}}`
}

const INT8_MIN = -(2n ** 63n)
const INT8_MAX = 2n ** 63n - 1n

/**
 * Bun before 1.4 encodes some parameters in ways Postgres rejects: a JS array is sent as
 * `a,b` (so every `unnest($1::numeric[])` bulk insert failed), and a bigint is always bound as
 * int8 (so a uint256 compared with a numeric column overflowed). On those versions, arrays are
 * sent as array literals and out-of-range bigints as decimal strings. Bun 1.4+ encodes both
 * correctly (arrays by the parameter's type, bigints as int8 or numeric by size), so its
 * parameters are passed through unchanged.
 */
export function legacyPgParam(p: unknown): unknown {
  if (Array.isArray(p)) return pgArrayLiteral(p)
  if (typeof p === 'bigint' && (p < INT8_MIN || p > INT8_MAX)) return p.toString()
  return p
}
const LEGACY_PARAMS = !Bun.semver.satisfies(Bun.version, '>=1.4.0')

class BunPgConnection implements DatabaseConnection {
  private reserved?: Awaited<ReturnType<SQL['reserve']>>
  constructor(private pool: SQL) {}
  private get target(): { unsafe: SQL['unsafe'] } {
    return this.reserved ?? this.pool
  }
  async executeQuery<R>(q: CompiledQuery): Promise<QueryResult<R>> {
    const params = LEGACY_PARAMS ? q.parameters.map(legacyPgParam) : q.parameters
    const res: any = await this.target.unsafe(q.sql, params as any[])
    const rows = [...res] as R[]
    const affected = res.affectedRows ?? res.count
    return { rows, numAffectedRows: affected === undefined || affected === null ? undefined : BigInt(affected) }
  }
  async begin(begin = 'BEGIN') {
    const r = await this.pool.reserve()
    try {
      await r.unsafe(begin)
    } catch (e) {
      // Kysely won't call rollback for a transaction that never started; give the connection back.
      r.release()
      throw e
    }
    this.reserved = r
  }
  async end(sql: 'COMMIT' | 'ROLLBACK') {
    const r = this.reserved
    if (!r) return
    try {
      await r.unsafe(sql)
    } finally {
      this.reserved = undefined
      r.release()
    }
  }
  // biome-ignore lint/correctness/useYield: streaming is not supported
  async *streamQuery(): AsyncIterableIterator<QueryResult<never>> {
    throw new Error('streaming is not supported')
  }
}

class BunPgDriver implements Driver {
  readonly pool: SQL
  constructor(url: string, opts: PgPoolOptions) {
    this.pool = new SQL({ url, max: opts.max ?? 10, idleTimeout: opts.idleTimeout ?? 300, maxLifetime: opts.maxLifetime ?? 3600 })
  }
  async init() {}
  // Plain queries share the pool; a transaction reserves one connection until it ends.
  async acquireConnection() { return new BunPgConnection(this.pool) }
  async beginTransaction(c: DatabaseConnection, settings: TransactionSettings = {}) {
    let begin = 'BEGIN'
    if (settings.isolationLevel) begin += ` ISOLATION LEVEL ${settings.isolationLevel.toUpperCase()}`
    if (settings.accessMode) begin += ` ${settings.accessMode.toUpperCase()}`
    await (c as BunPgConnection).begin(begin)
  }
  async commitTransaction(c: DatabaseConnection) { await (c as BunPgConnection).end('COMMIT') }
  async rollbackTransaction(c: DatabaseConnection) { await (c as BunPgConnection).end('ROLLBACK') }
  async releaseConnection() {}
  async destroy() { await this.pool.close() }
}

/**
 * Pool settings. Connections are recycled so the server processes behind them can't accumulate
 * memory (cached query plans, catalog caches) over months of uptime: an idle connection closes
 * after `idleTimeout` seconds and every connection is replaced after `maxLifetime` seconds (a busy
 * one finishes its transaction first). The library keeps no per-session state, so this is safe.
 */
export type PgPoolOptions = { max?: number; idleTimeout?: number; maxLifetime?: number }

export class BunPostgresDialect implements Dialect {
  /** Defaults: `max` 10, `idleTimeout` 300 s, `maxLifetime` 3600 s (0 disables either). */
  constructor(private url: string, private opts: PgPoolOptions = {}) {}
  createAdapter() { return new PostgresAdapter() }
  createDriver() { return new BunPgDriver(this.url, this.opts) }
  createIntrospector(db: Kysely<any>) { return new PostgresIntrospector(db) }
  createQueryCompiler() { return new PostgresQueryCompiler() }
}

export function isPostgresUrl(s: string) {
  return /^postgres(ql)?:\/\//.test(s)
}

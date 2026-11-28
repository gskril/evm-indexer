/**
 * Minimal async SQL backends. SQL is written with `?` placeholders and the
 * ON CONFLICT upsert syntax, which both SQLite (>= 3.24) and Postgres accept;
 * the Postgres backend rewrites `?` to `$n` and qualifies names with a schema.
 */
import { Database } from 'bun:sqlite'
import { SQL } from 'bun'

export type Row = Record<string, any>
export type Queryable = {
  all(sql: string, params?: unknown[]): Promise<Row[]>
  run(sql: string, params?: unknown[]): Promise<void>
}
export interface Backend extends Queryable {
  readonly dialect: 'sqlite' | 'postgres'
  /** Quoted (and for Postgres schema-qualified) identifier. */
  name(n: string): string
  /** Run `fn` in a transaction. `lock` takes a cross-process lock first (advisory lock on Postgres). */
  tx<T>(fn: (q: Queryable) => Promise<T>, opts?: { lock?: boolean }): Promise<T>
  close(): Promise<void>
}

/** Serialises async critical sections within this process. */
class Mutex {
  private tail = Promise.resolve()
  run<T>(fn: () => Promise<T>): Promise<T> {
    const r = this.tail.then(fn)
    this.tail = r.then(() => {}, () => {})
    return r
  }
}

// bun:sqlite waits for locks synchronously, so two connections to one file in the same
// process would block each other's event loop. Writes to a file share one mutex per process.
const fileMutexes = new Map<string, Mutex>()

export class SqliteBackend implements Backend {
  readonly dialect = 'sqlite'
  readonly db: Database
  private stmts = new Map<string, ReturnType<Database['prepare']>>()
  private mutex: Mutex
  private inner: Queryable

  constructor(path: string) {
    const key = path === ':memory:' || path === '' ? Symbol() : path
    this.mutex = typeof key === 'string' ? (fileMutexes.get(key) ?? fileMutexes.set(key, new Mutex()).get(key)!) : new Mutex()
    this.inner = { all: (s, p) => this.allNow(s, p), run: (s, p) => this.runNow(s, p) }
    this.db = new Database(path, { create: true })
    this.db.run('PRAGMA journal_mode = WAL')
    this.db.run('PRAGMA synchronous = NORMAL')
    this.db.run('PRAGMA busy_timeout = 5000')
  }
  name(n: string) {
    return `"${n}"`
  }
  private stmt(sql: string) {
    let s = this.stmts.get(sql)
    if (!s) {
      s = this.db.prepare(sql)
      // DDL invalidates nothing we rely on, but keep the cache bounded.
      if (this.stmts.size > 500) this.stmts.clear()
      this.stmts.set(sql, s)
    }
    return s
  }
  private async allNow(sql: string, params: unknown[] = []) {
    return this.stmt(sql).all(...(params as any[])) as Row[]
  }
  private async runNow(sql: string, params: unknown[] = []) {
    if (params.length === 0 && /^\s*(CREATE|DROP|ALTER)/i.test(sql)) {
      this.stmts.clear() // schema change: prepared statements may be stale
      this.db.run(sql)
    } else this.stmt(sql).run(...(params as any[]))
  }
  /** Reads don't block in WAL mode. */
  all(sql: string, params: unknown[] = []) {
    return this.allNow(sql, params)
  }
  run(sql: string, params: unknown[] = []) {
    return this.mutex.run(() => this.runNow(sql, params))
  }
  tx<T>(fn: (q: Queryable) => Promise<T>): Promise<T> {
    return this.mutex.run(async () => {
      // IMMEDIATE takes the write lock up front: serialises against other processes on the same file.
      this.db.run('BEGIN IMMEDIATE')
      try {
        const r = await fn(this.inner)
        this.db.run('COMMIT')
        return r
      } catch (e) {
        if (this.db.inTransaction) this.db.run('ROLLBACK')
        throw e
      }
    })
  }
  async close() {
    this.db.close()
  }
}

export class PostgresBackend implements Backend {
  readonly dialect = 'postgres'
  readonly sql: SQL
  private lockKey: bigint
  private mutex = new Mutex()

  constructor(url: string, readonly schema = 'public', opts: { max?: number } = {}) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(schema)) throw new Error(`invalid schema name ${schema}`)
    this.sql = new SQL({ url, max: opts.max ?? 10 })
    // Advisory lock key, unique per schema.
    let h = 0n
    for (const c of `evm-indexer:${schema}`) h = (h * 31n + BigInt(c.charCodeAt(0))) & 0x7fffffffffffffffn
    this.lockKey = h
  }
  name(n: string) {
    return `"${this.schema}"."${n}"`
  }
  private conv(sql: string) {
    let i = 0
    return sql.replace(/\?/g, () => `$${++i}`)
  }
  private wrap(q: { unsafe: SQL['unsafe'] }): Queryable {
    return {
      all: async (s, p = []) => (await q.unsafe(this.conv(s), p as any[])) as Row[],
      run: async (s, p = []) => { await q.unsafe(this.conv(s), p as any[]) },
    }
  }
  all(sql: string, params: unknown[] = []) {
    return this.wrap(this.sql).all(sql, params)
  }
  run(sql: string, params: unknown[] = []) {
    return this.wrap(this.sql).run(sql, params)
  }
  tx<T>(fn: (q: Queryable) => Promise<T>, opts: { lock?: boolean } = {}): Promise<T> {
    return this.mutex.run(() =>
      this.sql.begin(async (tx) => {
        const q = this.wrap(tx)
        if (opts.lock) await q.run(`SELECT pg_advisory_xact_lock(${this.lockKey})`)
        return fn(q)
      }) as Promise<T>,
    )
  }
  async close() {
    await this.sql.close()
  }
}

export function isPostgresUrl(s: string) {
  return /^postgres(ql)?:\/\//.test(s)
}

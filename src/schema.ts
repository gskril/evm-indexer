/**
 * Schema definition, row types and the read-side Kysely integration.
 *
 * This module has no Bun or database imports, so an API (Node, Next.js, Bun)
 * can import the indexer's schema file and get fully typed queries:
 *
 *   import { Kysely, PostgresDialect } from 'kysely'
 *   import { type Database, IndexerPlugin } from '@gregskril/evm-indexer/schema'
 *   import { schema } from './indexer/schema'
 *
 *   const db = new Kysely<Database<typeof schema>>({ dialect, plugins: [new IndexerPlugin(schema)] }) // { dialect: 'sqlite' } for SQLite
 *   const top = await db.selectFrom('account').selectAll().orderBy('votes', 'desc').limit(10).execute()
 *   //    ^? { address: `0x${string}`; delegate: `0x${string}` | null; votes: bigint }[]
 */
import type { ColumnKind } from './plugin.ts'

export type { ColumnKind }
type Hex = `0x${string}`

/** A column definition. `T` is the JS type, `N` whether it is NOT NULL, `P` whether it is (part of) the primary key. */
export class Column<K extends ColumnKind = ColumnKind, T = unknown, N extends boolean = boolean, P extends boolean = boolean> {
  declare readonly _type: T
  constructor(
    readonly kind: K,
    readonly isNotNull: N,
    readonly isPrimaryKey: P,
    readonly isShort = false,
  ) {}
  /** Column may not be NULL: required on insert, never null when read. */
  notNull(): Column<K, T, true, P> {
    return new Column(this.kind, true, this.isPrimaryKey, this.isShort)
  }
  /** Primary key (implies notNull). For composite keys use `table(cols, { primaryKey: [...] })`. */
  primaryKey(): Column<K, T, true, true> {
    return new Column(this.kind, true, true, this.isShort)
  }
  /**
   * Values always stay well under 1 KB (addresses, hashes, symbols), so on Postgres `indexes` on this
   * text or hex column are btrees, not hash indexes. A hash index is much slower to build and update
   * when many rows share a value (an owner, a parent node). A value over about 2.7 KB fails the write.
   * Only the index type changes, not the data, so adding it doesn't change the build id.
   */
  short(): Column<K, T, N, P> {
    if (this.kind !== 'text' && this.kind !== 'hex') throw new Error(`short() is for text and hex columns, not ${this.kind}`)
    return new Column(this.kind, this.isNotNull, this.isPrimaryKey, true)
  }
}

/** Column builders. */
export const t = {
  text: () => new Column<'text', string, false, false>('text', false, false),
  /** Lower-cased `0x…` string (addresses, hashes, calldata). */
  hex: () => new Column<'hex', Hex, false, false>('hex', false, false),
  /** Arbitrary-size integer (uint256-safe): numeric(78,0) on Postgres, fixed-width text on SQLite. */
  bigint: () => new Column<'bigint', bigint, false, false>('bigint', false, false),
  /** JS number (safe integer range): bigint on Postgres, INTEGER on SQLite. */
  int: () => new Column<'int', number, false, false>('int', false, false),
  bool: () => new Column<'bool', boolean, false, false>('bool', false, false),
  /** JSON value (bigints are stored as decimal strings). Pass the shape as a type argument. */
  json: <T = unknown>() => new Column<'json', T, false, false>('json', false, false),
}

export type Columns = Record<string, Column<any, any, any, any>>

export class Table<C extends Columns = Columns, PK extends keyof C & string = keyof C & string> {
  declare readonly _pk: PK
  readonly primaryKey: PK[]
  constructor(
    readonly columns: C,
    primaryKey: readonly PK[],
    // string[][] (not keyof C) keeps Table covariant in C, so specific tables fit `Schema`.
    readonly indexes: string[][],
  ) {
    this.primaryKey = [...primaryKey]
  }
}

type PkColumns<C extends Columns> = { [K in keyof C]: C[K] extends Column<any, any, any, true> ? K : never }[keyof C] & string

/**
 * Define a table. Mark the primary key with `.primaryKey()` on a column, or pass
 * `{ primaryKey: ['a', 'b'] }` for a composite key.
 */
export function table<C extends Columns, const P extends readonly (keyof C & string)[] = []>(
  columns: C,
  opts: { primaryKey?: P; indexes?: (keyof C & string)[][] } = {},
): Table<C, P extends readonly [] ? PkColumns<C> : P[number]> {
  const fromCols = Object.entries(columns).filter(([, c]) => c.isPrimaryKey).map(([n]) => n)
  const pk = opts.primaryKey?.length ? [...opts.primaryKey] : fromCols
  if (pk.length === 0) throw new Error(`table has no primary key (columns: ${Object.keys(columns).join(', ')})`)
  if (opts.primaryKey?.length && fromCols.length) throw new Error('use either column.primaryKey() or the primaryKey option, not both')
  for (const c of pk) if (!columns[c]) throw new Error(`primary key column ${c} is not defined`)
  // jsonb normalizes values (key order, whitespace), so a JSON key wouldn't round-trip for lookups.
  for (const c of pk) if (columns[c]!.kind === 'json') throw new Error(`primary key column ${c} can't be json; use text, hex, int, bigint or bool`)
  const cols = { ...columns } as Columns
  for (const c of pk) cols[c] = new Column(cols[c]!.kind, true, true, cols[c]!.isShort)
  return new Table(cols as C, pk as any, opts.indexes ?? [])
}

export type Schema = Record<string, Table<Columns, string>>

// ---------------------------------------------------------------- row types

type Simplify<T> = { [K in keyof T]: T[K] } & {}
type ColType<C> = C extends Column<any, infer T, infer N, any> ? (N extends true ? T : T | null) : never
type ColumnsOf<Tb> = Tb extends Table<infer C, any> ? C : never
type PkOf<Tb> = Tb extends Table<any, infer P> ? P : never
/** Columns that are NOT NULL: marked notNull/primaryKey, or listed in a composite primary key. */
type RequiredKeys<Tb> = { [K in keyof ColumnsOf<Tb>]: K extends PkOf<Tb> ? K : ColumnsOf<Tb>[K] extends Column<any, any, true, any> ? K : never }[keyof ColumnsOf<Tb>]
type Val<Tb, K extends keyof ColumnsOf<Tb>> = K extends RequiredKeys<Tb> ? NonNullable<ColType<ColumnsOf<Tb>[K]>> : ColType<ColumnsOf<Tb>[K]>

/** A row as read back. */
export type Row<Tb> = Simplify<{ [K in keyof ColumnsOf<Tb>]: Val<Tb, K> }>
/** A row for insert: NOT NULL columns required, others optional. */
export type Insert<Tb> = Simplify<{ [K in RequiredKeys<Tb>]: Val<Tb, K> } & { [K in Exclude<keyof ColumnsOf<Tb>, RequiredKeys<Tb>>]?: Val<Tb, K> }>
/** Primary-key lookup object. */
export type Key<Tb> = Simplify<{ [K in PkOf<Tb>]: Val<Tb, K> }>
/** Partial update (primary key columns can't change). */
export type Patch<Tb> = Simplify<{ [K in Exclude<keyof ColumnsOf<Tb>, PkOf<Tb>>]?: Val<Tb, K> }>

/** Kysely database type for the public views. */
export type Database<S extends Schema> = { [T in keyof S]: Row<S[T]> }

// ---------------------------------------------------------------- codecs & read-side plugin

export { BIG_WIDTH, decodeBigint, decodeValue, encodeSqliteBigint, IndexerPlugin, type Dialect } from './plugin.ts'
export { readSnapshot, readSyncStatus, type SyncStatus, type ChainSyncStatus } from './sync-status.ts'
export const jsonReplacer = (_: string, v: unknown) => (typeof v === 'bigint' ? v.toString() : v)

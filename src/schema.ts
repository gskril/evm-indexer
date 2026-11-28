/**
 * Schema definition, row types and the read-side Kysely integration.
 *
 * This module has no Bun or database imports, so an API (Node, Next.js, Bun)
 * can import the indexer's schema file and get fully typed queries:
 *
 *   import { Kysely, PostgresDialect } from 'kysely'
 *   import { type Database, IndexerPlugin } from 'evm-indexer/schema'
 *   import { schema } from './indexer/schema'
 *
 *   const db = new Kysely<Database<typeof schema>>({ dialect, plugins: [new IndexerPlugin(schema)] })
 *   const top = await db.selectFrom('account').selectAll().orderBy('votes', 'desc').limit(10).execute()
 *   //    ^? { address: `0x${string}`; delegate: `0x${string}` | null; votes: bigint }[]
 */
import type {
  KyselyPlugin,
  PluginTransformQueryArgs,
  PluginTransformResultArgs,
  QueryResult,
  RootOperationNode,
  UnknownRow,
} from 'kysely'

export type ColumnKind = 'text' | 'hex' | 'bigint' | 'int' | 'bool' | 'json'
type Hex = `0x${string}`

/** A column definition. `T` is the JS type, `N` whether it is NOT NULL, `P` whether it is (part of) the primary key. */
export class Column<K extends ColumnKind = ColumnKind, T = unknown, N extends boolean = boolean, P extends boolean = boolean> {
  declare readonly _type: T
  constructor(
    readonly kind: K,
    readonly isNotNull: N,
    readonly isPrimaryKey: P,
  ) {}
  /** Column may not be NULL: required on insert, never null when read. */
  notNull(): Column<K, T, true, P> {
    return new Column(this.kind, true, this.isPrimaryKey)
  }
  /** Primary key (implies notNull). For composite keys use `table(cols, { primaryKey: [...] })`. */
  primaryKey(): Column<K, T, true, true> {
    return new Column(this.kind, true, true)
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
  const cols = { ...columns } as Columns
  for (const c of pk) cols[c] = new Column(cols[c]!.kind, true, true)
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

// ---------------------------------------------------------------- value codecs

// SQLite keeps bigint columns as fixed-width text so ORDER BY / comparisons work (INTEGER is 64-bit).
export const BIG_WIDTH = 80
const BIG_MOD = 10n ** BigInt(BIG_WIDTH)
export function encodeSqliteBigint(v: bigint): string {
  return v < 0n ? '-' + (BIG_MOD + v).toString().padStart(BIG_WIDTH, '0') : v.toString().padStart(BIG_WIDTH, '0')
}
/** Decode a bigint column value from either backend (Postgres numeric string, or SQLite fixed-width text). */
export function decodeBigint(v: unknown): bigint {
  if (typeof v === 'bigint') return v
  if (typeof v === 'number') return BigInt(v)
  const s = String(v)
  if (s.length === BIG_WIDTH + 1 && s.startsWith('-')) return BigInt(s.slice(1)) - BIG_MOD
  return BigInt(s)
}
export const jsonReplacer = (_: string, v: unknown) => (typeof v === 'bigint' ? v.toString() : v)

/** Decode a value read from either backend into its JS type. */
export function decodeValue(kind: ColumnKind, v: unknown): unknown {
  if (v === null || v === undefined) return null
  switch (kind) {
    case 'bigint': return decodeBigint(v)
    case 'int': return Number(v)
    case 'bool': return v === true || v === 1 || v === '1' || v === 't' || v === 'true'
    case 'json': return typeof v === 'string' ? JSON.parse(v) : v
    default: return v
  }
}

// ---------------------------------------------------------------- read-side Kysely plugin

type KindMap = Record<string, Record<string, ColumnKind>>
const kindMap = (schema: Schema | KindMap): KindMap =>
  Object.fromEntries(Object.entries(schema).map(([t, def]) => [t, def instanceof Table ? Object.fromEntries(Object.entries((def as Table).columns).map(([c, col]) => [c, col.kind])) : def]))

function collectTables(node: unknown, out: Set<string>, seen = new Set<unknown>()) {
  if (!node || typeof node !== 'object' || seen.has(node)) return
  seen.add(node)
  const n = node as any
  if (n.kind === 'TableNode') {
    const name: string | undefined = n.table?.identifier?.name
    if (name) out.add(name.replace(/__[a-z0-9]+$/, '')) // physical tables are `<table>__<instance>`
  }
  for (const v of Object.values(n)) {
    if (Array.isArray(v)) for (const x of v) collectTables(x, out, seen)
    else if (v && typeof v === 'object') collectTables(v, out, seen)
  }
}

/**
 * Decodes result columns into their schema types (numeric/text → bigint, int8 → number,
 * 0/1 → boolean, JSON text → object). A result column is decoded when its name matches
 * a column of a table referenced by the query and all such columns agree on the type;
 * aliased expressions (`count(*) as n`) are returned as the driver gives them.
 */
export class IndexerPlugin implements KyselyPlugin {
  private kinds: KindMap
  private tables = new WeakMap<object, Set<string>>()
  /** Accepts the schema, or the `columns` map from a generated types file. */
  constructor(schema: Schema | KindMap) {
    this.kinds = kindMap(schema)
  }
  transformQuery(args: PluginTransformQueryArgs): RootOperationNode {
    const names = new Set<string>()
    collectTables(args.node, names)
    this.tables.set(args.queryId, names)
    return args.node
  }
  async transformResult(args: PluginTransformResultArgs): Promise<QueryResult<UnknownRow>> {
    const names = this.tables.get(args.queryId)
    if (!names || args.result.rows.length === 0) return args.result
    const byColumn = new Map<string, ColumnKind | null>()
    for (const t of names) {
      for (const [c, k] of Object.entries(this.kinds[t] ?? {})) {
        const prev = byColumn.get(c)
        byColumn.set(c, prev === undefined || prev === k ? k : null)
      }
    }
    const rows = args.result.rows.map((r) => {
      const out: UnknownRow = {}
      for (const [c, v] of Object.entries(r)) {
        const k = byColumn.get(c)
        out[c] = k ? decodeValue(k, v) : v
      }
      return out
    })
    return { ...args.result, rows }
  }
}

// ---------------------------------------------------------------- type generation

const TS_TYPE: Record<ColumnKind, string> = { text: 'string', hex: '`0x${string}`', bigint: 'bigint', int: 'number', bool: 'boolean', json: 'unknown' }
const pascal = (s: string) => s.replace(/(^|_)([a-z0-9])/gi, (_, __, c: string) => c.toUpperCase())

/**
 * Generate a standalone TypeScript file with the Kysely `DB` interface for the public
 * views, a `columns` map and a copy of the result-decoding plugin. Its only import is
 * `kysely`, so a consumer in another repo needs neither this library nor the schema.
 */
export function generateTypes(schema: Schema): string {
  const lines = ['// Generated by evm-indexer from the indexer schema. Do not edit by hand.', "import type { KyselyPlugin, PluginTransformQueryArgs, PluginTransformResultArgs, QueryResult, RootOperationNode, UnknownRow } from 'kysely'", '']
  const columns: KindMap = {}
  for (const [name, def] of Object.entries(schema)) {
    columns[name] = {}
    lines.push(`export interface ${pascal(name)} {`)
    for (const [c, col] of Object.entries(def.columns)) {
      columns[name]![c] = col.kind
      lines.push(`  ${/^[A-Za-z_$][\w$]*$/.test(c) ? c : JSON.stringify(c)}: ${TS_TYPE[col.kind as ColumnKind]}${col.isNotNull ? '' : ' | null'}`)
    }
    lines.push('}', '')
  }
  lines.push('export interface DB {')
  for (const name of Object.keys(schema)) lines.push(`  ${name}: ${pascal(name)}`)
  lines.push('}', '')
  lines.push(`export const columns = ${JSON.stringify(columns, null, 2)} as const`, '')
  lines.push(
    '/** Decodes bigint/int/bool/json columns from either backend. Usage: new Kysely<DB>({ dialect, plugins: [new IndexerPlugin()] }) */',
    `export class IndexerPlugin implements KyselyPlugin {
  private tables = new WeakMap<object, Set<string>>()
  transformQuery(args: PluginTransformQueryArgs): RootOperationNode {
    const names = new Set<string>()
    const walk = (n: any, seen: Set<unknown>) => {
      if (!n || typeof n !== 'object' || seen.has(n)) return
      seen.add(n)
      if (n.kind === 'TableNode' && n.table?.identifier?.name) names.add(String(n.table.identifier.name).replace(/__[a-z0-9]+$/, ''))
      for (const v of Object.values(n)) Array.isArray(v) ? v.forEach((x) => walk(x, seen)) : walk(v, seen)
    }
    walk(args.node, new Set())
    this.tables.set(args.queryId, names)
    return args.node
  }
  async transformResult(args: PluginTransformResultArgs): Promise<QueryResult<UnknownRow>> {
    const names = this.tables.get(args.queryId)
    if (!names || args.result.rows.length === 0) return args.result
    const kinds = new Map<string, string | null>()
    for (const t of names) for (const [c, k] of Object.entries((columns as Record<string, Record<string, string>>)[t] ?? {})) kinds.set(c, kinds.get(c) === undefined || kinds.get(c) === k ? k : null)
    const big = (v: unknown) => { const s = String(v); return s.length === ${BIG_WIDTH + 1} && s.startsWith('-') ? BigInt(s.slice(1)) - 10n ** ${BIG_WIDTH}n : BigInt(s) }
    const dec = (k: string, v: unknown) => v === null || v === undefined ? null : k === 'bigint' ? big(v) : k === 'int' ? Number(v) : k === 'bool' ? v === true || v === 1 || v === '1' || v === 't' : k === 'json' && typeof v === 'string' ? JSON.parse(v) : v
    return { ...args.result, rows: args.result.rows.map((r) => Object.fromEntries(Object.entries(r).map(([c, v]) => { const k = kinds.get(c); return [c, k ? dec(k, v) : v] }))) }
  }
}`,
    '',
  )
  return lines.join('\n')
}

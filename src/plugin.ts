/**
 * Kysely plugin that makes the indexer's tables behave like their schema types.
 * Self-contained (imports only Kysely types) so `generateTypes` can inline it.
 *
 * - Results: bigint columns (Postgres numeric strings, SQLite fixed-width text) → bigint,
 *   int8 strings → number, 0/1 → boolean, JSON text (SQLite) → value. Output columns are
 *   resolved through the query's FROM/JOIN aliases: `select('t.votes as v')` decodes `v`
 *   as `t.votes`. Expressions (`count(*) as n`) are returned as the driver gives them.
 * - SQLite predicates: comparisons between a bigint column and a value
 *   (`where('votes', '>', 10n)`, `in [...]`) encode the value the way it is stored.
 */
import type { KyselyPlugin, PluginTransformQueryArgs, PluginTransformResultArgs, QueryResult, RootOperationNode, UnknownRow } from 'kysely'

export type ColumnKind = 'text' | 'hex' | 'bigint' | 'int' | 'bool' | 'json'
export type ColumnKinds = Record<string, Record<string, ColumnKind>>
export type Dialect = 'postgres' | 'sqlite'

// SQLite keeps bigint columns as fixed-width text so ORDER BY / comparisons work (INTEGER is 64-bit).
export const BIG_WIDTH = 80
const BIG_MOD = 10n ** 80n
export function encodeSqliteBigint(v: bigint): string {
  return v < 0n ? '-' + (BIG_MOD + v).toString().padStart(BIG_WIDTH, '0') : v.toString().padStart(BIG_WIDTH, '0')
}
/** Decode a bigint column value from either backend. */
export function decodeBigint(v: unknown): bigint {
  if (typeof v === 'bigint') return v
  if (typeof v === 'number') return BigInt(v)
  const s = String(v)
  if (s.length === BIG_WIDTH + 1 && s.startsWith('-')) return BigInt(s.slice(1)) - BIG_MOD
  return BigInt(s)
}
/** Decode a value read from the given backend into its JS type. */
export function decodeValue(kind: ColumnKind, v: unknown, dialect: Dialect): unknown {
  if (v === null || v === undefined) return null
  switch (kind) {
    case 'bigint': return decodeBigint(v)
    case 'int': return Number(v)
    case 'bool': return v === true || v === 1 || v === '1' || v === 't' || v === 'true'
    // Postgres drivers already decode jsonb; SQLite stores JSON text.
    case 'json': return dialect === 'sqlite' && typeof v === 'string' ? JSON.parse(v) : v
    default: return v
  }
}

type Node = any
const logical = (name: string) => name.replace(/__[a-z0-9]+$/, '') // physical tables are `<table>__<instance>`
const tableName = (n: Node): string | undefined => (n?.kind === 'TableNode' ? n.table?.identifier?.name : undefined)
const COMPARISONS = new Set(['=', '==', '!=', '<>', '<', '<=', '>', '>=', 'in', 'not in', 'is', 'is not', 'between', 'not between', 'between symmetric', 'not between symmetric'])

export class IndexerPlugin implements KyselyPlugin {
  private kinds: ColumnKinds
  private dialect: Dialect
  private plans = new WeakMap<object, Map<string, ColumnKind | null> | Set<string>>()

  /**
   * @param schema the indexer schema (tables from `table()`), or a `columns` map from a generated types file
   * @param opts.dialect backend the queries run on. Default `postgres`.
   */
  constructor(schema: Record<string, any>, opts: { dialect?: Dialect } = {}) {
    this.dialect = opts.dialect ?? 'postgres'
    this.kinds = {}
    for (const [t, def] of Object.entries(schema)) {
      // A table definition has `columns` of column objects; a generated kind map has string values.
      const isTable = def && typeof def === 'object' && def.columns && typeof def.columns === 'object' && Object.values(def.columns).every((v) => v && typeof v === 'object')
      const cols = isTable ? def.columns : def
      this.kinds[t] = Object.fromEntries(Object.entries(cols as Record<string, any>).map(([c, v]) => [c, typeof v === 'string' ? v : v.kind]))
    }
  }

  transformQuery(args: PluginTransformQueryArgs): RootOperationNode {
    const node: Node = args.node
    if (node.kind === 'SelectQueryNode') this.plans.set(args.queryId, this.outputs(node, this.scopeOf(node, new Map())))
    else {
      // Raw SQL and others: fall back to matching output names against any referenced table.
      const names = new Set<string>()
      this.collect(node, names, new Set())
      this.plans.set(args.queryId, names)
    }
    return this.dialect === 'sqlite' ? this.encodePredicates(node, new Map()) : node
  }

  async transformResult(args: PluginTransformResultArgs): Promise<QueryResult<UnknownRow>> {
    const plan = this.plans.get(args.queryId)
    if (!plan || args.result.rows.length === 0) return args.result
    let byColumn: Map<string, ColumnKind | null>
    if (plan instanceof Map) byColumn = plan
    else {
      byColumn = new Map()
      for (const t of plan) for (const [c, k] of Object.entries(this.kinds[t] ?? {})) byColumn.set(c, byColumn.get(c) === undefined || byColumn.get(c) === k ? k : null)
    }
    const rows = args.result.rows.map((r) => {
      const out: UnknownRow = {}
      for (const [c, v] of Object.entries(r)) {
        const k = byColumn.get(c)
        out[c] = k ? decodeValue(k, v, this.dialect) : v
      }
      return out
    })
    return { ...args.result, rows }
  }

  // ---------------------------------------------------------------- scope resolution

  /** Names visible in a SELECT (table names and aliases) → logical table. Inner scopes shadow outer ones. */
  private scopeOf(node: Node, outer: Map<string, string>): Map<string, string> {
    const scope = new Map(outer)
    // Tables of this query level, for unqualified columns (inner levels shadow outer ones).
    const local = new Set<string>()
    ;(scope as any).local = local
    const add = (n: Node) => {
      if (n?.kind === 'AliasNode' && n.node?.kind === 'TableNode') {
        scope.set(n.alias.name, logical(tableName(n.node)!))
        local.add(logical(tableName(n.node)!))
      } else if (n?.kind === 'TableNode') {
        const name = tableName(n)!
        scope.set(name, logical(name))
        scope.set(logical(name), logical(name))
        local.add(logical(name))
      }
    }
    for (const f of node.from?.froms ?? []) add(f)
    for (const j of node.joins ?? []) add(j.table)
    return scope
  }

  /** Kind of a column reference, or undefined if it isn't a schema column (or is ambiguous). */
  private kindOf(ref: Node, scope: Map<string, string>): ColumnKind | undefined {
    let col: string | undefined
    let table: string | undefined
    if (ref?.kind === 'ColumnNode') col = ref.column?.name
    else if (ref?.kind === 'ReferenceNode' && ref.column?.kind === 'ColumnNode') {
      col = ref.column.column?.name
      if (ref.table) table = scope.get(tableName(ref.table)!) ?? logical(tableName(ref.table)!)
    }
    if (!col) return undefined
    if (table) return this.kinds[table]?.[col]
    let kind: ColumnKind | undefined
    const local: Set<string> | undefined = (scope as any).local
    const candidates = local && [...local].some((t) => this.kinds[t]?.[col]) ? local : new Set(scope.values())
    for (const t of candidates) {
      const k = this.kinds[t]?.[col]
      if (!k) continue
      if (kind && kind !== k) return undefined
      kind = k
    }
    return kind
  }

  private outputs(node: Node, scope: Map<string, string>): Map<string, ColumnKind | null> {
    const out = new Map<string, ColumnKind | null>()
    const set = (name: string, k: ColumnKind | undefined) => {
      if (!k) return void out.set(name, null)
      const prev = out.get(name)
      out.set(name, prev === undefined || prev === k ? k : null)
    }
    const allOf = (t: string) => { for (const [c, k] of Object.entries(this.kinds[t] ?? {})) set(c, k) }
    for (const sel of node.selections ?? []) {
      const s = sel.selection
      if (s?.kind === 'SelectAllNode') for (const t of new Set(scope.values())) allOf(t)
      else if (s?.kind === 'ReferenceNode' && s.column?.kind === 'SelectAllNode') {
        const t = scope.get(tableName(s.table)!) ?? logical(tableName(s.table) ?? '')
        allOf(t)
      } else if (s?.kind === 'ReferenceNode' || s?.kind === 'ColumnNode') {
        const name = s.kind === 'ColumnNode' ? s.column?.name : s.column?.column?.name
        if (name) set(name, this.kindOf(s, scope))
      } else if (s?.kind === 'AliasNode') {
        const inner = s.node?.kind === 'ReferenceNode' || s.node?.kind === 'ColumnNode' ? this.kindOf(s.node, scope) : undefined
        set(s.alias?.name, inner)
      }
    }
    return out
  }

  private collect(n: Node, out: Set<string>, seen: Set<unknown>) {
    if (!n || typeof n !== 'object' || seen.has(n)) return
    seen.add(n)
    const t = tableName(n)
    if (t) out.add(logical(t))
    for (const v of Object.values(n)) {
      if (Array.isArray(v)) for (const x of v) this.collect(x, out, seen)
      else if (v && typeof v === 'object') this.collect(v, out, seen)
    }
  }

  // ---------------------------------------------------------------- SQLite predicate encoding

  private encodeValue(v: unknown): unknown {
    // Already-encoded values (e.g. from a query embedded twice) are left alone.
    if (typeof v === 'string' && v.length >= BIG_WIDTH && /^-?\d+$/.test(v)) return v
    if (typeof v === 'bigint' || typeof v === 'number' || (typeof v === 'string' && /^-?\d+$/.test(v))) return encodeSqliteBigint(BigInt(v as any))
    return v
  }
  private encodeOperand(n: Node): Node {
    if (n?.kind === 'ValueNode') return Object.freeze({ ...n, value: this.encodeValue(n.value) })
    if (n?.kind === 'PrimitiveValueListNode') return Object.freeze({ ...n, values: Object.freeze(n.values.map((v: unknown) => this.encodeValue(v))) })
    if (n?.kind === 'ValueListNode') return Object.freeze({ ...n, values: Object.freeze(n.values.map((x: Node) => this.encodeOperand(x))) })
    // `between a and b`
    if (n?.kind === 'AndNode') return Object.freeze({ ...n, left: this.encodeOperand(n.left), right: this.encodeOperand(n.right) })
    return n
  }
  private encodePredicates(n: Node, scope: Map<string, string>): Node {
    if (!n || typeof n !== 'object') return n
    if (Array.isArray(n)) {
      let changed = false
      const arr = n.map((x) => { const y = this.encodePredicates(x, scope); if (y !== x) changed = true; return y })
      return changed ? Object.freeze(arr) : n
    }
    if (n.kind === 'SelectQueryNode') scope = this.scopeOf(n, scope)
    if (n.kind === 'BinaryOperationNode' && COMPARISONS.has(String(n.operator?.operator).toLowerCase())) {
      if (this.kindOf(n.leftOperand, scope) === 'bigint') return Object.freeze({ ...n, rightOperand: this.encodeOperand(n.rightOperand) })
      if (this.kindOf(n.rightOperand, scope) === 'bigint') return Object.freeze({ ...n, leftOperand: this.encodeOperand(n.leftOperand) })
    }
    let out: Node | undefined
    for (const [k, v] of Object.entries(n)) {
      if (!v || typeof v !== 'object') continue
      const w = this.encodePredicates(v, scope)
      if (w !== v) (out ??= { ...n })[k] = w
    }
    return out ? Object.freeze(out) : n
  }
}

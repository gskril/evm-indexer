/**
 * Sync engine.
 *
 *  [start ........ finalized]  BACKFILL: wide eth_getLogs ranges, concurrent
 *                              fetch, sequential processing, no undo log.
 *  (finalized .... head-K]     CATCH-UP: range eth_getLogs, verified against
 *                              block hashes; writes recorded in undo log.
 *  (head-K ....... head]       TIP: block by block from newHeads (ws, falls
 *                              back to http polling). Parent-hash chain
 *                              checked, bloom pre-filter, eth_getLogs by
 *                              blockHash. Reorgs revert via the undo log.
 */
import {
  type Abi,
  type AbiEvent,
  type Address,
  decodeEventLog,
  decodeFunctionResult,
  encodeFunctionData,
  keccak256,
  toEventSelector,
  toHex,
} from 'viem'

import { bloomMayMatch } from './bloom.ts'
import { preflight, redact } from './preflight.ts'
import { HeadWatcher, HttpRpc, type RawHeader, RpcError, hex, sleep } from './rpc.ts'
import { type Db, type LogRow, type Schema, Store } from './store.ts'

export type ContractConfig = {
  abi: Abi
  address?: Address | Address[]
  /** Child contracts discovered from a factory event. */
  factory?: { address: Address; event: AbiEvent; parameter: string }
  /** Absolute block, or negative = that many blocks before the head at first start (persisted). */
  startBlock: number | bigint
  endBlock?: number | bigint
}

export type IndexerConfig = {
  chainId: number
  /** One or more HTTP endpoints. Requests fail over in order. All are preflight-checked. */
  rpc: string | string[]
  /** Websocket endpoint for newHeads. Optional; HTTP polling is the fallback. */
  ws?: string
  /** SQLite file path (or ':memory:'), or a postgres:// URL. */
  database: string
  /** Postgres schema for tables and views. Default `public`. */
  databaseSchema?: string
  schema: Schema
  contracts: Record<string, ContractConfig>
  /** How finality is determined. Default: the `finalized` block tag. */
  finality?: 'finalized' | { confirmations: number }
  /** Upper bound for eth_getLogs ranges (adaptive below it). Default 100_000. */
  maxBlockRange?: number
  /** Initial eth_getLogs range. Default 10_000. */
  initialBlockRange?: number
  /** Concurrent eth_getLogs requests during backfill. Default 4. */
  concurrency?: number
  /** Blocks near head processed one-by-one by hash. Default 10. */
  tipDistance?: number
  pollingIntervalMs?: number
  /** Recycle the websocket if no head arrives for this long. Default 60s. */
  wsStaleAfterMs?: number
  /** Skip eth_getLogs for tip blocks whose logsBloom rules them out. Default true. */
  useBloom?: boolean
  /** Don't index past this block and don't go live (benchmarks / tests). */
  stopAtBlock?: number | bigint
  /**
   * Bump to force a new build when something the build id can't see changed
   * (e.g. a helper imported by a handler). Schema, contract config and handler
   * source are hashed automatically.
   */
  version?: string
  /** Old builds to keep (besides the live one) after a new build goes live, for fast rollback. Default 1. */
  keepBuilds?: number
  /** `/ready` thresholds. Default: within 20 blocks of the head and a head seen in the last 60s. */
  readiness?: { maxLagBlocks?: number; maxHeadAgeMs?: number }
  /** How often to re-read the finalized block above it (moves logs into the shared cache, prunes undo). Default 60s. */
  finalityCheckIntervalMs?: number
  /** A process whose heartbeat is older than this no longer holds its tables. Default 30s. */
  leaseMs?: number
  log?: (msg: string) => void
}

export type Phase = 'starting' | 'replaying' | 'backfill' | 'catchup' | 'live' | 'stopped' | 'failed'
export type IndexerStatus = {
  build: string
  /** Table set this process writes (the build id, plus a suffix if another live process holds that build). */
  instance: string | null
  liveBuild: string | null
  phase: Phase
  ready: boolean
  cursor: string
  head: string | null
  lagBlocks: number | null
  lastHeadAgeMs: number | null
  finalized: string
  headMode: 'ws' | 'http' | null
  rpcRequests: number
  lastError: string | null
}

export type IndexedEvent = {
  id: string
  name: string
  contract: string
  args: Record<string, any>
  log: { address: Address; logIndex: number; topics: `0x${string}`[]; data: `0x${string}` }
  block: { number: bigint; hash: `0x${string}`; timestamp: bigint }
  transaction: { hash: `0x${string}` }
}

export type HandlerContext = {
  event: IndexedEvent
  /** Async: `await db.find(...)`, `await db.insert(...)`. Writes are buffered and committed per chunk. */
  db: Db
  client: {
    /** eth_call pinned to the event's block hash (EIP-1898), cached for reindexing. */
    readContract<T = unknown>(p: { abi: Abi; address: Address; functionName: string; args?: readonly unknown[]; blockNumber?: bigint }): Promise<T>
  }
}
export type Handler = (ctx: HandlerContext) => void | Promise<void>
export type SetupContext = { db: Db; block: bigint; client: HandlerContext['client'] }
/** Runs once on a fresh database, atomically with the first chunk, pinned to the block before the start. */
export type SetupFn = (ctx: SetupContext) => void | Promise<void>

type RawLog = {
  address: string
  topics: `0x${string}`[]
  data: `0x${string}`
  blockNumber: string
  blockHash: `0x${string}`
  blockTimestamp?: string
  transactionHash: `0x${string}`
  logIndex: string
  removed?: boolean
}

type Source = {
  contract: string
  start: bigint
  end: bigint
  /** First block logs can exist (creation block for factory children); used for cache coverage. */
  covFrom: bigint
  selectors: Map<string, AbiEvent>
}
type Filter = { key: string; address: string; topic: string; from: bigint; to: bigint }
const MAX_BLOCK = BigInt(Number.MAX_SAFE_INTEGER)

export class Indexer {
  private _store?: Store
  readonly rpc: HttpRpc
  private cfg: Required<Pick<IndexerConfig, 'maxBlockRange' | 'initialBlockRange' | 'concurrency' | 'tipDistance' | 'pollingIntervalMs' | 'useBloom'>> & IndexerConfig
  private handlers = new Map<string, Handler[]>()
  private setupFn?: SetupFn
  private sources = new Map<string, Source[]>() // address -> sources
  private factories = new Map<string, { contract: string; selector: string; event: AbiEvent; parameter: string; start: bigint }[]>()
  private rangeEstimate: number
  /** Hard range cap learned from provider error hints. */
  private rangeCap = Number.MAX_SAFE_INTEGER
  private cursor = 0n
  private watcher?: HeadWatcher
  private headQueue: RawHeader[] = []
  private processing = false
  private stopped = false
  private lastFinalityCheck = 0
  private log: (msg: string) => void
  private _buildId?: string
  private phase: Phase = 'starting'
  private lastHead?: { number: bigint; at: number }
  private lastError?: string
  private server?: ReturnType<typeof Bun.serve>
  /** A more recently started process went live; don't try to take the views back. */
  private superseded = false
  readonly metrics = { reorgs: 0, revertedWrites: 0, tipBlocks: 0, tipBlocksSkippedByBloom: 0, logs: 0 }

  constructor(config: IndexerConfig) {
    this.cfg = {
      maxBlockRange: 100_000,
      initialBlockRange: 10_000,
      concurrency: 4,
      tipDistance: 10,
      pollingIntervalMs: 2_000,
      useBloom: true,
      ...config,
    }
    this.log = config.log ?? ((m) => console.log(`[indexer] ${m}`))
    this.rangeEstimate = this.cfg.initialBlockRange
    this.rpc = new HttpRpc({ urls: Array.isArray(config.rpc) ? config.rpc : [config.rpc] })
  }

  /** Opened by start(), once handlers are registered (they are part of the build id). */
  get store(): Store {
    if (!this._store) throw new Error('store is opened by start()')
    return this._store
  }
  /** Hash of schema + contract config + handler code. Each build gets its own tables. */
  get buildId(): string {
    return (this._buildId ??= this.fingerprint().slice(2, 12))
  }

  on(key: `${string}:${string}`, handler: Handler) {
    const [contract, event] = key.split(':')
    const c = this.cfg.contracts[contract!]
    if (!c) throw new Error(`unknown contract ${contract}`)
    if (!c.abi.some((i) => i.type === 'event' && i.name === event)) throw new Error(`event ${event} not in ${contract} abi`)
    this.handlers.set(key, [...(this.handlers.get(key) ?? []), handler])
    return this
  }

  /** Seed state at the start block (e.g. when not indexing from deployment). */
  setup(fn: SetupFn) {
    this.setupFn = fn
    return this
  }

  // ---------------------------------------------------------------- setup

  private async buildSources() {
    this.sources.clear()
    this.factories.clear()
    for (const [name, c] of Object.entries(this.cfg.contracts)) {
      const selectors = new Map<string, AbiEvent>()
      for (const item of c.abi) {
        if (item.type === 'event' && this.handlers.has(`${name}:${item.name}`)) selectors.set(toEventSelector(item), item)
      }
      const start = BigInt(c.startBlock)
      const src: Source = { contract: name, start, end: c.endBlock === undefined ? MAX_BLOCK : BigInt(c.endBlock), covFrom: start, selectors }
      if (c.factory) {
        const f = c.factory.address.toLowerCase()
        this.factories.set(f, [...(this.factories.get(f) ?? []), { contract: name, selector: toEventSelector(c.factory.event), event: c.factory.event, parameter: c.factory.parameter, start: src.start }])
      }
      for (const a of c.address === undefined ? [] : Array.isArray(c.address) ? c.address : [c.address]) {
        this.addSource(a, src)
      }
    }
    for (const child of await this.store.children()) this.addChild(child.address, child.contract, child.block)
  }
  private addSource(address: string, src: Source) {
    const a = address.toLowerCase()
    this.sources.set(a, [...(this.sources.get(a) ?? []), src])
  }
  private addChild(address: string, contract: string, createdAt: bigint) {
    const a = address.toLowerCase()
    if (this.sources.get(a)?.some((s) => s.contract === contract)) return false
    const c = this.cfg.contracts[contract]!
    const selectors = new Map<string, AbiEvent>()
    for (const item of c.abi) if (item.type === 'event' && this.handlers.has(`${contract}:${item.name}`)) selectors.set(toEventSelector(item), item)
    const start = BigInt(c.startBlock)
    this.addSource(a, { contract, start, end: c.endBlock === undefined ? MAX_BLOCK : BigInt(c.endBlock), covFrom: createdAt > start ? createdAt : start, selectors })
    return true
  }

  /** Address + topic0 filter for a block range. */
  private filterFor(from: bigint, to: bigint) {
    const addresses = new Set<string>()
    const topics = new Set<string>()
    for (const [a, srcs] of this.sources) {
      for (const s of srcs) {
        if (s.start <= to && s.end >= from && s.selectors.size > 0) {
          addresses.add(a)
          for (const t of s.selectors.keys()) topics.add(t)
        }
      }
    }
    for (const [a, fs] of this.factories) {
      for (const f of fs) {
        if (f.start <= to) {
          addresses.add(a)
          topics.add(f.selector)
        }
      }
    }
    return { addresses: [...addresses], topics: [...topics] }
  }

  private fingerprint() {
    const c = Object.entries(this.cfg.contracts).map(([n, c]) => [n, c.address, c.factory?.address, c.factory?.parameter, String(c.startBlock), String(c.endBlock)])
    const handlers = [...this.handlers].sort(([a], [b]) => (a < b ? -1 : 1)).map(([k, hs]) => [k, hs.map((h) => h.toString())])
    return keccak256(toHex(JSON.stringify({ chain: this.cfg.chainId, c, schema: this.cfg.schema, handlers, setup: this.setupFn?.toString(), version: this.cfg.version })))
  }

  /** Every (address, topic0) pair this build reads, with the block span it needs. */
  private filters(): Filter[] {
    const out = new Map<string, Filter>()
    const add = (address: string, topic: string, from: bigint, to: bigint) => {
      const key = `${address}:${topic}`
      const f = out.get(key)
      if (!f) out.set(key, { key, address, topic, from, to })
      else { if (from < f.from) f.from = from; if (to > f.to) f.to = to }
    }
    for (const [a, srcs] of this.sources) for (const s of srcs) for (const t of s.selectors.keys()) add(a, t, s.covFrom, s.end)
    for (const [a, fs] of this.factories) for (const f of fs) add(a, f.selector, f.start, MAX_BLOCK)
    return [...out.values()]
  }


  // ---------------------------------------------------------------- lifecycle

  async start() {
    try {
      await this.run()
    } catch (e) {
      this.phase = 'failed'
      this.lastError = (e as Error).message
      throw e
    }
  }

  private async run() {
    this._store ??= await Store.open(this.cfg.database, this.cfg.schema, { buildHash: this.buildId, pgSchema: this.cfg.databaseSchema, leaseMs: this.cfg.leaseMs, log: this.log })
    const prevLive = this.store.liveBuild
    const inst = this.store.id !== this.buildId ? ` as instance ${this.store.id} (another process holds ${this.buildId})` : ''
    this.log(`build ${this.buildId}${inst}${prevLive && prevLive !== this.store.id ? `; live instance ${prevLive} keeps serving until this one catches up` : ''}`)
    // Resolve relative start blocks once and persist them, so restarts don't move the start.
    if (Object.values(this.cfg.contracts).some((c) => BigInt(c.startBlock) < 0n)) {
      const head = BigInt(await this.rpc.request('eth_blockNumber', []))
      for (const [name, c] of Object.entries(this.cfg.contracts)) {
        if (BigInt(c.startBlock) >= 0n) continue
        const key = `start:${name}`
        const resolved = (await this.store.getMeta(key)) ?? String(head + BigInt(c.startBlock))
        await this.store.setMeta(key, resolved)
        c.startBlock = BigInt(resolved)
      }
    }
    const minStart = Object.values(this.cfg.contracts).reduce((m, c) => (BigInt(c.startBlock) < m ? BigInt(c.startBlock) : m), BigInt(Number.MAX_SAFE_INTEGER))
    const staticAddrs = Object.values(this.cfg.contracts).flatMap((c) => [...(c.address === undefined ? [] : Array.isArray(c.address) ? c.address : [c.address]), ...(c.factory ? [c.factory.address] : [])])
    await preflight({ urls: Array.isArray(this.cfg.rpc) ? this.cfg.rpc : [this.cfg.rpc], chainId: this.cfg.chainId, startBlock: minStart, addresses: staticAddrs, log: this.log })

    await this.buildSources()

    const storedCursor = await this.store.cursor()
    this.cursor = storedCursor ?? minStart - 1n
    if (this.store.cachedTo === undefined) await this.store.setCachedTo(storedCursor ?? this.cursor)
    if (storedCursor === undefined && this.setupFn) await this.runSetup(this.cursor)
    const stopAt = this.cfg.stopAtBlock === undefined ? undefined : BigInt(this.cfg.stopAtBlock)

    // Phase 1: replay what the shared log cache already has, then backfill up to finalized.
    const finalized = await this.fetchFinalized()
    this.store.finalized = finalized
    // Unfinalized logs from a previous run that have finalized since go to the shared cache first.
    await this.store.promote(finalized < this.cursor ? finalized : this.cursor, this.filters())
    const backfillTo = stopAt !== undefined && stopAt < finalized ? stopAt : finalized
    await this.replayFromCache(backfillTo)
    this.phase = 'backfill'
    if (this.cursor < backfillTo) await this.backfill(this.cursor + 1n, backfillTo)
    if (stopAt !== undefined && this.cursor >= stopAt) {
      await this.goLive()
      this.phase = 'stopped'
      return this.log(`reached stopAtBlock ${stopAt}`)
    }
    this.phase = 'catchup'

    // Anchor hash for parent-hash checks above finality.
    if (!(await this.store.getBlockHash(this.cursor))) {
      const h = await this.header(this.cursor)
      await this.store.putBlockHash(this.cursor, h.hash)
    }

    // Phase 2 + 3: catch up and follow the tip.
    this.watcher = new HeadWatcher(this.rpc, this.cfg.ws, (h) => this.enqueueHead(h), {
      pollingIntervalMs: this.cfg.pollingIntervalMs,
      staleAfterMs: this.cfg.wsStaleAfterMs ?? 60_000,
      log: this.log,
    })
    this.watcher.start()
  }

  /** Stop indexing and release this process's lease on its tables (the database stays open for reads). */
  async stop() {
    this.stopped = true
    if (this.phase !== 'failed') this.phase = 'stopped'
    this.watcher?.stop()
    this.server?.stop(true)
    await this._store?.release()
  }
  /** stop() and close the database connection. Call on SIGTERM. */
  async close() {
    await this.stop()
    await this._store?.close()
  }

  /** Make this instance the one readers see (swap views), then drop old builds. */
  private async goLive() {
    if (this.superseded || this.store.liveBuild === this.store.id) return
    const prev = this.store.liveBuild
    if (!(await this.store.publish())) {
      this.superseded = true
      return this.log(`not taking the views: newer instance ${this.store.liveBuild} is live`)
    }
    const dropped = await this.store.pruneBuilds(this.cfg.keepBuilds ?? 1)
    this.log(`instance ${this.store.id} is live${prev ? ` (replaced ${prev})` : ''}${dropped.length ? `; dropped old builds ${dropped.join(', ')}` : ''}`)
  }

  // ---------------------------------------------------------------- health

  status(): IndexerStatus {
    const head = this.lastHead?.number
    const lag = head === undefined ? null : Number(head > this.cursor ? head - this.cursor : 0n)
    const age = this.lastHead ? Date.now() - this.lastHead.at : null
    const r = this.cfg.readiness ?? {}
    const live = !!this._store && this._store.liveBuild === this._store.id
    const ready =
      live &&
      (this.phase === 'stopped' && this.cfg.stopAtBlock !== undefined
        ? this.cursor >= BigInt(this.cfg.stopAtBlock)
        : this.phase === 'live' && lag !== null && lag <= (r.maxLagBlocks ?? 20) && age !== null && age <= (r.maxHeadAgeMs ?? 60_000))
    return {
      build: this.buildId,
      instance: this._store?.id ?? null,
      liveBuild: this._store?.liveBuild ?? null,
      phase: this.phase,
      ready,
      cursor: String(this.cursor),
      head: head === undefined ? null : String(head),
      lagBlocks: lag,
      lastHeadAgeMs: age,
      finalized: String(this._store?.finalized ?? 0n),
      headMode: this.watcher?.mode ?? null,
      rpcRequests: this.totalRequests(),
      lastError: this.lastError ?? null,
    }
  }

  /**
   * GET /health  200 while the process is up and the database is readable (use for volume-backed deploys).
   * GET /ready   200 once this build is live and at the chain head (use for zero-downtime deploys).
   * GET /status  JSON status. Returns undefined for other paths so it can be mounted in any router.
   */
  async fetch(req: Request): Promise<Response | undefined> {
    const path = new URL(req.url).pathname
    if (path !== '/health' && path !== '/ready' && path !== '/status') return undefined
    const st = this.status()
    if (path === '/status') return Response.json(st)
    if (path === '/ready') return Response.json(st, { status: st.ready ? 200 : 503 })
    let dbOk = !this._store && this.phase === 'starting'
    if (this._store) dbOk = await this._store.ping().then(() => true, () => false)
    const ok = dbOk && this.phase !== 'failed'
    return Response.json({ ok, phase: st.phase, build: st.build, instance: st.instance, liveBuild: st.liveBuild }, { status: ok ? 200 : 503 })
  }

  /** Serve /health, /ready and /status (plus an optional fallback handler). Call before start(). */
  serve(opts: { port?: number; hostname?: string; fallback?: (req: Request) => Response | Promise<Response> } = {}) {
    this.server = Bun.serve({
      port: opts.port ?? Number(process.env.PORT ?? 42069),
      hostname: opts.hostname,
      fetch: async (req) => (await this.fetch(req)) ?? (await opts.fallback?.(req)) ?? new Response('not found', { status: 404 }),
    })
    this.log(`health server on :${this.server.port}`)
    return this.server
  }

  get headMode() {
    return this.watcher?.mode
  }
  get currentBlock() {
    return this.cursor
  }

  private async fetchFinalized(): Promise<bigint> {
    const f = this.cfg.finality ?? 'finalized'
    if (f === 'finalized') {
      const b = await this.rpc.request<RawHeader | null>('eth_getBlockByNumber', ['finalized', false]).catch(() => null)
      if (b) return BigInt(b.number)
      this.log('`finalized` tag unsupported; falling back to 64 confirmations')
    }
    const confirmations = typeof f === 'object' ? f.confirmations : 64
    const head = BigInt(await this.rpc.request('eth_blockNumber', []))
    return head - BigInt(confirmations)
  }

  private async header(n: bigint | 'latest'): Promise<RawHeader> {
    const h = await this.rpc.request<RawHeader | null>('eth_getBlockByNumber', [typeof n === 'bigint' ? hex(n) : n, false])
    if (!h) throw new Error(`block ${n} not found`)
    return h
  }

  // ---------------------------------------------------------------- log fetching

  /** eth_getLogs over [from,to], splitting on range/size errors and adapting the range estimate. */
  private async getLogs(from: bigint, to: bigint, addresses: string[], topics: string[]): Promise<RawLog[]> {
    if (addresses.length === 0 || topics.length === 0) return []
    const out: RawLog[] = []
    // Address lists can be large with factories; keep each request reasonable.
    for (let i = 0; i < addresses.length; i += 500) {
      const params = [{ fromBlock: hex(from), toBlock: hex(to), address: addresses.slice(i, i + 500), topics: [topics] }]
      try {
        out.push(...(await this.rpc.request<RawLog[]>('eth_getLogs', params)))
        if (to - from + 1n >= BigInt(this.rangeEstimate)) this.rangeEstimate = Math.min(this.cfg.maxBlockRange, this.rangeCap, Math.floor(this.rangeEstimate * 1.5))
      } catch (e) {
        if (!(e instanceof RpcError) || from === to) throw e
        // Use the provider's suggested range when given (Alchemy: "this block range should work: [0x.., 0x..]").
        const m = /\[(0x[0-9a-f]+),\s*(0x[0-9a-f]+)\]/i.exec(e.message)
        const span = to - from + 1n
        let size = m ? BigInt(m[2]!) - BigInt(m[1]!) + 1n : span / 2n
        if (m && /block range/i.test(e.message)) {
          const cap = /up to a ([\d,]+) block range/i.exec(e.message)
          this.rangeCap = cap ? Number(cap[1]!.replace(/,/g, '')) : Number(size)
          this.log(`provider caps eth_getLogs at ${this.rangeCap} blocks`)
        }
        if (size <= 0n || size >= span) size = span / 2n
        this.rangeEstimate = Math.max(1, Number(size))
        const mid = from + size - 1n
        out.push(...(await this.getLogs(from, mid, addresses.slice(i, i + 500), topics)))
        out.push(...(await this.getLogs(mid + 1n, to, addresses.slice(i, i + 500), topics)))
      }
    }
    return out
  }

  /** Scan logs for factory events, register children, and fetch child logs missing from `fetchedAddrs`. */
  private async resolveChildren(logs: RawLog[], from: bigint, to: bigint, fetchedAddrs: Set<string>, byHash?: `0x${string}`) {
    await this.registerChildren(logs)
    // Children discovered by earlier chunks after this chunk's request was sent, or in this chunk itself.
    const { addresses, topics } = this.filterFor(from, to)
    const missing = addresses.filter((a) => !fetchedAddrs.has(a))
    if (missing.length === 0) return logs
    const extra = byHash
      ? await this.rpc.request<RawLog[]>('eth_getLogs', [{ blockHash: byHash, address: missing, topics: [topics] }])
      : await this.getLogs(from, to, missing, topics)
    return [...logs, ...extra]
  }

  /** Register factory children created by `logs`. */
  private async registerChildren(logs: RawLog[]) {
    for (const l of logs) {
      for (const f of this.factories.get(l.address.toLowerCase()) ?? []) {
        if (l.topics[0] !== f.selector) continue
        const { args } = decodeEventLog({ abi: [f.event], topics: l.topics as any, data: l.data }) as any
        const child = String(args[f.parameter]).toLowerCase()
        if (this.addChild(child, f.contract, BigInt(l.blockNumber))) {
          await this.store.putChild(child, f.contract, BigInt(l.blockNumber))
        }
      }
    }
  }

  // ---------------------------------------------------------------- processing

  private async ensureTimestamps(logs: RawLog[]) {
    const need = [...new Set(logs.filter((l) => !l.blockTimestamp).map((l) => l.blockNumber))]
    if (need.length === 0) return
    const hs = await this.rpc.batch<RawHeader>(need.map((n) => ({ method: 'eth_getBlockByNumber', params: [n, false] })))
    const ts = new Map(hs.map((h, i) => [need[i], h instanceof RpcError ? undefined : h.timestamp]))
    for (const l of logs) l.blockTimestamp ??= ts.get(l.blockNumber)
  }

  /**
   * Apply logs for blocks (from, to] atomically and advance the cursor to `to`.
   * `hashes` are block hashes to remember (for reorg detection) in the same transaction.
   */
  private async applyRange(to: bigint, logs: RawLog[], hashes: [bigint, string][], cacheLogs = true) {
    logs.sort((a, b) => (BigInt(a.blockNumber) === BigInt(b.blockNumber) ? Number(a.logIndex) - Number(b.logIndex) : BigInt(a.blockNumber) < BigInt(b.blockNumber) ? -1 : 1))
    // Dedupe (same log may come from overlapping child fetches).
    const seen = new Set<string>()
    logs = logs.filter((l) => {
      const k = `${l.blockNumber}:${l.logIndex}`
      if (seen.has(k)) return false
      seen.add(k)
      return true
    })
    await this.ensureTimestamps(logs)
    const s = this.store
    s.begin()
    try {
      for (const l of logs) {
        if (l.removed) throw new Error('received removed log')
        const block = BigInt(l.blockNumber)
        s.currentBlock = block
        for (const src of this.sources.get(l.address.toLowerCase()) ?? []) {
          if (block < src.start || block > src.end) continue
          const abiEvent = src.selectors.get(l.topics[0]!)
          if (!abiEvent) continue
          const key = `${src.contract}:${abiEvent.name}`
          const handlers = this.handlers.get(key)
          if (!handlers) continue
          const { args } = decodeEventLog({ abi: [abiEvent], topics: l.topics as any, data: l.data, strict: true }) as any
          const event: IndexedEvent = {
            id: `${block}-${Number(l.logIndex)}`,
            name: abiEvent.name,
            contract: src.contract,
            args,
            log: { address: l.address as Address, logIndex: Number(l.logIndex), topics: l.topics, data: l.data },
            block: { number: block, hash: l.blockHash, timestamp: BigInt(l.blockTimestamp!) },
            transaction: { hash: l.transactionHash },
          }
          const ctx: HandlerContext = { event, db: s, client: { readContract: (p) => this.readContract(p, event) } }
          for (const h of handlers) await h(ctx)
          this.metrics.logs++
        }
        if (cacheLogs) s.putLog(toLogRow(l))
      }
      for (const [n, h] of hashes) await s.putBlockHash(n, h)
      // The part of this range at or below finality is now complete in the shared log cache.
      const fin = to < s.finalized ? to : s.finalized
      if (fin > this.cursor && (s.cachedTo === undefined || s.cachedTo >= this.cursor)) {
        await s.extendCoverage(this.filters(), this.cursor + 1n, fin)
        await s.setCachedTo(fin)
      }
      await s.setCursor(to)
      await s.commit()
      this.cursor = to
    } catch (e) {
      s.rollback()
      // In-memory child registrations from this range may now be ahead of the DB; rebuild.
      await this.buildSources()
      throw e
    }
  }

  private async runSetup(block: bigint) {
    const s = this.store
    const pinned = { number: block, hash: undefined as any }
    s.begin()
    try {
      s.currentBlock = block
      await this.setupFn!({
        db: s,
        block,
        client: { readContract: (p) => this.readContract({ ...p, blockNumber: p.blockNumber ?? block }, { block: pinned } as any) },
      })
      await s.setCursor(block)
      await s.commit()
      this.log(`setup ran at block ${block}`)
    } catch (e) {
      s.rollback()
      throw e
    }
  }

  private async readContract(p: { abi: Abi; address: Address; functionName: string; args?: readonly unknown[]; blockNumber?: bigint }, event: IndexedEvent) {
    const data = encodeFunctionData({ abi: p.abi, functionName: p.functionName, args: p.args as any })
    // Pin to the exact block hash being processed so a reorg can't mix state from two forks.
    const blockTag = event.block.hash && (p.blockNumber === undefined || p.blockNumber === event.block.number) ? { blockHash: event.block.hash } : hex(p.blockNumber!)
    const key = `call:${JSON.stringify(blockTag)}:${p.address.toLowerCase()}:${data}`
    let result = await this.store.rpcCacheGet(key)
    if (result === undefined) {
      result = await this.rpc.request<string>('eth_call', [{ to: p.address, data }, blockTag])
      await this.store.rpcCachePut(key, result)
    }
    return decodeFunctionResult({ abi: p.abi, functionName: p.functionName, data: result as `0x${string}` }) as any
  }

  // ---------------------------------------------------------------- phase 1: backfill

  private async backfill(from: bigint, to: bigint) {
    const t0 = Date.now()
    const total = Number(to - from + 1n)
    this.log(`backfill ${from} -> ${to} (${total} blocks)`)
    type Chunk = { from: bigint; to: bigint; logs: RawLog[]; addrs: Set<string> }
    const queue: { p: Promise<Chunk>; done?: Chunk }[] = []
    let next = from
    let lastLog = 0
    while ((next <= to || queue.length > 0) && !this.stopped) {
      while (queue.length < this.cfg.concurrency && next <= to) {
        const f = next
        const t = f + BigInt(this.rangeEstimate) - 1n > to ? to : f + BigInt(this.rangeEstimate) - 1n
        const filter = this.filterFor(f, t)
        const addrs = new Set(filter.addresses)
        const item: (typeof queue)[number] = { p: undefined as any }
        item.p = this.getLogs(f, t, filter.addresses, filter.topics).then((logs) => (item.done = { from: f, to: t, logs, addrs }))
        queue.push(item)
        next = t + 1n
      }
      let chunk = await queue.shift()!.p
      let logs = await this.resolveChildren(chunk.logs, chunk.from, chunk.to, chunk.addrs)
      // If commits are the bottleneck, ranges that already arrived are merged into one transaction.
      while (queue[0]?.done && logs.length < 5_000) {
        chunk = queue.shift()!.done!
        logs = logs.concat(await this.resolveChildren(chunk.logs, chunk.from, chunk.to, chunk.addrs))
      }
      await this.applyRange(chunk.to, logs, [])
      if (Date.now() - lastLog > 5_000 || chunk.to === to) {
        lastLog = Date.now()
        const done = Number(chunk.to - from + 1n)
        this.log(`backfill ${((done / total) * 100).toFixed(1)}% block ${chunk.to} range~${this.rangeEstimate} logs=${this.metrics.logs} rpc=${this.totalRequests()} ${((Date.now() - t0) / 1000).toFixed(1)}s`)
      }
    }
  }

  totalRequests() {
    return Object.values(this.rpc.stats.requests).reduce((a, b) => a + b, 0)
  }

  // ---------------------------------------------------------------- phase 2: verified catch-up

  /**
   * Range fetch above finality. The range end's hash is read before and after
   * the log fetch, and every log's blockHash must match the canonical header.
   * Anything inconsistent (reorg in flight) is retried.
   */
  private async catchUp(from: bigint, to: bigint): Promise<'ok' | 'reorg'> {
    let f = from
    while (f <= to && !this.stopped) {
      const t = f + BigInt(this.rangeEstimate) - 1n > to ? to : f + BigInt(this.rangeEstimate) - 1n
      for (let attempt = 0; ; attempt++) {
        const endBefore = await this.header(t)
        const filter = this.filterFor(f, t)
        let logs = await this.getLogs(f, t, filter.addresses, filter.topics)
        const blocks = [...new Set([f, t, ...logs.map((l) => BigInt(l.blockNumber))])]
        const hs = await this.rpc.batch<RawHeader>(blocks.map((b) => ({ method: 'eth_getBlockByNumber', params: [hex(b), false] })))
        const byNum = new Map<bigint, RawHeader>()
        hs.forEach((h, i) => { if (!(h instanceof RpcError) && h) byNum.set(blocks[i]!, h) })
        const parent = await this.store.getBlockHash(f - 1n)
        if (parent && byNum.get(f) && byNum.get(f)!.parentHash !== parent) return 'reorg'
        const consistent =
          byNum.get(t)?.hash === endBefore.hash &&
          logs.every((l) => byNum.get(BigInt(l.blockNumber))?.hash === l.blockHash)
        if (!consistent) {
          if (attempt >= 5) throw new Error(`catch-up ${f}-${t}: chain kept changing during fetch`)
          this.log(`catch-up ${f}-${t}: inconsistent view (reorg in flight?), retrying`)
          await sleep(1000 * (attempt + 1))
          continue
        }
        logs = await this.resolveChildren(logs, f, t, new Set(filter.addresses))
        const hashes: [bigint, string][] = [...byNum].map(([n, h]) => [n, h.hash])
        await this.applyRange(t, logs, hashes)
        break
      }
      f = t + 1n
    }
    return 'ok'
  }

  // ---------------------------------------------------------------- phase 3: tip

  private enqueueHead(h: RawHeader) {
    const n = BigInt(h.number)
    if (!this.lastHead || n >= this.lastHead.number) this.lastHead = { number: n, at: Date.now() }
    this.headQueue.push(h)
    if (!this.processing) void this.drain()
  }

  private async drain() {
    this.processing = true
    try {
      while (this.headQueue.length > 0 && !this.stopped) {
        // Only the newest head matters; intermediate blocks are fetched as needed.
        const h = this.headQueue.reduce((a, b) => (BigInt(b.number) >= BigInt(a.number) ? b : a))
        this.headQueue = []
        try {
          await this.handleHead(h)
          this.lastError = undefined
        } catch (e) {
          this.lastError = (e as Error).message
          this.log(`error at head ${BigInt(h.number)}: ${(e as Error).message}; will retry on next head`)
          await sleep(1000)
        }
      }
    } finally {
      this.processing = false
    }
  }

  private async maybeUpdateFinality() {
    if (Date.now() - this.lastFinalityCheck < (this.cfg.finalityCheckIntervalMs ?? 60_000)) return
    this.lastFinalityCheck = Date.now()
    const f = await this.fetchFinalized()
    if (f > this.store.finalized) {
      this.store.finalized = f
      const upTo = f < this.cursor ? f : this.cursor
      await this.store.promote(upTo, this.filters())
      await this.store.pruneFinalized(upTo)
    }
  }

  /** After a reorg is reverted, re-sync to the same head immediately (don't wait for the next one). */
  private async handleHead(head: RawHeader) {
    for (let i = 0; i < 10; i++) {
      if ((await this.syncToHead(head)) !== 'reorg') {
        // First time at the head: swap the views to this instance (once per process).
        if (this.cursor >= BigInt(head.number) && this.phase !== 'live') {
          await this.goLive()
          this.phase = 'live'
        }
        return
      }
      await this.reorg()
      // The head we were given may itself be stale now; ask for a fresh one.
      head = await this.header('latest')
    }
    throw new Error('chain kept reorging; giving up for now')
  }

  private async syncToHead(head: RawHeader): Promise<'ok' | 'reorg'> {
    await this.maybeUpdateFinality()
    const headNum = BigInt(head.number)

    if (headNum <= this.cursor) {
      const known = await this.store.getBlockHash(headNum)
      return known && known !== head.hash ? 'reorg' : 'ok'
    }

    // Far behind: verified range catch-up first.
    const catchUpTo = headNum - BigInt(this.cfg.tipDistance)
    if (catchUpTo > this.cursor) {
      if ((await this.catchUp(this.cursor + 1n, catchUpTo)) === 'reorg') return 'reorg'
    }

    // Block by block for the last few.
    const nums: bigint[] = []
    for (let n = this.cursor + 1n; n < headNum; n++) nums.push(n)
    const fetched = await this.rpc.batch<RawHeader>(nums.map((n) => ({ method: 'eth_getBlockByNumber', params: [hex(n), false] })))
    const headers = [...fetched, head]
    for (const h of headers) {
      if (h instanceof RpcError || !h) throw new Error('missing header while following tip')
      if (this.stopped) return 'ok'
      const n = BigInt(h.number)
      if (n !== this.cursor + 1n) continue
      const parent = await this.store.getBlockHash(this.cursor)
      if (parent !== undefined && h.parentHash !== parent) return 'reorg'

      const { addresses, topics } = this.filterFor(n, n)
      let logs: RawLog[] = []
      this.metrics.tipBlocks++
      if (!this.cfg.useBloom || bloomMayMatch(h.logsBloom, addresses, topics)) {
        logs = await this.rpc.request<RawLog[]>('eth_getLogs', [{ blockHash: h.hash, address: addresses, topics: [topics] }])
        if (logs.some((l) => l.blockHash !== h.hash)) throw new Error(`eth_getLogs by hash returned logs from another block at ${n}`)
        logs = await this.resolveChildren(logs, n, n, new Set(addresses), h.hash)
      } else {
        this.metrics.tipBlocksSkippedByBloom++
      }
      for (const l of logs) l.blockTimestamp ??= h.timestamp
      await this.applyRange(n, logs, [[n, h.hash]])
    }
    return 'ok'
  }

  /** Find the newest stored block still canonical and revert everything after it. */
  private async reorg() {
    let ancestor: bigint | undefined
    let from = this.cursor
    while (ancestor === undefined) {
      const cps = await this.store.checkpointsBelow(from, 50)
      if (cps.length === 0) break
      const hs = await this.rpc.batch<RawHeader>(cps.map((c) => ({ method: 'eth_getBlockByNumber', params: [hex(c.number), false] })))
      for (let i = 0; i < cps.length; i++) {
        const h = hs[i]
        if (!(h instanceof RpcError) && h && h.hash === cps[i]!.hash) {
          ancestor = cps[i]!.number
          break
        }
      }
      from = cps[cps.length - 1]!.number - 1n
    }
    if (ancestor === undefined || ancestor < this.store.finalized) {
      throw new Error(`reorg deeper than finalized block ${this.store.finalized}; refusing to continue with possibly inconsistent data`)
    }
    const reverted = await this.store.revertTo(ancestor)
    this.metrics.reorgs++
    this.metrics.revertedWrites += reverted
    this.log(`reorg: reverted ${this.cursor - ancestor} blocks (${reverted} writes) to ${ancestor}`)
    this.cursor = ancestor
    await this.buildSources()
  }

  // ---------------------------------------------------------------- reindex

  /** Rebuild all derived tables from the raw-log cache. eth_call results come from cache; no RPC needed. */
  async reindex() {
    const s = this.store
    await this.buildSources()
    await s.truncate()
    const to = this.cursor
    const cached = s.cachedTo !== undefined && s.cachedTo < to ? s.cachedTo : to
    const logs = [...(await s.logsBetween(-1n, cached)), ...(await s.pendingLogs(to))].map(rowToLog)
    // Undo entries are re-recorded for blocks above finality, so reorgs stay revertible.
    await this.applyRange(to, logs, [], false)
  }

  // ---------------------------------------------------------------- build replay

  /**
   * Bring this build up to `limit` (at most finalized) from the shared log cache:
   * fetch only the (address, topic0) spans the cache doesn't cover yet, then
   * replay cached logs through the handlers. Cached eth_call results are reused,
   * so an unchanged-filters rebuild costs no RPC at all.
   */
  private async replayFromCache(limit: bigint) {
    const cached = await this.store.maxCoverage()
    if (cached === undefined) return
    const X = cached < limit ? cached : limit
    if (X <= this.cursor) return
    this.phase = 'replaying'
    const t0 = Date.now()
    const rpc0 = this.totalRequests()
    await this.fillGaps(X)
    // Factory children may come from factory logs that were just fetched; register them, then fill their gaps too.
    for (const [address, fs] of this.factories) {
      for (const f of fs) {
        const rows = await this.store.logsByAddress(address, f.start, X)
        await this.registerChildren(rows.map(rowToLog).filter((l) => l.topics[0] === f.selector))
      }
    }
    await this.fillGaps(X)

    let b = this.cursor
    while (b < X && !this.stopped) {
      const next = await this.store.nthLogBlock(b, X, 5000)
      let end = next !== undefined ? next - 1n : X
      if (end <= b) end = next! // one block with > 5000 logs
      const logs = (await this.store.logsBetween(b, end)).map(rowToLog)
      await this.applyRange(end, logs, [], false)
      b = end
    }
    this.log(`replayed build ${this.buildId} from cache to block ${X} in ${((Date.now() - t0) / 1000).toFixed(1)}s (${this.totalRequests() - rpc0} rpc requests for uncached spans)`)
  }

  /** Fetch into the cache every span in [filter.from, X] the coverage table doesn't vouch for. */
  private async fillGaps(X: bigint) {
    const groups = new Map<string, { from: bigint; to: bigint; addresses: Set<string>; topics: Set<string>; filters: Filter[] }>()
    for (const f of this.filters()) {
      const lo = f.from, hi = f.to < X ? f.to : X
      if (lo > hi) continue
      const cov = await this.store.getCoverage(f.key)
      const gaps: [bigint, bigint][] = !cov || cov.to < lo || cov.from > hi ? [[lo, hi]] : []
      if (cov && gaps.length === 0) {
        if (lo < cov.from) gaps.push([lo, cov.from - 1n])
        if (hi > cov.to) gaps.push([cov.to + 1n, hi])
      }
      for (const [from, to] of gaps) {
        const k = `${from}-${to}`
        const g = groups.get(k) ?? { from, to, addresses: new Set(), topics: new Set(), filters: [] }
        g.addresses.add(f.address); g.topics.add(f.topic); g.filters.push(f)
        groups.set(k, g)
      }
    }
    for (const g of groups.values()) {
      this.log(`cache gap ${g.from}-${g.to} for ${g.filters.length} filter(s); fetching`)
      for (let f = g.from; f <= g.to; ) {
        const t = f + BigInt(this.rangeEstimate) - 1n > g.to ? g.to : f + BigInt(this.rangeEstimate) - 1n
        const logs = await this.getLogs(f, t, [...g.addresses], [...g.topics])
        await this.ensureTimestamps(logs)
        await this.store.cacheLogs(logs.map(toLogRow))
        f = t + 1n
      }
      await this.store.mergeCoverageNow(g.filters, g.from, g.to)
    }
  }
}

function rowToLog(r: LogRow): RawLog {
  return { address: r.address, topics: r.topics as `0x${string}`[], data: r.data as `0x${string}`, blockNumber: hex(r.block), blockHash: r.blockHash as `0x${string}`, blockTimestamp: hex(r.ts), transactionHash: r.txHash as `0x${string}`, logIndex: hex(BigInt(r.logIndex)) }
}
function toLogRow(l: RawLog): LogRow {
  return { block: BigInt(l.blockNumber), logIndex: Number(l.logIndex), blockHash: l.blockHash, ts: BigInt(l.blockTimestamp!), txHash: l.transactionHash, address: l.address.toLowerCase(), topics: l.topics, data: l.data }
}

export function createIndexer(config: IndexerConfig) {
  return new Indexer(config)
}
export { redact }

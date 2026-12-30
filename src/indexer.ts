/**
 * Multi-chain sync engine. Each chain runs its own loop (one `ChainSync`); all
 * chains write to one store, one unit of work at a time.
 *
 *  [start ........ finalized]  BACKFILL: wide eth_getLogs ranges, concurrent
 *                              fetch, sequential processing, no undo log.
 *  (finalized .... head-K]     CATCH-UP: range eth_getLogs, verified against
 *                              block hashes; writes recorded in undo log.
 *  (head-K ....... head]       TIP: block by block from newHeads (ws, falls
 *                              back to http polling). Parent-hash chain
 *                              checked, bloom pre-filter, eth_getLogs by
 *                              blockHash. Reorgs revert via the undo log.
 *
 * Chains advance independently; handlers on different chains are not ordered
 * relative to each other.
 */
import type { Kysely } from 'kysely'
import {
  type Abi,
  type AbiEvent,
  type Address,
  type ContractFunctionArgs,
  type ContractFunctionName,
  type ContractFunctionReturnType,
  type GetEventArgs,
  decodeEventLog,
  decodeFunctionResult,
  encodeFunctionData,
  keccak256,
  toEventSelector,
  toHex,
} from 'viem'

import { bloomMayMatch } from './bloom.ts'
import { Mutex, isPostgresUrl, type PgPoolOptions } from './dialects.ts'
import { preflight } from './preflight.ts'
import { type HeadProbe, HeadWatcher, HttpRpc, type RawHeader, RpcError, RpcTransportError, RpcUnavailableError, hex, sleep } from './rpc.ts'
import type { Database, Key, Schema } from './schema.ts'
import { type Db, LeaseLostError, type LogRow, Store } from './store.ts'

// ---------------------------------------------------------------- config types

export type ChainConfig = {
  id: number
  /** One or more HTTP endpoints. Requests fail over in order. All are preflight-checked. */
  rpc: string | string[]
  /** Websocket endpoint for newHeads. Optional; HTTP polling is the fallback. */
  ws?: string
  /** How finality is determined. Default: the `finalized` block tag (64 confirmations if unsupported). */
  finality?: 'finalized' | { confirmations: number }
  /** Upper bound for eth_getLogs ranges (adaptive below it). Default 100_000. */
  maxBlockRange?: number
  /** Initial eth_getLogs range. Default 10_000. */
  initialBlockRange?: number
  /** Concurrent eth_getLogs requests during backfill. Default 4. */
  concurrency?: number
  /** Logs held per backfill fetch before they're processed; bounds memory on dense ranges. Default 5,000. */
  maxChunkLogs?: number
  /** RPC responses above this size are aborted and the request is retried smaller (eth_getLogs). Default 8 MiB. */
  maxResponseBytes?: number
  /** Blocks near head processed one-by-one by hash. Default 10. */
  tipDistance?: number
  pollingIntervalMs?: number
  /** Recycle the websocket if no head arrives for this long. Default 60s. */
  wsStaleAfterMs?: number
  /**
   * Milliseconds every RPC endpoint may keep failing (nothing succeeding) before the indexer gives up:
   * `start()` rejects during backfill, `indexer.done` rejects once live. Lower it to be alerted sooner.
   * @default 300_000 (5 minutes)
   */
  rpcOutageMs?: number
  /**
   * While following the head, log a one-line summary this often: block, lag, head mode, and
   * blocks/logs/RPC requests/reorgs since the last line. A warning if no new head arrived in that
   * time. Default 60s; 0 disables.
   */
  statusLogIntervalMs?: number
  /** Skip eth_getLogs for tip blocks whose logsBloom rules them out. Default true. */
  useBloom?: boolean
  /** How often to re-read the finalized block (moves logs into the shared cache, prunes undo). Default 60s. */
  finalityCheckIntervalMs?: number
  /** Don't index past this block on this chain and don't follow the tip (benchmarks / tests). */
  stopAtBlock?: number | bigint
}

/**
 * Where a contract's addresses come from when they aren't known up front: `parameter` of `event`,
 * emitted by a factory. Give the factory as fixed `address`(es), as a `contract` of this config
 * (every address of that contract on the chain, static or discovered, is a factory), or both.
 * A contract that names itself (`contract: 'Registry'` on `Registry`) is a recursive factory:
 * every child it discovers is a factory for further children.
 */
export type FactoryConfig = ({ address: Address | readonly Address[]; contract?: string } | { address?: Address | readonly Address[]; contract: string }) & {
  event: AbiEvent
  parameter: string
  /**
   * Which of a child's events are indexed.
   * - `'fromDiscovery'` (default): from the block of the factory event that linked it (that whole block).
   * - `'full'`: from the placement's `startBlock`, including events the child emitted before it was linked.
   *   During backfill every child is found first, so these are applied in chain order. A child found
   *   above the finalized block (or after a restart) has its earlier events delivered right after the
   *   factory event that linked it, in their original order. See docs/factories.md.
   */
  history?: 'fromDiscovery' | 'full'
  /** Query known children's live events by topic and filter emitters locally. Useful for large factories with selective topics. */
  liveTopicOnly?: boolean
}

export type ContractPlacement = {
  address?: Address | readonly Address[]
  /** Child contracts discovered from a factory event. */
  factory?: FactoryConfig
  /** Absolute block, or negative = that many blocks before the head at first start (persisted). */
  startBlock: number | bigint
  endBlock?: number | bigint
}
/** A contract on one chain (`chain: 'base'`), or the same ABI on several (`chain: { base: {...}, optimism: {...} }`). */
export type ContractConfig<A extends Abi = Abi, CN extends string = string> =
  | ({ abi: A; chain: CN } & ContractPlacement)
  | { abi: A; chain: { [K in CN]?: ContractPlacement } }

export type IndexerConfig<S extends Schema = Schema, C = Record<string, ContractConfig>, Ch extends Record<string, ChainConfig> = Record<string, ChainConfig>> = {
  chains: Ch
  contracts: C
  schema: S
  /** SQLite file path (or ':memory:'), or a postgres:// URL. */
  database: string
  /** Postgres schema for tables and views. Default `public`. */
  databaseSchema?: string
  /**
   * Bump to force a new build when something the build id can't see changed
   * (e.g. a helper imported by a handler). Schema, chains, contract config and
   * handler source are hashed automatically.
   */
  version?: string
  /** Old builds to keep (besides the live one) after a new build goes live, for fast rollback. Default 1. */
  keepBuilds?: number
  /** `/ready` thresholds, per chain. Default: within 20 blocks of the head and a head seen in the last 60s. */
  readiness?: { maxLagBlocks?: number; maxHeadAgeMs?: number }
  /** A process whose heartbeat is older than this no longer holds its tables. Default 30s. */
  leaseMs?: number
  /** Postgres pool settings. Default: 10 connections, closed after 300 s idle, replaced every 3600 s. */
  pool?: PgPoolOptions
  /** Row cache size before the least recently used rows are dropped. Default 250k rows. */
  maxCacheRows?: number
  /**
   * Row cache size once this instance is live (maxCacheRows applies again during reindex()).
   * Following the head touches few rows, so a large backfill cache would mostly hold memory.
   * Default: the smaller of maxCacheRows and 250k.
   */
  liveCacheRows?: number
  /**
   * Tables to load whole into the row cache at startup, if they fit under maxCacheRows, so backfill
   * reads them from memory instead of one query per row. Size maxCacheRows and memory to match.
   * Skipped when the instance is already live.
   */
  preload?: (keyof S & string)[]
  /** Row-cache misses on a table without a key filter before one is built by a full key scan (tables empty at startup get one right away). Default 1000. */
  keyFilterAfterMisses?: number
  log?: (msg: string) => void
}

// ---------------------------------------------------------------- handler types

type EventNames<A extends Abi> = Extract<A[number], { type: 'event' }>['name']
export type EventKey<C> = { [N in keyof C & string]: C[N] extends { abi: infer A extends Abi } ? `${N}:${EventNames<A>}` : never }[keyof C & string]
type AbiOf<C, K> = K extends `${infer N}:${string}` ? (N extends keyof C ? (C[N] extends { abi: infer A extends Abi } ? A : Abi) : Abi) : Abi
type EventOf<K> = K extends `${string}:${infer E}` ? E : string
/** Decoded event args. `createIndexer` rejects ABIs without literal types, so the `Record<string, any>` branch is only for the untyped defaults. */
export type EventArgs<A extends Abi, E extends string> = Abi extends A ? Record<string, any> : GetEventArgs<A, E, { EnableUnion: false; IndexedOnly: false; Required: true }>

export type IndexedEvent<Args = Record<string, any>, Name extends string = string> = {
  /** `<chainId>-<block>-<logIndex>`: unique across chains, sortable within a chain. */
  id: string
  name: Name
  contract: string
  args: Args
  log: { address: Address; logIndex: number; topics: `0x${string}`[]; data: `0x${string}` }
  block: { number: bigint; hash: `0x${string}`; timestamp: bigint }
  transaction: { hash: `0x${string}` }
}

export type ReadClient = {
  /** eth_call pinned to the event's block hash (EIP-1898), cached for reindexing. */
  readContract<const A extends Abi, F extends ContractFunctionName<A, 'pure' | 'view'>, const Args extends ContractFunctionArgs<A, 'pure' | 'view', F>>(p: {
    abi: A
    address: Address
    functionName: F
    args?: Args
    blockNumber?: bigint
  }): Promise<ContractFunctionReturnType<A, 'pure' | 'view', F, Args>>
}

export type HandlerContext<S extends Schema = Schema, Args = Record<string, any>, Name extends string = string> = {
  event: IndexedEvent<Args, Name>
  chain: { name: string; id: number }
  db: Db<S>
  client: ReadClient
}
export type Handler<S extends Schema = Schema, Args = Record<string, any>, Name extends string = string> = (ctx: HandlerContext<S, Args, Name>) => unknown
/** A row a handler will look up: `[table, primary key]`. */
export type RowRef<S extends Schema = Schema> = { [T in keyof S & string]: [T, Key<S[T]>] }[keyof S & string]
/** Lists the rows a handler will read for an event, so a chunk loads them in batched queries first. */
export type Prefetch<S extends Schema = Schema, Args = Record<string, any>, Name extends string = string> = (event: IndexedEvent<Args, Name>) => RowRef<S>[]
export type SetupContext<S extends Schema = Schema> = { chain: { name: string; id: number }; db: Db<S>; block: bigint; client: ReadClient }
/** Runs once per chain on a fresh instance, atomically, pinned to the block before that chain's start. */
export type SetupFn<S extends Schema = Schema> = (ctx: SetupContext<S>) => unknown

export type Phase = 'starting' | 'replaying' | 'backfill' | 'catchup' | 'live' | 'stopped' | 'failed'
export type ChainStatus = {
  id: number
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
export type IndexerStatus = {
  build: string
  /** Table set this process writes (the build id, plus a suffix if another live process holds that build). */
  instance: string | null
  liveBuild: string | null
  phase: Phase
  ready: boolean
  lastError: string | null
  chains: Record<string, ChainStatus>
}

// ---------------------------------------------------------------- internals

/** After a dense eth_getLogs response, later requests are sized for about this many logs. */
const TARGET_LOGS_PER_REQUEST = 10_000
/** How often a replay from the log cache logs its progress. */
const REPLAY_PROGRESS_MS = 30_000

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
  /** Set when blockTimestamp came from a header we fetched or from our own cache. */
  tsTrusted?: boolean
  /**
   * Late delivery: an event from before a child was discovered, applied right after the factory
   * event that linked it (`at`), and only to the child's own contract (`lateFor`).
   */
  at?: Pos
  lateFor?: string
}
function groupBy<T, K>(items: T[], keyOf: (item: T) => K) {
  const groups = new Map<K, T[]>()
  for (const item of items) {
    const key = keyOf(item)
    const group = groups.get(key)
    if (group) group.push(item)
    else groups.set(key, [item])
  }
  return groups
}

/** A log's position: block, then log index. */
type Pos = readonly [bigint, number]
const cmpPos = (a: Pos, b: Pos) => (a[0] === b[0] ? a[1] - b[1] : a[0] < b[0] ? -1 : 1)
const posOf = (l: RawLog): Pos => [BigInt(l.blockNumber), Number(l.logIndex)]
/** Chain order; late logs go right after the log that linked their contract, in their own chain order. */
function sortLogs(logs: RawLog[]) {
  const keyed = logs.map((l) => ({ l, p: posOf(l) }))
  keyed.sort((a, b) => cmpPos(a.l.at ?? a.p, b.l.at ?? b.p) || (a.l.at ? 1 : 0) - (b.l.at ? 1 : 0) || cmpPos(a.p, b.p))
  for (let i = 0; i < keyed.length; i++) logs[i] = keyed[i]!.l
  return logs
}
type Source = {
  contract: string
  start: bigint
  end: bigint
  /** First block whose logs are applied (discovery block for factory children, or `start` with full history); used for cache coverage. */
  covFrom: bigint
  selectors: Map<string, AbiEvent>
  /** Late child: its logs before this position are delivered late, so regular copies of them are skipped. */
  after?: Pos
  /** Factory children: the block they are stored at (reverted with it). */
  block?: bigint
}
/** One factory declaration (on the child contract's placement). */
type FactorySpec = { child: string; selector: string; event: AbiEvent; parameter: string; full: boolean; start: bigint }
/** A factory address watched for one spec. `parent` is the contract the address belongs to (none for a fixed `factory.address`). */
type FactoryWatch = { spec: FactorySpec; from: bigint; parent?: string; after?: Pos }
/** A child whose earlier events are delivered late, right after `at`. */
type LateChild = { address: string; contract: string; at: Pos; covFrom: bigint }
type Child = { address: string; contract: string; block: bigint }
/**
 * The part of [max(w.from, boundary), to] a factory scan hasn't covered yet for watch `w`, and mark it
 * covered. A watch's `from` can move earlier after it was scanned (a later round finds an earlier link
 * for its address), so the span between the new and the old start is returned then.
 */
function unscanned(scanned: Map<FactoryWatch, bigint>, w: FactoryWatch, boundary: bigint, to: bigint): [bigint, bigint] | undefined {
  const lo = w.from > boundary ? w.from : boundary
  const prev = scanned.get(w)
  const hi = prev === undefined || prev > to ? to : prev - 1n
  if (prev === undefined || lo < prev) scanned.set(w, lo)
  return lo <= hi ? [lo, hi] : undefined
}
type Filter = { key: string; address: string; topic: string; from: bigint; to: bigint }
type FactoryPlacement = { liveTopicOnly?: boolean; addresses: string[]; contract?: string; event: AbiEvent; parameter: string; history: 'fromDiscovery' | 'full' }
type Placement = { contract: string; abi: Abi; address: string[]; factory?: FactoryPlacement; startBlock: bigint; endBlock?: bigint; relativeStart: boolean }
const MAX_BLOCK = BigInt(Number.MAX_SAFE_INTEGER)
const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000'
const toList = (a: Address | readonly Address[] | undefined) => (a === undefined ? [] : Array.isArray(a) ? [...a] : [a as string]).map((x) => x.toLowerCase())

function placements(contracts: Record<string, ContractConfig>, chainName: string): Placement[] {
  const out: Placement[] = []
  for (const [contract, c] of Object.entries(contracts)) {
    const p: ContractPlacement | undefined = typeof c.chain === 'string' ? (c.chain === chainName ? (c as ContractPlacement) : undefined) : c.chain[chainName]
    if (!p) continue
    const f = p.factory
    const factory: FactoryPlacement | undefined = f && { liveTopicOnly: f.liveTopicOnly, addresses: toList(f.address), contract: f.contract, event: f.event, parameter: f.parameter, history: f.history ?? 'fromDiscovery' }
    out.push({ contract, abi: c.abi, address: toList(p.address), factory, startBlock: BigInt(p.startBlock), endBlock: p.endBlock === undefined ? undefined : BigInt(p.endBlock), relativeStart: BigInt(p.startBlock) < 0n })
  }
  return out
}

/** One chain's sync loop. */
class ChainSync {
  readonly rpc: HttpRpc
  readonly cfg: Required<Pick<ChainConfig, 'maxBlockRange' | 'initialBlockRange' | 'concurrency' | 'maxChunkLogs' | 'tipDistance' | 'pollingIntervalMs' | 'useBloom'>> & ChainConfig
  readonly id: number
  phase: Phase = 'starting'
  lastError?: string
  lastHead?: { number: bigint; at: number }
  cursor = 0n
  finalized = 0n
  watcher?: HeadWatcher
  readonly metrics = { reorgs: 0, revertedWrites: 0, tipBlocks: 0, tipBlocksSkippedByBloom: 0, logs: 0, commitMs: 0 }
  private topicOnlyContracts = new Set<string>()
  private placements: Placement[]
  private sources = new Map<string, Source[]>() // address -> sources
  private factories = new Map<string, FactoryWatch[]>() // address -> factory specs it is watched for
  /** Factory specs whose factories are every address of a contract (key: that contract). */
  private specsByParent = new Map<string, FactorySpec[]>()
  private selectorCache = new Map<string, Map<string, AbiEvent>>()
  private rangeEstimate: number
  private rangeCap = Number.MAX_SAFE_INTEGER
  private headQueue: RawHeader[] = []
  private processing = false
  private lastFinalityCheck = 0
  private trustTimestamps?: boolean
  private stopAt?: bigint
  /** Factory children discovered but not yet committed; persisted with the unit of work that covers their block. */
  private newChildren: Child[] = []
  /** Late children found ahead of the cursor (pre-scan, cache replay); resolved by the chunk holding their link. */
  private pendingLate: LateChild[] = []
  /** Coverage for fetched late history, written with the unit of work that covers `block`. */
  private lateCoverage: { filters: Filter[]; from: bigint; to: bigint; block: bigint }[] = []
  /** Block before the earliest start; setup runs here. */
  private setupBlock = 0n

  constructor(
    readonly name: string,
    config: ChainConfig,
    private ix: Indexer<any, any, any>,
  ) {
    this.cfg = { maxBlockRange: 100_000, initialBlockRange: 10_000, concurrency: 4, maxChunkLogs: 5_000, tipDistance: 10, pollingIntervalMs: 2_000, useBloom: true, ...config }
    this.id = config.id
    this.rangeEstimate = this.cfg.initialBlockRange
    this.rpc = new HttpRpc({ urls: Array.isArray(config.rpc) ? config.rpc : [config.rpc], maxResponseBytes: config.maxResponseBytes ?? 8 * 1024 * 1024, outageMs: config.rpcOutageMs ?? 300_000, log: (m) => this.log(m) })
    this.placements = placements(ix.contracts, name)
    for (const p of this.placements) {
      const f = p.factory
      if (!f) continue
      if (f.liveTopicOnly) this.topicOnlyContracts.add(p.contract)
      if (f.addresses.length === 0 && !f.contract) throw new Error(`contract ${p.contract}: factory needs an address or a contract`)
      if (f.contract !== undefined && !this.placements.some((x) => x.contract === f.contract)) throw new Error(`contract ${p.contract}: factory contract ${f.contract} is not configured on chain ${name}`)
      if (f.history !== 'full' && f.history !== 'fromDiscovery') throw new Error(`contract ${p.contract}: factory.history must be 'full' or 'fromDiscovery'`)
      if (!f.event.inputs.some((i) => i.name === f.parameter)) throw new Error(`contract ${p.contract}: factory.parameter ${f.parameter} is not an input of ${f.event.name}`)
    }
    this.stopAt = config.stopAtBlock === undefined ? undefined : BigInt(config.stopAtBlock)
  }
  private get store() {
    return this.ix.store
  }
  private log(msg: string) {
    this.ix.log(`[${this.name}] ${msg}`)
  }
  get stopped() {
    return this.ix.isStopped
  }
  get hasContracts() {
    return this.placements.length > 0
  }
  get isLive() {
    return this.phase === 'live' || (this.phase === 'stopped' && this.stopAt !== undefined && this.cursor >= this.stopAt)
  }

  // ---------------------------------------------------------------- setup

  private buildSources(children: Child[]) {
    this.sources.clear()
    this.factories.clear()
    this.specsByParent.clear()
    for (const p of this.placements) {
      if (!p.factory) continue
      const spec: FactorySpec = { child: p.contract, selector: toEventSelector(p.factory.event), event: p.factory.event, parameter: p.factory.parameter, full: p.factory.history === 'full', start: p.startBlock }
      for (const a of p.factory.addresses) this.addWatch(a, { spec, from: spec.start })
      if (p.factory.contract !== undefined) this.specsByParent.set(p.factory.contract, [...(this.specsByParent.get(p.factory.contract) ?? []), spec])
    }
    for (const p of this.placements) {
      const src: Source = { contract: p.contract, start: p.startBlock, end: p.endBlock ?? MAX_BLOCK, covFrom: p.startBlock, selectors: this.selectorsFor(p) }
      for (const a of p.address) {
        this.addSource(a, src)
        this.watchAs(a, p.contract, p.startBlock)
      }
    }
    for (const child of children) {
      const p = this.placement(child.contract)
      if (p) this.addChild(child.address, child.contract, this.childCovFrom(p, child.block), child.block)
    }
  }
  private async reloadSources() {
    this.newChildren = []
    this.pendingLate = []
    this.lateCoverage = []
    this.buildSources(await this.store.children(this.id))
  }
  private get hasFullHistory() {
    return this.placements.some((p) => p.factory?.history === 'full')
  }
  private placement(contract: string) {
    return this.placements.find((x) => x.contract === contract)
  }
  /** First block of a child's events, for a child linked at `block`. */
  private childCovFrom(p: Placement, block: bigint) {
    return p.factory?.history === 'full' || block < p.startBlock ? p.startBlock : block
  }
  private selectorsFor(p: Placement) {
    let selectors = this.selectorCache.get(p.contract)
    if (selectors) return selectors
    selectors = new Map<string, AbiEvent>()
    for (const item of p.abi) if (item.type === 'event' && this.ix.hasHandler(`${p.contract}:${item.name}`)) selectors.set(toEventSelector(item), item)
    this.selectorCache.set(p.contract, selectors)
    return selectors
  }
  private addSource(address: string, src: Source) {
    this.sources.set(address, [...(this.sources.get(address) ?? []), src])
  }
  private addWatch(address: string, w: FactoryWatch) {
    this.factories.set(address, [...(this.factories.get(address) ?? []), w])
  }
  /** `address` belongs to `contract` from `covFrom`: watch it for every factory spec that names that contract. */
  private watchAs(address: string, contract: string, covFrom: bigint, after?: Pos) {
    for (const spec of this.specsByParent.get(contract) ?? []) this.addWatch(address, { spec, from: covFrom > spec.start ? covFrom : spec.start, parent: contract, after })
  }
  /**
   * Add a child source stored at `block` (and its factory watches if its contract is a factory).
   * Returns 'new', or 'lowered' when a known child, not yet processed, turns out to be linked
   * earlier than first seen (a later discovery round found the earlier link).
   */
  private addChild(address: string, contract: string, covFrom: bigint, block: bigint, after?: Pos): 'new' | 'lowered' | false {
    const a = address.toLowerCase()
    const p = this.placement(contract)
    if (!p) return false
    const known = this.sources.get(a)?.find((s) => s.contract === contract)
    if (known) {
      // Only before anything at the earlier block was applied, and never for a late child or a static address.
      if (after || known.after || known.block === undefined || block >= known.block || block <= this.cursor) return false
      known.block = block
      if (covFrom < known.covFrom) {
        known.covFrom = covFrom
        for (const w of this.factories.get(a) ?? []) if (w.parent === contract) w.from = covFrom > w.spec.start ? covFrom : w.spec.start
      }
      return 'lowered'
    }
    this.addSource(a, { contract, start: p.startBlock, end: p.endBlock ?? MAX_BLOCK, covFrom, selectors: this.selectorsFor(p), after, block })
    this.watchAs(a, contract, covFrom, after)
    return 'new'
  }
  /** Topics a late child's history is fetched for: its handled events and the factory events it is watched for. */
  private lateTopics(k: LateChild) {
    const topics = new Set<string>()
    for (const s of this.sources.get(k.address) ?? []) if (s.contract === k.contract) for (const t of s.selectors.keys()) topics.add(t)
    for (const w of this.factories.get(k.address) ?? []) if (w.parent === k.contract) topics.add(w.spec.selector)
    return topics
  }

  /** Address + topic0 filter for a block range. */
  private filterFor(from: bigint, to: bigint) {
    const addresses = new Set<string>()
    const topics = new Set<string>()
    for (const [a, srcs] of this.sources) {
      for (const s of srcs) {
        if (s.covFrom <= to && s.end >= from && s.selectors.size > 0) {
          addresses.add(a)
          for (const t of s.selectors.keys()) topics.add(t)
        }
      }
    }
    for (const [a, fs] of this.factories) {
      for (const f of fs) {
        if (f.from <= to) {
          addresses.add(a)
          topics.add(f.spec.selector)
        }
      }
    }
    return { addresses: [...addresses], topics: [...topics] }
  }

  /** Topics needed from one address over a block range. */
  private topicsOf(address: string, from: bigint, to: bigint) {
    const topics = new Set<string>()
    for (const s of this.sources.get(address) ?? []) if (s.covFrom <= to && s.end >= from) for (const t of s.selectors.keys()) topics.add(t)
    for (const f of this.factories.get(address) ?? []) if (f.from <= to) topics.add(f.spec.selector)
    return topics
  }

  /** Every (address, topic0) pair this chain reads, with the block span it needs. */
  private filters(): Filter[] {
    const out = new Map<string, Filter>()
    const add = (address: string, topic: string, from: bigint, to: bigint) => {
      const key = `${address}:${topic}`
      const f = out.get(key)
      if (!f) out.set(key, { key, address, topic, from, to })
      else { if (from < f.from) f.from = from; if (to > f.to) f.to = to }
    }
    for (const [a, srcs] of this.sources) for (const s of srcs) for (const t of s.selectors.keys()) add(a, t, s.covFrom, s.end)
    for (const [a, fs] of this.factories) for (const f of fs) add(a, f.spec.selector, f.from, MAX_BLOCK)
    return [...out.values()]
  }

  /** Part of the build fingerprint. Relative start blocks are hashed as given, not resolved. */
  fingerprint() {
    return {
      id: this.id,
      finality: this.cfg.finality ?? 'finalized',
      contracts: this.placements.map((p) => [p.contract, p.address, p.factory && [p.factory.addresses, p.factory.contract ?? null, p.factory.parameter, p.factory.event, p.factory.history], String(p.startBlock), String(p.endBlock), p.abi]),
    }
  }

  // ---------------------------------------------------------------- lifecycle

  private preflighted = false
  /**
   * Check the RPCs before the store is opened, so a bad RPC config fails before this process takes over
   * the tables of a running process with the same build. Relative starts need the store; those chains
   * are checked in prepare() instead.
   */
  async preflightEarly() {
    if (!this.placements.some((p) => p.relativeStart)) await this.preflight()
  }
  private async preflight() {
    const minStart = this.placements.reduce((m, p) => (p.startBlock < m ? p.startBlock : m), MAX_BLOCK)
    const staticAddrs = [...new Set(this.placements.flatMap((p) => [...p.address, ...(p.factory?.addresses ?? [])]))]
    const urls = Array.isArray(this.cfg.rpc) ? this.cfg.rpc : [this.cfg.rpc]
    // Endpoints that are down or reject requests (dead key, inactive app) are left out of this run.
    this.rpc.useUrls(await preflight({ urls, chainId: this.id, startBlock: minStart, addresses: staticAddrs, log: (m) => this.log(m) }))
    this.preflighted = true
  }

  /** Resolve relative starts, preflight the RPCs, load sources and the cursor; run setup on a fresh instance. */
  async prepare() {
    if (this.placements.some((p) => p.relativeStart)) {
      const head = BigInt(await this.rpc.request('eth_blockNumber', []))
      for (const p of this.placements) {
        if (!p.relativeStart) continue
        // Keyed by the offset too, so changing it re-resolves while restarts keep the same block.
        const key = `start:${this.id}:${p.contract}:${p.startBlock}`
        const resolved = (await this.store.getMeta(key)) ?? String(head + p.startBlock)
        await this.store.setMeta(key, resolved)
        p.startBlock = BigInt(resolved)
      }
    }
    if (!this.preflighted) await this.preflight()
    await this.reloadSources()
    const stored = await this.store.cursor(this.id)
    this.setupBlock = this.placements.reduce((m, p) => (p.startBlock < m ? p.startBlock : m), MAX_BLOCK) - 1n
    this.cursor = stored ?? this.setupBlock
    if (this.store.getCachedTo(this.id) === undefined) await this.store.setCachedTo(this.id, this.cursor)
    // Finality first, so number-pinned setup reads at finalized heights are cached (reindex replays them offline).
    if (stored === undefined && this.ix.setupFn) {
      this.finalized = await this.fetchFinalized()
      await this.runSetup(this.cursor)
    }
  }

  /** Replay from the shared cache and backfill to finality (or stopAtBlock). Returns true if this chain is done. */
  async backfillPhase(): Promise<boolean> {
    this.finalized = await this.fetchFinalized()
    // A previous run may have stopped inside the unfinalized window: if that fork is gone, revert it
    // first. Then its logs that have finalized since go to the shared cache.
    const cachedTo = this.store.getCachedTo(this.id) ?? -1n
    if (this.cursor > cachedTo && !(await this.cursorCanonical())) await this.reorg()
    await this.promoteTo(this.finalized)
    const backfillTo = this.stopAt !== undefined && this.stopAt < this.finalized ? this.stopAt : this.finalized
    await this.replayFromCache(backfillTo)
    this.phase = 'backfill'
    if (this.cursor < backfillTo) {
      await this.prescan(backfillTo)
      await this.backfill(this.cursor + 1n, backfillTo)
    }
    if (this.stopAt !== undefined && this.cursor >= this.stopAt) {
      this.phase = 'stopped'
      this.log(`reached stopAtBlock ${this.stopAt}`)
      return true
    }
    this.phase = 'catchup'
    return false
  }

  /** Start following the tip. */
  async follow() {
    // Anchor hash for parent-hash checks above finality.
    if (!(await this.store.getBlockHash(this.id, this.cursor))) {
      const h = await this.header(this.cursor)
      await this.store.putBlockHash(this.id, this.cursor, h.hash)
    }
    this.watcher = new HeadWatcher(this.rpc, this.cfg.ws, (h) => this.enqueueHead(h), {
      pollingIntervalMs: this.cfg.pollingIntervalMs,
      staleAfterMs: this.cfg.wsStaleAfterMs ?? 60_000,
      log: (m) => this.log(m),
      onUnavailable: (e) => this.fatal(e),
    })
    this.watcher.start()
    this.startStatusLog()
  }

  private statusTimer?: ReturnType<typeof setInterval>
  private startStatusLog() {
    const ms = this.cfg.statusLogIntervalMs ?? 60_000
    if (!ms || this.statusTimer) return
    const snap = () => ({ cursor: this.cursor, head: this.lastHead?.number, logs: this.metrics.logs, rpc: this.totalRequests(), reorgs: this.metrics.reorgs })
    const signed = (d: bigint) => (d < 0n ? `${d}` : `+${d}`)
    let prev = snap()
    let busy = false // a status probe can outlast the interval when the RPC is failing
    this.statusTimer = setInterval(async () => {
      if (busy) return
      const before = prev
      const now = (prev = snap())
      const mode = this.watcher?.mode ?? 'http'
      const dur = ms % 1000 === 0 ? `${ms / 1000}s` : `${ms}ms`
      const lag = now.head !== undefined && now.head > now.cursor ? now.head - now.cursor : 0n
      const since = `last ${dur}: ${signed(now.cursor - before.cursor)} blocks, +${now.logs - before.logs} logs, +${now.rpc - before.rpc} rpc, ${now.reorgs - before.reorgs} reorgs`
      const line = `${this.phase} at block ${now.cursor} (lag ${lag}, ${mode}) · ${since}`
      // The head number didn't move and no reorg replaced a block at the same height: ask the RPC
      // whether the chain is just quiet (no warning) or we're missing heads.
      if (!(now.head === undefined || (now.head === before.head && now.reorgs === before.reorgs))) return this.log(line)
      let r: HeadProbe = { kind: 'error', message: 'not following the head' }
      busy = true
      try {
        if (this.watcher) r = await this.watcher.probe()
      } finally {
        busy = false
      }
      if (!this.statusTimer) return
      if (r.kind === 'quiet') this.log(`${line} · no new blocks on chain`)
      else if (r.kind === 'advanced') this.log(`warning: no new head for ${dur} (${mode}) but the rpc has newer blocks; catching up · at block ${now.cursor}`)
      else this.log(`warning: no new head for ${dur} (${mode}) and the rpc head check failed (${r.message}) · at block ${now.cursor}`)
    }, ms)
    this.statusTimer.unref?.()
  }

  private fatal(e: Error) {
    // A shutdown cuts outages short; that's not a failure.
    if (this.phase === 'failed' || this.stopped) return
    if (e instanceof LeaseLostError) return void this.ix.fail(e)
    this.lastError = e.message
    this.phase = 'failed'
    this.log(`fatal: ${e.message}`)
    void this.ix.fail(e)
  }

  stopStatusLog() {
    clearInterval(this.statusTimer)
    this.statusTimer = undefined
  }

  stop() {
    if (this.phase !== 'failed') this.phase = 'stopped'
    // Requests riding out an RPC outage give up now instead of holding stop() for minutes.
    this.rpc.stopWaiting()
    this.watcher?.stop()
    this.stopStatusLog()
  }

  private syncInfo() {
    return { name: this.name, head: this.lastHead?.number }
  }

  status(readiness: IndexerConfig['readiness'] = {}): ChainStatus {
    const head = this.lastHead?.number
    const lag = head === undefined ? null : Number(head > this.cursor ? head - this.cursor : 0n)
    const age = this.lastHead ? Date.now() - this.lastHead.at : null
    const ready =
      this.phase === 'stopped' && this.stopAt !== undefined
        ? this.cursor >= this.stopAt
        : this.phase === 'live' && lag !== null && lag <= (readiness.maxLagBlocks ?? 20) && age !== null && age <= (readiness.maxHeadAgeMs ?? 60_000)
    return {
      id: this.id,
      phase: this.phase,
      ready,
      cursor: String(this.cursor),
      head: head === undefined ? null : String(head),
      lagBlocks: lag,
      lastHeadAgeMs: age,
      finalized: String(this.finalized),
      headMode: this.watcher?.mode ?? null,
      rpcRequests: this.totalRequests(),
      lastError: this.lastError ?? null,
    }
  }

  totalRequests() {
    return Object.values(this.rpc.stats.requests).reduce((a, b) => a + b, 0)
  }

  private async fetchFinalized(): Promise<bigint> {
    const f = this.cfg.finality ?? 'finalized'
    if (f === 'finalized') {
      // Only a rejected tag means "unsupported"; an unreachable endpoint is not a reason to fall back.
      const b = await this.rpc.request<RawHeader | null>('eth_getBlockByNumber', ['finalized', false]).catch((e) => {
        if (e instanceof RpcTransportError) throw e
        return null
      })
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

  /** eth_getLogs over [from,to], shrinking on range/size errors and adapting the range estimate. */
  private async getLogs(from: bigint, to: bigint, addresses: string[], topics: string[]): Promise<RawLog[]> {
    return (await this.getLogsUpTo(from, to, addresses, topics, Infinity)).logs
  }

  /**
   * Like getLogs, but stops once about `maxLogs` logs are in hand and returns how far it got
   * (`to`), so dense stretches (an airdrop: millions of logs) are processed in bounded pieces.
   */
  private async getLogsUpTo(from: bigint, to: bigint, addresses: string[], topics: string[], maxLogs: number): Promise<{ logs: RawLog[]; to: bigint }> {
    if (addresses.length === 0 || topics.length === 0) return { logs: [], to }
    const out: RawLog[] = []
    let trim = false
    // Address lists can be large with factories; keep each request reasonable.
    for (let i = 0; i < addresses.length; i += 500) {
      const batch = addresses.slice(i, i + 500)
      const initialCount = out.length
      const budget = Math.max(1, maxLogs - initialCount)
      // Pieces follow the current estimate (a remainder of a dense range starts small, not with its whole span).
      let f = from
      const first = from + BigInt(Math.max(1, Math.min(this.rangeEstimate, this.rangeCap))) - 1n
      let t = first > to ? to : first
      while (f <= to) {
        if (out.length - initialCount >= budget) {
          // Every address batch must cover the returned block range. A later batch can
          // shorten it further, in which case we discard logs past the new boundary.
          to = f - 1n
          if (i > 0) trim = true
          break
        }
        try {
          // A single block can't be split, so it's read in full even past the response size limit.
          const logs = await this.rpc.request<RawLog[]>('eth_getLogs', [{ fromBlock: hex(f), toBlock: hex(t), address: batch, topics: [topics] }], { unlimited: f === t })
          for (const l of logs) out.push(l) // no spread: dense ranges return 10k+ logs
          const span = Number(t - f + 1n)
          if (logs.length > TARGET_LOGS_PER_REQUEST) {
            // Dense: size the next request for ~TARGET logs, so a long dense stretch isn't fetched in huge responses.
            this.rangeEstimate = Math.max(1, Math.floor((span * TARGET_LOGS_PER_REQUEST) / logs.length))
          } else if (span >= this.rangeEstimate) {
            this.rangeEstimate = Math.min(this.cfg.maxBlockRange, this.rangeCap, Math.max(this.rangeEstimate + 1, Math.floor(this.rangeEstimate * 1.5)))
          }
          f = t + 1n
          const next = f + BigInt(Math.min(this.rangeEstimate, this.rangeCap)) - 1n
          t = next > to ? to : next
        } catch (e) {
          if (!(e instanceof RpcError) || f === t) throw e
          const span = t - f + 1n
          // Use the provider's suggested range when given (Alchemy: "this block range should work: [0x.., 0x..]").
          const m = /\[(0x[0-9a-f]+),\s*(0x[0-9a-f]+)\]/i.exec(e.message)
          let size = m ? BigInt(m[2]!) - BigInt(m[1]!) + 1n : span / 2n
          // A fixed block-range limit caps every later request. A too-many-results error only says this
          // range was dense (zkSync: "Query returned more than 10000 results. Try with this block range
          // [..]"; Alchemy: "Log response size exceeded ..."), so the estimate shrinks here and regrows.
          const tooManyResults = /more than [\d,]+ results|response size|too many (logs|results)|result(s)? (limit|exceeded)|\blogs? limit/i.test(e.message)
          const cap =
            /(?:up to|limited to|maximum(?: of)?|max(?:imum)?(?: allowed)?(?: is)?:?)\s*(?:a\s+)?([\d,]+)\s*(?:-\s*)?(?:blocks?|range)/i.exec(e.message) ??
            /exceed(?:s|ed)? (?:the )?max(?:imum)? block range:?\s*([\d,]+)/i.exec(e.message) ??
            /ranges? (?:over|above|greater than) ([\d,]+) blocks/i.exec(e.message)
          if (!tooManyResults && (cap || (m && /block range/i.test(e.message)))) {
            this.rangeCap = Math.max(1, cap ? Number(cap[1]!.replace(/,/g, '')) : Number(size))
            this.log(`provider caps eth_getLogs at ${this.rangeCap} blocks`)
            size = BigInt(this.rangeCap)
          }
          if (size <= 0n || size >= span) size = span / 2n
          this.rangeEstimate = Math.max(1, Number(size))
          t = f + size - 1n
        }
      }
    }
    return { logs: trim ? out.filter((l) => BigInt(l.blockNumber) <= to) : out, to }
  }

  /**
   * eth_getLogs for one block by hash, in batches of 500 addresses. With `confirmBlock`, an empty
   * first answer only counts if the endpoint has the block (see firstLogsOfNewBlock).
   */
  private async logsByHash(hash: `0x${string}`, addresses: string[], topics: string[], n: bigint, confirmBlock = false): Promise<RawLog[]> {
    const out: RawLog[] = []
    for (let i = 0; i < addresses.length; i += 500) {
      const params = [{ blockHash: hash, address: addresses.slice(i, i + 500), topics: [topics] }]
      const logs =
        confirmBlock && i === 0 ? await this.firstLogsOfNewBlock(hash, params, n) : await this.rpc.request<RawLog[]>('eth_getLogs', params, { unlimited: true })
      if (logs.some((l) => l.blockHash !== hash)) throw new Error(`eth_getLogs by hash returned logs from another block at ${n}`)
      for (const l of logs) out.push(l)
    }
    return out
  }

  /** Follow the tip with address filters for fixed contracts and topic filters for opted-in children. */
  private async liveLogs(hash: `0x${string}`, n: bigint, addresses: string[], topics: string[], confirmBlock?: boolean) {
    if (!this.topicOnlyContracts.size) {
      const logs = await this.logsByHash(hash, addresses, topics, n, confirmBlock)
      return this.resolveChildren(logs, n, n, { addresses, topics }, hash)
    }
    const fixed: string[] = []
    const children = new Set<string>()
    const childTopics = new Set<string>()
    for (const address of addresses) {
      const sources = this.sources.get(address)
      if (sources?.length && sources.every((s) => s.block !== undefined && this.topicOnlyContracts.has(s.contract))) {
        children.add(address)
        for (const topic of this.topicsOf(address, n, n)) childTopics.add(topic)
      } else {
        fixed.push(address)
      }
    }
    const logs = await this.logsByHash(hash, fixed, topics, n, confirmBlock)
    if (!children.size) return this.resolveChildren(logs, n, n, { addresses: fixed, topics }, hash)

    const selectors = [...childTopics]
    const params = [{ blockHash: hash, topics: [selectors] }]
    let candidates: RawLog[]
    try {
      candidates = confirmBlock && !fixed.length
        ? await this.firstLogsOfNewBlock(hash, params, n)
        : await this.rpc.request<RawLog[]>('eth_getLogs', params)
    } catch (err) {
      // Some providers require addresses or cap responses to common topics.
      if (!(err instanceof RpcError)) throw err
      candidates = await this.logsByHash(hash, [...children], selectors, n, confirmBlock && !fixed.length)
    }
    for (const log of candidates) {
      if (log.blockHash !== hash) throw new Error(`eth_getLogs by hash returned logs from another block at ${n}`)
      if (children.has(log.address.toLowerCase())) logs.push(log)
    }
    // Only known emitters were retained. resolveChildren fetches newly discovered addresses by hash.
    return this.resolveChildren(logs, n, n, { addresses: fixed, topics }, hash, { a: children, t: childTopics })
  }

  /**
   * The websocket can announce a block before the HTTP endpoint has it (most likely when they are
   * different providers). An endpoint that answers `[]` for a block it doesn't know would silently
   * drop its events, so the block is requested in the same batch and empty logs are only trusted
   * once it's there.
   */
  private async firstLogsOfNewBlock(hash: `0x${string}`, params: unknown[], n: bigint): Promise<RawLog[]> {
    for (let attempt = 0; ; attempt++) {
      const [block, logs] = await this.rpc.batch<any>([
        { method: 'eth_getBlockByHash', params: [hash, false] },
        { method: 'eth_getLogs', params },
      ])
      if (logs instanceof RpcError) throw logs
      if (logs.length > 0) return logs
      if (block instanceof RpcError) throw block
      if (block) return logs
      if (attempt >= 5 || this.stopped) throw new Error(`rpc doesn't have block ${n} (${hash}) announced by the websocket yet`)
      await sleep(250 * 2 ** attempt)
    }
  }

  /**
   * Scan logs for factory events, register children (recursively: a child can be a factory), and
   * fetch what the original request (`fetched`: address × topic0) didn't cover: new addresses, or
   * new topics on an address that was already queried for something else. Children whose history
   * starts before `from` (late children) get it fetched and attached as late logs. Returns the
   * range's logs plus late logs; applyRange orders them.
   */
  private async resolveChildren(logs: RawLog[], from: bigint, to: bigint, fetched: { addresses: string[]; topics: string[] }, byHash?: `0x${string}`, childCoverage?: { a: Set<string>; t: Set<string> }): Promise<RawLog[]> {
    // With only static sources, the original filter stays complete. applyRange sorts the logs.
    if (this.factories.size === 0) return logs
    // Each request covers its address × topic product; a pair is covered if any request had both.
    const requests = [{ a: new Set(fetched.addresses), t: new Set(fetched.topics) }]
    if (childCoverage) requests.push(childCoverage)
    const covered = (a: string, t: string) => requests.some((r) => r.a.has(a) && r.t.has(t))
    let all = logs
    const late = new Map<string, RawLog>()
    const addLate = (k: LateChild, l: RawLog) => {
      const key = `${l.blockNumber}:${l.logIndex}:${k.contract}`
      if (!late.has(key)) late.set(key, { ...l, at: k.at, lateFor: k.contract })
    }
    // Late children found ahead of time (pre-scan, cache replay) whose link is in this range.
    const kids: (LateChild & { done?: boolean })[] = this.pendingLate.filter((k) => k.at[0] >= from && k.at[0] <= to)
    if (kids.length) this.pendingLate = this.pendingLate.filter((k) => k.at[0] < from || k.at[0] > to)
    for (let round = 0; ; round++) {
      // Always compare: a child discovered by an earlier chunk may postdate this range's request.
      for (const k of this.registerChildren(sortLogs(all), from)) kids.push(k)
      // Late children: everything of theirs before the log that linked them goes right after it.
      for (;;) {
        const fresh = kids.filter((k) => !k.done)
        for (const k of fresh) k.done = true
        await this.fetchHistory(fresh.filter((k) => k.covFrom < from), from - 1n, addLate)
        if (kids.length) {
          const byAddress = groupBy(all, (l) => l.address.toLowerCase())
          for (const k of kids) {
            const topics = this.lateTopics(k)
            for (const l of byAddress.get(k.address) ?? []) if (cmpPos(posOf(l), k.at) < 0 && topics.has(l.topics[0]!)) addLate(k, l)
          }
        }
        const more = this.registerChildren(sortLogs([...late.values()]), from)
        for (const k of more) kids.push(k)
        if (fresh.length === 0 && more.length === 0) break
      }
      const missing: string[] = []
      const topics = new Set<string>()
      for (const a of this.filterFor(from, to).addresses) {
        const need = [...this.topicsOf(a, from, to)].filter((t) => !covered(a, t))
        if (need.length === 0) continue
        missing.push(a)
        for (const t of need) topics.add(t)
      }
      if (missing.length === 0) return late.size ? [...all, ...late.values()] : all
      // Each round fetches pairs no earlier round covered, so this ends; the bound only guards against bugs.
      if (round >= 10_000) throw new Error(`factory children at ${from}-${to} did not settle; giving up`)
      const extra = byHash ? await this.logsByHash(byHash, missing, [...topics], from) : await this.getLogs(from, to, missing, [...topics])
      requests.push({ a: new Set(missing), t: topics })
      all = [...all, ...extra]
    }
  }

  /**
   * Fetch late children's history over [covFrom, upTo] and hand each log to `add`. Also queues
   * coverage for it (the logs reach the shared cache with the unit that applies them).
   */
  private async fetchHistory(kids: LateChild[], upTo: bigint, add: (k: LateChild, l: RawLog) => void) {
    for (const [lo, group] of groupBy(kids, (k) => k.covFrom)) {
      const topicsOf = new Map(group.map((k) => [k, this.lateTopics(k)]))
      const byAddress = groupBy(group, (k) => k.address)
      const addresses = [...byAddress.keys()]
      const topics = [...new Set(group.flatMap((k) => [...topicsOf.get(k)!]))]
      if (topics.length === 0) continue
      const logs = await this.getLogs(lo, upTo, addresses, topics)
      // Above finality these must be the fork being indexed (the caller checks the range's own blocks).
      const unfinal = [...new Set(logs.filter((l) => BigInt(l.blockNumber) > this.finalized).map((l) => l.blockNumber))]
      if (unfinal.length) {
        const hs = await this.rpc.batch<RawHeader>(unfinal.map((n) => ({ method: 'eth_getBlockByNumber', params: [n, false] })))
        const canonical = new Map(unfinal.map((n, i) => [n, hs[i] instanceof RpcError ? undefined : (hs[i] as RawHeader | null)?.hash]))
        if (logs.some((l) => canonical.has(l.blockNumber) && canonical.get(l.blockNumber) !== l.blockHash)) throw new RpcError(`child history at ${lo}-${upTo} changed while fetching (reorg in flight?)`, -1, 'eth_getLogs')
      }
      for (const l of logs) {
        for (const k of byAddress.get(l.address.toLowerCase()) ?? []) {
          if (topicsOf.get(k)!.has(l.topics[0]!)) add(k, l)
        }
      }
      const filters: Filter[] = group.flatMap((k) => [...topicsOf.get(k)!].map((t) => ({ key: `${k.address}:${t}`, address: k.address, topic: t, from: lo, to: MAX_BLOCK })))
      this.lateCoverage.push({ filters, from: lo, to: upTo, block: upTo + 1n })
    }
  }

  /**
   * Register factory children linked by `logs` (in chain order) in memory; they are persisted with
   * the unit of work that covers their block, or into `persistNow` when given (pre-scan and cache
   * replay, which only see finalized blocks). Regular logs below `boundary` are skipped: their
   * children are already known. A child whose history starts before `boundary`, or one linked by a
   * late log, is late; those are returned.
   */
  private registerChildren(logs: RawLog[], boundary: bigint, persistNow?: Child[]): LateChild[] {
    const late: LateChild[] = []
    for (const l of logs) {
      const watches = this.factories.get(l.address.toLowerCase())
      if (!watches) continue
      const pos = posOf(l)
      if (!l.at && pos[0] < boundary) continue
      for (const w of watches) {
        if (l.topics[0] !== w.spec.selector || pos[0] < w.from) continue
        // A late log only links for the contract it was fetched for; a regular one only after a late factory's link.
        if (l.at ? w.parent !== l.lateFor : w.after && cmpPos(pos, w.after) < 0) continue
        const { args } = decodeEventLog({ abi: [w.spec.event], topics: l.topics as any, data: l.data }) as any
        const child = String(args[w.spec.parameter]).toLowerCase()
        if (child === ZERO_ADDRESS) continue // e.g. a parent unlinking its child
        const p = this.placement(w.spec.child)!
        const covFrom = this.childCovFrom(p, pos[0])
        const at = l.at ?? (covFrom < boundary ? pos : undefined)
        // A late child is stored at the block it was delivered in, so a reorg of that block drops it.
        const rec = { address: child, contract: w.spec.child, block: at ? at[0] : pos[0] }
        const r = this.addChild(child, w.spec.child, covFrom, rec.block, at)
        if (!r) continue
        ;(persistNow && !at ? persistNow : this.newChildren).push(rec)
        if (r === 'new' && at) late.push({ address: child, contract: w.spec.child, at, covFrom })
      }
    }
    return late
  }

  // ---------------------------------------------------------------- processing

  /**
   * Fill in block timestamps. A `blockTimestamp` field on logs (some providers add it)
   * is trusted only after it matched a real block header once.
   */
  private async ensureTimestamps(all: RawLog[]) {
    const logs = all.filter((l) => !l.tsTrusted)
    if (logs.length === 0) return
    if (this.trustTimestamps === undefined) {
      const sample = logs.find((l) => l.blockTimestamp)
      if (!sample) this.trustTimestamps = false
      else {
        const h = await this.header(BigInt(sample.blockNumber))
        this.trustTimestamps = h.hash === sample.blockHash && BigInt(h.timestamp) === BigInt(sample.blockTimestamp!)
        this.log(this.trustTimestamps ? 'using blockTimestamp from logs (verified against a block header)' : 'log blockTimestamp did not match the block; fetching headers for timestamps')
      }
    }
    const need = [...new Set(logs.filter((l) => !this.trustTimestamps || !l.blockTimestamp).map((l) => l.blockNumber))]
    if (need.length === 0) return
    const hs = await this.rpc.batch<RawHeader>(need.map((n) => ({ method: 'eth_getBlockByNumber', params: [n, false] })))
    const byNum = new Map(hs.map((h, i) => [need[i], h instanceof RpcError ? undefined : h]))
    for (const l of logs) {
      const h = byNum.get(l.blockNumber)
      if (!h) continue
      if (h.hash !== l.blockHash) throw new RpcError(`block ${BigInt(l.blockNumber)} hash changed while fetching timestamps`, -1, "eth_getBlockByNumber")
      l.blockTimestamp = h.timestamp
    }
  }

  /**
   * Apply logs for blocks (cursor, to] as one unit of work and advance the cursor to `to`.
   * `hashes` are block hashes to remember (for reorg detection) in the same transaction.
   */
  private async applyRange(to: bigint, logs: RawLog[], hashes: [bigint, string][], opts: { cache?: boolean; cover?: boolean } = {}) {
    const cacheLogs = opts.cache ?? true
    const cover = opts.cover ?? true
    sortLogs(logs)
    const seen = new Set<string>()
    logs = logs.filter((l) => {
      const k = `${BigInt(l.blockNumber)}:${Number(l.logIndex)}:${l.lateFor ?? ''}`
      if (seen.has(k)) return false
      seen.add(k)
      return true
    })
    const cached = new Set<string>()
    await this.ensureTimestamps(logs)
    try {
      await this.ix.lock.run(async () => {
        const s = this.store
        s.begin(this.id, this.finalized)
        try {
          await this.prefetch(logs)
          for (const l of logs) {
            if (l.removed) throw new Error('received removed log')
            const block = BigInt(l.blockNumber)
            // A late log's writes belong to the block that delivered it: a reorg of that block reverts them.
            s.currentBlock = l.at ? l.at[0] : block
            for (const { src, abiEvent } of this.matches(l)) {
              const handlers = this.ix.handlersFor(`${src.contract}:${abiEvent.name}`)
              if (!handlers) continue
              const event = this.toEvent(l, src.contract, abiEvent)
              const ctx: HandlerContext = { event, chain: { name: this.name, id: this.id }, db: s, client: { readContract: (p: any) => this.readContract(p, event.block) } as ReadClient }
              for (const h of handlers) await h(ctx)
              this.metrics.logs++
            }
            const key = `${block}:${Number(l.logIndex)}`
            if (cacheLogs && !cached.has(key)) {
              cached.add(key)
              s.putLog(toLogRow(l))
            }
          }
          for (const [n, h] of hashes) await s.putBlockHash(this.id, n, h)
          const children = this.newChildren.filter((c) => c.block <= to)
          await s.putChildren(this.id, children)
          // Late history is complete in the cache from its first block; the finalized part is in `_logs` now.
          const lateCov = this.lateCoverage.filter((c) => c.block <= to)
          if (cacheLogs && cover) for (const c of lateCov) {
            const hi = c.to < this.finalized ? c.to : this.finalized
            if (hi >= c.from) await s.extendCoverage(this.id, c.filters, c.from, hi)
          }
          // The part of this range at or below finality is now complete in the shared log cache.
          const fin = to < this.finalized ? to : this.finalized
          const cachedTo = s.getCachedTo(this.id)
          if (cover && fin > this.cursor && (cachedTo === undefined || cachedTo >= this.cursor)) {
            await s.extendCoverage(this.id, this.filters(), this.cursor + 1n, fin)
            await s.setCachedTo(this.id, fin)
          }
          await s.setCursor(this.id, to)
          await s.setSyncInfo(this.id, this.syncInfo())
          const tc = performance.now()
          await s.commit()
          this.metrics.commitMs += performance.now() - tc
          this.cursor = to
          this.newChildren = this.newChildren.filter((c) => c.block > to)
          this.lateCoverage = this.lateCoverage.filter((c) => c.block > to)
        } catch (e) {
          s.rollback()
          throw e
        }
      })
    } catch (e) {
      // In-memory child registrations from this range may now be ahead of the DB; rebuild.
      await this.reloadSources()
      throw e
    }
  }

  /** The sources and ABI events a log is delivered to. */
  private *matches(l: RawLog) {
    const block = BigInt(l.blockNumber)
    for (const src of this.sources.get(l.address.toLowerCase()) ?? []) {
      if (block < src.start || block > src.end || block < src.covFrom) continue
      if (l.lateFor !== undefined ? src.contract !== l.lateFor : src.after && cmpPos(posOf(l), src.after) < 0) continue
      const abiEvent = src.selectors.get(l.topics[0]!)
      if (abiEvent) yield { src, abiEvent }
    }
  }
  private toEvent(l: RawLog, contract: string, abiEvent: AbiEvent): IndexedEvent {
    const block = BigInt(l.blockNumber)
    const { args } = decodeEventLog({ abi: [abiEvent], topics: l.topics as any, data: l.data, strict: true }) as any
    return {
      id: `${this.id}-${block}-${Number(l.logIndex)}`,
      name: abiEvent.name,
      contract,
      args,
      log: { address: l.address as Address, logIndex: Number(l.logIndex), topics: l.topics, data: l.data },
      block: { number: block, hash: l.blockHash, timestamp: BigInt(l.blockTimestamp!) },
      transaction: { hash: l.transactionHash },
    }
  }
  /** Batch-load the rows that handlers with a `prefetch` will read in this chunk. */
  private async prefetch(logs: RawLog[]) {
    if (!this.ix.hasPrefetch) return
    const refs = new Map<string, Record<string, unknown>[]>()
    for (const l of logs) {
      for (const { src, abiEvent } of this.matches(l)) {
        const k = `${src.contract}:${abiEvent.name}`
        const fn = this.ix.prefetchFor(k)
        if (!fn) continue
        let rows: RowRef[]
        try {
          rows = fn(this.toEvent(l, src.contract, abiEvent))
        } catch (e) {
          throw new Error(`prefetch for ${k} failed: ${(e as Error).message}`)
        }
        for (const [table, key] of rows) {
          let list = refs.get(table)
          if (!list) refs.set(table, (list = []))
          list.push(key as Record<string, unknown>)
        }
      }
    }
    for (const [table, keys] of refs) await this.store.prefetch(table, keys)
  }

  private async runSetup(block: bigint) {
    const pinned = { number: block, hash: undefined as any, timestamp: 0n }
    await this.ix.lock.run(async () => {
      const s = this.store
      s.begin(this.id, this.finalized)
      try {
        s.currentBlock = block
        await this.ix.setupFn!({ chain: { name: this.name, id: this.id }, db: s, block, client: { readContract: (p: any) => this.readContract({ ...p, blockNumber: p.blockNumber ?? block }, pinned) } as ReadClient })
        await s.setCursor(this.id, block)
        await s.setSyncInfo(this.id, this.syncInfo())
        await s.commit()
      } catch (e) {
        s.rollback()
        throw e
      }
    })
    this.log(`setup ran at block ${block}`)
  }

  private async readContract(p: { abi: Abi; address: Address; functionName: string; args?: readonly unknown[]; blockNumber?: bigint }, at: IndexedEvent['block']) {
    const data = encodeFunctionData({ abi: p.abi, functionName: p.functionName, args: p.args as any })
    // Pin to the exact block hash being processed so a reorg can't mix state from two forks.
    const blockTag = at.hash && (p.blockNumber === undefined || p.blockNumber === at.number) ? { blockHash: at.hash } : hex(p.blockNumber ?? at.number)
    const key = `call:${this.id}:${JSON.stringify(blockTag)}:${p.address.toLowerCase()}:${data}`
    // Hash-pinned results never change. A number-pinned result is only stable once that height is final.
    const cacheable = typeof blockTag === 'object' || (p.blockNumber ?? at.number) <= this.finalized
    let result = cacheable ? await this.store.rpcCacheGet(key) : undefined
    if (result === undefined) {
      result = await this.rpc.request<string>('eth_call', [{ to: p.address, data }, blockTag])
      if (cacheable) await this.store.rpcCachePut(key, result)
    }
    return decodeFunctionResult({ abi: p.abi, functionName: p.functionName, data: result as `0x${string}` }) as any
  }

  // ---------------------------------------------------------------- phase 1: backfill

  /**
   * With `history: 'full'` factories, find every child linked up to `to` before any handler runs, so
   * backfill applies each child's whole history in chain order. Scans only factory events, repeating
   * for newly found factories (recursion) until no new children appear. Blocks are finalized, so the
   * children are stored right away (a restart doesn't rediscover them as late).
   */
  private async prescan(to: bigint) {
    if (!this.hasFullHistory) return
    const t0 = Date.now()
    const rpc0 = this.totalRequests()
    const boundary = this.cursor + 1n
    const persist: Child[] = []
    const scanned = new Map<FactoryWatch, bigint>()
    let late = 0
    for (;;) {
      const groups = new Map<string, { lo: bigint; hi: bigint; addresses: Set<string>; topics: Set<string> }>()
      for (const [address, ws] of this.factories) {
        for (const w of ws) {
          const span = unscanned(scanned, w, boundary, to)
          if (!span) continue
          const [lo, hi] = span
          const key = `${lo}-${hi}`
          const g = groups.get(key) ?? { lo, hi, addresses: new Set(), topics: new Set() }
          g.addresses.add(address)
          g.topics.add(w.spec.selector)
          groups.set(key, g)
        }
      }
      if (groups.size === 0) break
      const logs: RawLog[] = []
      for (const g of groups.values()) for (const l of await this.getLogs(g.lo, g.hi, [...g.addresses], [...g.topics])) logs.push(l)
      for (const k of this.registerChildren(sortLogs(logs), boundary, persist)) {
        this.pendingLate.push(k)
        late++
      }
    }
    await this.store.putChildren(this.id, persist)
    this.log(`factory pre-scan to block ${to}: ${new Set(persist.map((c) => `${c.address}:${c.contract}`)).size + late} children (${this.totalRequests() - rpc0} rpc requests, ${((Date.now() - t0) / 1000).toFixed(1)}s)`)
  }

  private async backfill(from: bigint, to: bigint) {
    const t0 = Date.now()
    const logs0 = this.metrics.logs
    // Progress spans the whole range from the earliest start block, so a resumed run doesn't restart at 0%.
    const start = this.setupBlock + 1n
    const total = Number(to - start + 1n)
    const pct = (b: bigint) => `${((Number(b - start + 1n) / total) * 100).toFixed(1)}%`
    if (from > start) this.log(`resuming backfill at block ${from} (${pct(from - 1n)} of ${start} -> ${to} already indexed), ${to - from + 1n} blocks left`)
    else this.log(`backfill ${from} -> ${to} (${total} blocks)`)
    type Chunk = { from: bigint; to: bigint; logs: RawLog[]; fetched: { addresses: string[]; topics: string[] } }
    type Item = { p: Promise<Chunk>; done?: Chunk; until: bigint }
    const queue: Item[] = []
    // Each fetch stops after ~maxChunkLogs logs; the rest of its range is fetched next, in order.
    const fetchItem = (f: bigint, t: bigint): Item => {
      const filter = this.filterFor(f, t)
      const item: Item = { p: undefined as any, until: t }
      item.p = this.getLogsUpTo(f, t, filter.addresses, filter.topics, this.cfg.maxChunkLogs).then((r) => (item.done = { from: f, to: r.to, logs: r.logs, fetched: filter }))
      item.p.catch(() => {}) // surfaced when awaited
      return item
    }
    // Where the time goes between status lines: waiting on RPC, applying (handlers and their
    // database reads), and committing.
    let waitMs = 0
    let applyMs = 0
    const take = async () => {
      const item = queue.shift()!
      const tw = performance.now()
      const chunk = await item.p
      waitMs += performance.now() - tw
      if (chunk.to < item.until) queue.unshift(fetchItem(chunk.to + 1n, item.until))
      return chunk
    }
    let next = from
    let lastLog = 0
    let commit0 = this.metrics.commitMs
    let reads0 = this.store.stats.dbReads
    let readMs0 = this.store.stats.dbReadMs
    let evict0 = this.store.stats.evictions
    let rows0 = this.store.stats.rowWriteMs
    let logw0 = this.store.stats.logWriteMs
    while ((next <= to || queue.length > 0) && !this.stopped) {
      while (queue.length < this.cfg.concurrency && next <= to) {
        const f = next
        const t = f + BigInt(this.rangeEstimate) - 1n > to ? to : f + BigInt(this.rangeEstimate) - 1n
        queue.push(fetchItem(f, t))
        next = t + 1n
      }
      let chunk = await take()
      let logs = await this.resolveChildren(chunk.logs, chunk.from, chunk.to, chunk.fetched)
      // If commits are the bottleneck, ranges that already arrived are merged into one transaction.
      while (queue[0]?.done && logs.length < 5_000) {
        chunk = await take()
        logs = logs.concat(await this.resolveChildren(chunk.logs, chunk.from, chunk.to, chunk.fetched))
      }
      const ta = performance.now()
      await this.applyRange(chunk.to, logs, [])
      applyMs += performance.now() - ta
      if (Date.now() - lastLog > 5_000 || chunk.to === to) {
        lastLog = Date.now()
        const secs = (Date.now() - t0) / 1000
        const logs = this.metrics.logs - logs0
        const st = this.store.stats
        const s = (ms: number) => (ms / 1000).toFixed(1)
        const clears = st.evictions - evict0
        const time = `rpc ${s(waitMs)}s · apply ${s(applyMs - this.metrics.commitMs + commit0)}s (${st.dbReads - reads0} reads, ${s(st.dbReadMs - readMs0)}s) · commit ${s(this.metrics.commitMs - commit0)}s (rows ${s(st.rowWriteMs - rows0)}s, log cache ${s(st.logWriteMs - logw0)}s)${clears ? ` · cache trims ${clears}` : ''}`
        this.log(`backfill ${pct(chunk.to)} block ${chunk.to} (${to - chunk.to} left) range~${this.rangeEstimate} logs=${logs} (${Math.round(logs / Math.max(secs, 1))}/s) rpc=${this.totalRequests()} ${secs.toFixed(1)}s · ${time}`)
        waitMs = applyMs = 0
        commit0 = this.metrics.commitMs
        reads0 = st.dbReads
        readMs0 = st.dbReadMs
        evict0 = st.evictions
        rows0 = st.rowWriteMs
        logw0 = st.logWriteMs
      }
    }
  }

  // ---------------------------------------------------------------- phase 2: verified catch-up

  /**
   * Range fetch above finality. The range end's hash is read before and after the
   * log fetch, and every log's blockHash must match the canonical header. Anything
   * inconsistent (reorg in flight) is retried.
   */
  private async catchUp(from: bigint, to: bigint): Promise<'ok' | 'reorg'> {
    let f = from
    while (f <= to && !this.stopped) {
      const t = f + BigInt(this.rangeEstimate) - 1n > to ? to : f + BigInt(this.rangeEstimate) - 1n
      for (let attempt = 0; ; attempt++) {
        const endBefore = await this.header(t)
        const filter = this.filterFor(f, t)
        let logs = await this.getLogs(f, t, filter.addresses, filter.topics)
        // If finality falls inside this range, applyRange moves the cache boundary (the reorg floor)
        // there: store its hash too, so a fork just above it still finds a canonical ancestor >= floor.
        const fin = this.finalized > f && this.finalized < t ? [this.finalized] : []
        const blocks = [...new Set([f, t, ...fin, ...logs.map((l) => BigInt(l.blockNumber))])]
        const hs = await this.rpc.batch<RawHeader>(blocks.map((b) => ({ method: 'eth_getBlockByNumber', params: [hex(b), false] })))
        const byNum = new Map<bigint, RawHeader>()
        hs.forEach((h, i) => { if (!(h instanceof RpcError) && h) byNum.set(blocks[i]!, h) })
        const parent = await this.store.getBlockHash(this.id, f - 1n)
        if (parent && byNum.get(f) && byNum.get(f)!.parentHash !== parent) return 'reorg'
        const consistent = byNum.get(t)?.hash === endBefore.hash && logs.every((l) => byNum.get(BigInt(l.blockNumber))?.hash === l.blockHash)
        if (!consistent) {
          if (attempt >= 5) throw new Error(`catch-up ${f}-${t}: chain kept changing during fetch`)
          this.log(`catch-up ${f}-${t}: inconsistent view (reorg in flight?), retrying`)
          await sleep(1000 * (attempt + 1))
          continue
        }
        logs = await this.resolveChildren(logs, f, t, filter)
        // Logs fetched for newly discovered children must be from the same fork too.
        const unseen = [...new Set(logs.map((l) => BigInt(l.blockNumber)).filter((b) => !byNum.has(b)))]
        if (unseen.length) {
          const more = await this.rpc.batch<RawHeader>(unseen.map((b) => ({ method: 'eth_getBlockByNumber', params: [hex(b), false] })))
          more.forEach((h, i) => { if (!(h instanceof RpcError) && h) byNum.set(unseen[i]!, h) })
        }
        const endAfter = logs.length > 0 && unseen.length > 0 ? await this.header(t) : endBefore
        if (!logs.every((l) => byNum.get(BigInt(l.blockNumber))?.hash === l.blockHash) || endAfter.hash !== endBefore.hash) {
          await this.reloadSources()
          if (attempt >= 5) throw new Error(`catch-up ${f}-${t}: chain kept changing during fetch`)
          this.log(`catch-up ${f}-${t}: child logs from another fork, retrying`)
          await sleep(1000 * (attempt + 1))
          continue
        }
        for (const l of logs) {
          const h = byNum.get(BigInt(l.blockNumber))
          if (h) { l.blockTimestamp = h.timestamp; l.tsTrusted = true }
        }
        const hashes: [bigint, string][] = [...byNum].map(([n, h]) => [n, h.hash])
        await this.applyRange(t, logs, hashes)
        break
      }
      f = t + 1n
    }
    return 'ok'
  }

  // ---------------------------------------------------------------- phase 3: tip

  private draining?: Promise<void>
  private enqueueHead(h: RawHeader) {
    const n = BigInt(h.number)
    if (!this.lastHead || n >= this.lastHead.number) this.lastHead = { number: n, at: Date.now() }
    this.headQueue.push(h)
    if (!this.processing) this.draining = this.drain()
  }
  /** Resolves when no head is being processed (after stop(), nothing new starts). */
  idle() {
    return this.draining?.catch(() => {}) ?? Promise.resolve()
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
          // Children discovered on a range that didn't commit must not leak into the retry.
          await this.reloadSources().catch(() => {})
          this.log(`error at head ${BigInt(h.number)}: ${(e as Error).message}; will retry on next head`)
          if (e instanceof LeaseLostError || e instanceof RpcUnavailableError || /reorg deeper than finalized/.test(this.lastError)) {
            this.fatal(e as Error)
            return
          }
          await sleep(1000)
        }
      }
    } finally {
      this.processing = false
    }
  }

  /** Returns 'reorg' if the fork we indexed is no longer canonical (checked before anything is promoted). */
  private async maybeUpdateFinality(): Promise<'ok' | 'reorg'> {
    if (Date.now() - this.lastFinalityCheck < (this.cfg.finalityCheckIntervalMs ?? 60_000)) return 'ok'
    const f = await this.fetchFinalized()
    if (f > this.finalized) this.finalized = f
    // Driven by the durable boundary, so a failed promotion is retried on the next check.
    const upTo = this.finalized < this.cursor ? this.finalized : this.cursor
    if (upTo > (this.store.getCachedTo(this.id) ?? -1n)) {
      if (!(await this.cursorCanonical())) return 'reorg'
      await this.promoteTo(this.finalized)
    }
    this.lastFinalityCheck = Date.now()
    return 'ok'
  }

  /** Is the block we stored at the cursor still the canonical one? (Its hash chain covers every block below.) */
  private async cursorCanonical(): Promise<boolean> {
    // The newest stored checkpoint at or below the cursor (the cursor itself in practice).
    const [cp] = await this.store.checkpointsBelow(this.id, this.cursor, 1)
    if (!cp) return this.cursor <= (this.store.getCachedTo(this.id) ?? -1n)
    const h = await this.rpc.request<RawHeader | null>('eth_getBlockByNumber', [hex(cp.number), false])
    return h?.hash === cp.hash
  }

  /**
   * Finality advanced to `f`. Callers have checked that the indexed fork is canonical, so blocks
   * up to min(f, cursor) are final: anchor a checkpoint there (reorg detection keeps working after
   * older hashes are pruned), move their logs to the shared cache, and prune undo data.
   */
  private async promoteTo(f: bigint) {
    const upTo = f < this.cursor ? f : this.cursor
    const cached = this.store.getCachedTo(this.id)
    if (cached !== undefined && upTo <= cached) return
    const anchor = upTo >= 0n ? (await this.header(upTo)).hash : undefined
    await this.store.promote(this.id, upTo, this.filters(), anchor)
  }

  /** After a reorg is reverted, re-sync to the same head immediately (don't wait for the next one). */
  private async handleHead(head: RawHeader) {
    for (let i = 0; i < 10; i++) {
      if ((await this.syncToHead(head)) !== 'reorg') {
        // Stopped or taken over while this head was in flight: don't go back to live.
        if (this.stopped) return
        if (this.stopAt !== undefined && this.cursor >= this.stopAt) {
          this.phase = 'stopped'
          this.watcher?.stop()
          this.stopStatusLog()
          this.log(`reached stopAtBlock ${this.stopAt}`)
          await this.ix.chainLive()
        } else if (this.cursor >= BigInt(head.number)) {
          this.phase = 'live'
          // Retried on every head until the views are published (a failed swap is not final).
          await this.ix.chainLive()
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
    if ((await this.maybeUpdateFinality()) === 'reorg') return 'reorg'
    let headNum = BigInt(head.number)
    if (this.stopAt !== undefined) {
      if (this.cursor >= this.stopAt) return 'ok'
      if (headNum > this.stopAt) {
        head = await this.header(this.stopAt)
        headNum = this.stopAt
      }
    }
    // A queued head at or below finality may be stale (an orphan the node still serves by hash), and
    // blocks there are written without undo: only ever apply the canonical header for that height.
    if (headNum <= this.finalized && headNum > this.cursor) head = await this.header(headNum)

    if (headNum <= this.cursor) {
      const known = await this.store.getBlockHash(this.id, headNum)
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
    for (const h of [...fetched, head]) {
      if (h instanceof RpcError || !h) throw new Error('missing header while following tip')
      if (this.stopped) return 'ok'
      const n = BigInt(h.number)
      if (n !== this.cursor + 1n) continue
      const parent = await this.store.getBlockHash(this.id, this.cursor)
      if (parent !== undefined && h.parentHash !== parent) return 'reorg'

      const { addresses, topics } = this.filterFor(n, n)
      let logs: RawLog[] = []
      this.metrics.tipBlocks++
      if (!this.cfg.useBloom || bloomMayMatch(h.logsBloom, addresses, topics)) {
        logs = await this.liveLogs(h.hash, n, addresses, topics, h.fromWs)
      } else {
        this.metrics.tipBlocksSkippedByBloom++
      }
      // Late history (older blocks) gets its timestamps in applyRange.
      for (const l of logs) if (l.blockHash === h.hash) { l.blockTimestamp = h.timestamp; l.tsTrusted = true }
      await this.applyRange(n, logs, [[n, h.hash]])
    }
    return 'ok'
  }

  /** Find the newest stored block still canonical and revert everything after it. */
  private async reorg() {
    let ancestor: bigint | undefined
    let from = this.cursor
    while (ancestor === undefined) {
      const cps = await this.store.checkpointsBelow(this.id, from, 50)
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
    // Anything at or below the promoted boundary is in the shared cache and its undo data is gone.
    const floor = this.store.getCachedTo(this.id) ?? -1n
    if (ancestor === undefined || ancestor < floor) {
      throw new Error(`reorg deeper than finalized block ${floor}; refusing to continue with possibly inconsistent data`)
    }
    const target = ancestor
    const reverted = await this.ix.lock.run(() => this.store.revertTo(this.id, target, this.syncInfo()))
    this.metrics.reorgs++
    this.metrics.revertedWrites += reverted
    this.log(`reorg: reverted ${this.cursor - target} blocks (${reverted} writes) to ${target}`)
    this.cursor = target
    await this.reloadSources()
  }

  // ---------------------------------------------------------------- reindex & replay

  /** Replay this chain's cached logs into freshly truncated tables (no RPC). */
  async reindexReplay() {
    await this.reloadSources()
    const to = this.cursor
    if (this.ix.setupFn) await this.runSetup(this.setupBlock)
    this.cursor = this.setupBlock
    const cached = this.store.getCachedTo(this.id)
    const upTo = cached !== undefined && cached < to ? cached : to
    // Coverage and the cache boundary are unchanged: these logs are already where they belong.
    // Replayed in chunks of ~5000 logs so memory stays bounded on large histories.
    let b = this.setupBlock
    while (b < upTo) {
      const next = await this.store.nthLogBlock(this.id, b, upTo, 5000)
      let end = next !== undefined ? next - 1n : upTo
      if (end <= b) end = next! // one block with > 5000 logs
      await this.applyRange(end, (await this.store.logsBetween(this.id, b, end)).map(rowToLog), [], { cache: false, cover: false })
      b = end
    }
    await this.applyRange(to, (await this.store.pendingLogs(this.id, to)).map(rowToLog), [], { cache: false, cover: false })
  }

  /**
   * Bring this chain up to `limit` (at most finalized) from the shared log cache:
   * fetch only the (address, topic0) spans the cache doesn't cover yet, then replay
   * cached logs through the handlers. Cached eth_call results are reused, so an
   * unchanged-filters rebuild costs no RPC at all.
   */
  private async replayFromCache(limit: bigint) {
    const cached = await this.store.maxCoverage(this.id)
    if (cached === undefined) return
    let X = cached < limit ? cached : limit
    if (X <= this.cursor) return
    this.phase = 'replaying'
    const t0 = Date.now()
    const rpc0 = this.totalRequests()
    // Factory children may come from factory logs that were just fetched; register them, then fill
    // their gaps too, until no new children appear (recursive factories).
    const boundary = this.cursor + 1n
    const persist: Child[] = []
    const scanned = new Map<FactoryWatch, bigint>()
    for (;;) {
      await this.fillGaps(X)
      const logs: RawLog[] = []
      let any = false
      for (const [address, ws] of this.factories) {
        for (const w of ws) {
          const span = unscanned(scanned, w, boundary, X)
          if (!span) continue
          any = true
          for (const r of await this.store.logsByAddress(this.id, address, span[0], span[1])) if (r.topics[0] === w.spec.selector) logs.push(rowToLog(r))
        }
      }
      if (!any) break
      for (const k of this.registerChildren(sortLogs(logs), boundary, persist)) this.pendingLate.push(k)
    }
    await this.store.putChildren(this.id, persist)
    // Late children (only when resuming) need their history fetched: the fetching backfill takes over before their link.
    for (const k of this.pendingLate) if (k.at[0] <= X) X = k.at[0] - 1n
    if (X <= this.cursor) return

    let b = this.cursor
    const from = b
    this.log(`replaying cached logs from block ${from + 1n} to ${X}`)
    let replayed = 0
    let lastLog = Date.now()
    while (b < X && !this.stopped) {
      const next = await this.store.nthLogBlock(this.id, b, X, 5000)
      let end = next !== undefined ? next - 1n : X
      if (end <= b) end = next! // one block with > 5000 logs
      const logs = (await this.store.logsBetween(this.id, b, end)).map(rowToLog)
      await this.applyRange(end, logs, [], { cache: false })
      replayed += logs.length
      b = end
      if (Date.now() - lastLog > REPLAY_PROGRESS_MS && b < X) {
        lastLog = Date.now()
        const secs = (Date.now() - t0) / 1000
        const pct = ((Number(b - from) / Number(X - from)) * 100).toFixed(1)
        this.log(`replay ${pct}% block ${b} (${X - b} left) logs=${replayed} (${Math.round(replayed / Math.max(secs, 1))}/s) ${secs.toFixed(1)}s`)
      }
    }
    this.log(`replayed from cache to block ${X} in ${((Date.now() - t0) / 1000).toFixed(1)}s (${replayed} logs, ${this.totalRequests() - rpc0} rpc requests for uncached spans)`)
  }

  /** Fetch into the cache every span in [filter.from, X] the coverage table doesn't vouch for. */
  private async fillGaps(X: bigint) {
    const groups = new Map<string, { from: bigint; to: bigint; addresses: Set<string>; topics: Set<string>; filters: Filter[] }>()
    for (const f of this.filters()) {
      const lo = f.from, hi = f.to < X ? f.to : X
      if (lo > hi) continue
      const cov = await this.store.getCoverage(this.id, f.key)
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
        const r = await this.getLogsUpTo(f, t, [...g.addresses], [...g.topics], this.cfg.maxChunkLogs)
        await this.ensureTimestamps(r.logs)
        await this.store.cacheLogs(this.id, r.logs.map(toLogRow))
        f = r.to + 1n
      }
      await this.store.extendCoverage(this.id, g.filters, g.from, g.to)
    }
  }
}

// ---------------------------------------------------------------- Indexer

export class Indexer<S extends Schema = Schema, C = Record<string, ContractConfig>, Ch extends Record<string, ChainConfig> = Record<string, ChainConfig>> {
  private _store?: Store<S>
  readonly chains: Record<string, ChainSync>
  readonly contracts: Record<string, ContractConfig>
  readonly lock = new Mutex()
  readonly log: (msg: string) => void
  setupFn?: SetupFn<S>
  private cfg: IndexerConfig<S, C, Ch>
  private handlers = new Map<string, Handler<any, any, any>[]>()
  private prefetchers = new Map<string, Prefetch<any, any, any>[]>()
  private indexing?: Promise<void>
  private indexesBuilt = false
  private _buildId?: string
  private phase: Phase = 'starting'
  private lastError?: string
  private stopped = false
  private superseded = false
  private published = false
  private publishing?: Promise<void>
  private server?: ReturnType<typeof Bun.serve>
  private settle!: { resolve: () => void; reject: (e: Error) => void }
  private failing?: Promise<void>
  /** Another process with this build took over the tables; this one stopped. */
  private yielded = false
  /**
   * Settles when indexing ends: resolves after stop() or close() (also needed after a stopAtBlock run),
   * rejects with the error that made the indexer fail. start() resolves once the indexer is live, so errors after that (every RPC
   * endpoint down for `rpcOutageMs`, a reorg deeper than finality, a lost lease) only reach the process
   * through here. To exit on them: `indexer.done.catch((e) => { console.error(e.message); process.exit(1) })`.
   */
  readonly done: Promise<void>

  constructor(config: IndexerConfig<S, C, Ch>) {
    this.done = new Promise<void>((resolve, reject) => (this.settle = { resolve, reject }))
    // Not an unhandled rejection when nobody listens: start() and /health report it too.
    this.done.catch(() => {})
    this.cfg = config
    this.contracts = config.contracts as Record<string, ContractConfig>
    this.log = config.log ?? ((m) => console.log(`[indexer] ${m}`))
    for (const [name, c] of Object.entries(this.contracts)) {
      const chains = typeof c.chain === 'string' ? [c.chain] : Object.keys(c.chain)
      for (const ch of chains) if (!config.chains[ch]) throw new Error(`contract ${name} references unknown chain ${ch}`)
    }
    const ids = Object.values(config.chains).map((c) => c.id)
    if (new Set(ids).size !== ids.length) throw new Error('two chains share a chain id')
    this.chains = Object.fromEntries(Object.entries(config.chains).map(([n, c]) => [n, new ChainSync(n, c, this)]))
  }

  /** Opened by start(), once handlers are registered (they are part of the build id). */
  get store(): Store<S> {
    if (!this._store) throw new Error('store is opened by start()')
    return this._store
  }
  /** Typed query builder over the public views (the live instance's data). Available after start(). */
  get db(): Kysely<Database<S>> {
    return this.store.reader
  }
  /** Hash of schema + chains + contract config + handler code. Each build gets its own tables. */
  get buildId(): string {
    // Fixed once start() opens the store; until then it follows handler registration.
    return this._buildId ?? this.fingerprint().slice(2, 12)
  }
  get isStopped() {
    return this.stopped
  }

  /**
   * Register a handler. `opts.prefetch` lists the rows it will look up for an event; each chunk loads
   * them for all its events in batched queries before running handlers. It only affects speed.
   */
  on<const K extends EventKey<C>>(key: K, handler: Handler<S, EventArgs<AbiOf<C, K>, EventOf<K>>, EventOf<K>>, opts?: { prefetch?: Prefetch<S, EventArgs<AbiOf<C, K>, EventOf<K>>, EventOf<K>> }) {
    if (this._buildId) throw new Error('register handlers before start()')
    const [contract, event] = (key as string).split(':')
    const c = this.contracts[contract!]
    if (!c) throw new Error(`unknown contract ${contract}`)
    if (!c.abi.some((i) => i.type === 'event' && i.name === event)) throw new Error(`event ${event} not in ${contract} abi`)
    this.handlers.set(key, [...(this.handlers.get(key) ?? []), handler as Handler<any, any, any>])
    if (opts?.prefetch) this.prefetchers.set(key, [...(this.prefetchers.get(key) ?? []), opts.prefetch as Prefetch<any, any, any>])
    return this
  }
  get hasPrefetch() {
    return this.prefetchers.size > 0
  }
  /** All prefetch functions for an event, as one. */
  prefetchFor(key: string): ((event: IndexedEvent) => RowRef[]) | undefined {
    const fns = this.prefetchers.get(key)
    return fns && ((event) => fns.flatMap((f) => f(event)))
  }
  hasHandler(key: string) {
    return this.handlers.has(key)
  }
  handlersFor(key: string) {
    return this.handlers.get(key)
  }

  /** Seed state at each chain's start block (e.g. when not indexing from deployment). */
  setup(fn: SetupFn<S>) {
    if (this._buildId) throw new Error('call setup() before start()')
    this.setupFn = fn
    return this
  }

  private fingerprint() {
    const handlers = [...this.handlers].sort(([a], [b]) => (a < b ? -1 : 1)).map(([k, hs]) => [k, hs.map((h) => h.toString())])
    const schema = Object.fromEntries(Object.entries(this.cfg.schema).map(([n, t]) => [n, { c: Object.entries(t.columns).map(([c, col]) => [c, col.kind, col.isNotNull]), pk: t.primaryKey, i: t.indexes }]))
    const chains = Object.entries(this.chains).map(([n, c]) => [n, c.fingerprint()])
    return keccak256(toHex(JSON.stringify({ chains, schema, handlers, setup: this.setupFn?.toString(), version: this.cfg.version })))
  }

  // ---------------------------------------------------------------- lifecycle

  async start() {
    try {
      await this.run()
    } catch (e) {
      await this.fail(e as Error)
      if (e instanceof LeaseLostError) return
      throw e
    }
  }

  /**
   * Mark the indexer failed (health 503), stop all chains, and give up the lease. `done` (and start())
   * reject only after the lease is released, so a process that exits on them right away lets its
   * restart resume the same tables instead of waiting out the lease on a fresh instance (which
   * replays the whole log cache).
   */
  async fail(e: Error) {
    if (this.failing) return this.failing
    if (e instanceof LeaseLostError) return this.yieldLease(e)
    this.phase = 'failed'
    this.lastError = e.message
    this.stopped = true
    for (const c of Object.values(this.chains)) {
      c.watcher?.stop()
      c.stopStatusLog()
    }
    this.failing = (async () => {
      // Bounded: a database that is down must not keep the process from exiting.
      let timer: ReturnType<typeof setTimeout> | undefined
      const timeout = new Promise<void>((r) => (timer = setTimeout(r, 5_000)))
      await Promise.race([this._store?.release(), timeout]).catch(() => {})
      clearTimeout(timer)
      this.settle.reject(e)
    })()
    return this.failing
  }

  /**
   * A newer process with the same build took over this instance's tables (an overlapping deploy).
   * Stop without failing: `done` and start() resolve, so the process can exit 0 and a restart-on-failure
   * policy doesn't bring it back to take the tables back.
   */
  private yieldLease(e: Error) {
    this.log(`${e.message}; stopping and leaving the tables to it`)
    this.phase = 'stopped'
    this.stopped = true
    this.yielded = true
    for (const c of Object.values(this.chains)) c.stop()
    // release() only stops the heartbeat here: the lease row belongs to the other process now.
    this.failing = (this._store?.release() ?? Promise.resolve()).catch(() => {}).then(() => this.settle.resolve())
    return this.failing
  }

  private async run() {
    this._buildId ??= this.fingerprint().slice(2, 12)
    if (!this._store) await Promise.all(Object.values(this.chains).filter((c) => c.hasContracts).map((c) => c.preflightEarly()))
    const opening = !this._store
    this._store ??= await Store.open(this.cfg.database, this.cfg.schema, { buildHash: this._buildId, pgSchema: this.cfg.databaseSchema, leaseMs: this.cfg.leaseMs, maxCacheRows: this.cfg.maxCacheRows, keyFilterAfterMisses: this.cfg.keyFilterAfterMisses, pool: this.cfg.pool, log: this.log, onLeaseLost: () => void this.fail(new LeaseLostError(`instance ${this._store?.id} was taken over by another process`)) })
    this.log(`database: ${describeDatabase(this.cfg.database, this.cfg.databaseSchema)}`)
    const prevLive = this.store.liveBuild
    const inst = this.store.tookOver ? ` (took over instance ${this.store.id} from an older process with this build)` : this.store.id !== this.buildId ? ` as instance ${this.store.id}` : ''
    this.log(`build ${this.buildId}${inst}${prevLive && prevLive !== this.store.id ? `; live instance ${prevLive} keeps serving until this one catches up` : ''}`)
    if (opening) {
      const dropped = await this.store.pruneStale(this.cfg.keepBuilds ?? 1)
      if (dropped.length) this.log(`dropped stale instances ${dropped.join(', ')}`)
      // A live instance keeps serving while it catches up: don't hold up the restart with a preload.
      if (this.cfg.preload?.length && this.store.liveBuild !== this.store.id) await this.store.preload(this.cfg.preload)
    }
    const chains = Object.values(this.chains).filter((c) => c.hasContracts)
    if (chains.length === 0) throw new Error('no contracts configured')
    await Promise.all(chains.map((c) => c.prepare()))
    this.phase = 'backfill'
    const done = await Promise.all(chains.map((c) => c.backfillPhase()))
    if (this.stopped) return
    if (done.every(Boolean)) return void (await this.chainLive())
    this.phase = 'catchup'
    await Promise.all(chains.filter((_, i) => !done[i]).map((c) => c.follow()))
  }

  /** Called when a chain first reaches its head. Swaps the views once every chain is there. */
  async chainLive() {
    const chains = Object.values(this.chains).filter((c) => c.hasContracts)
    if (!chains.every((c) => c.isLive)) return
    // Set before goLive(): publish() makes /ready true, and /status must not say 'catchup' meanwhile.
    if (this.phase !== 'failed') this.phase = chains.every((c) => c.phase === 'stopped') ? 'stopped' : 'live'
    if (this.published) return
    try {
      // Chains can reach their heads at the same moment: one swap at a time.
      await (this.publishing ??= this.goLive().finally(() => (this.publishing = undefined)))
    } catch (e) {
      // Retried here too, since a chain that reached stopAtBlock gets no more heads.
      this.lastError = (e as Error).message
      this.log(`publishing views failed: ${(e as Error).message}; retrying in 5s`)
      setTimeout(() => { if (!this.stopped) void this.chainLive() }, 5_000).unref?.()
    }
  }

  /** Stop indexing and release this process's lease on its tables (the database stays open for reads). */
  async stop() {
    this.stopped = true
    if (this.phase !== 'failed') this.phase = 'stopped'
    for (const c of Object.values(this.chains)) c.stop()
    this.server?.stop(true)
    // Let in-flight chunks finish (or fail) before giving up the lease.
    try {
      await Promise.all(Object.values(this.chains).map((c) => c.idle()))
      await this._store?.release()
    } finally {
      this.settle.resolve()
    }
  }
  /** stop() and close the database connection. Call on SIGTERM. */
  async close() {
    await this.stop()
    await this._store?.close()
  }

  /** Make this instance the one readers see (swap views), then drop old builds. */
  private async goLive() {
    if (this.superseded || this.published) return
    const prev = this.store.liveBuild
    if (prev !== this.store.id && !(await this.indexesReady())) return
    if (!(await this.store.publish())) {
      this.superseded = true
      return this.log(`not taking the views: newer instance ${this.store.liveBuild} is live`)
    }
    this.published = true
    const before = this.store.setMaxCacheRows(this.liveCacheRows())
    if (before > this.liveCacheRows()) this.log(`row cache limit ${before} -> ${this.liveCacheRows()} rows (live)`)
    if (prev === this.store.id) return
    const dropped = await this.store.pruneBuilds(this.cfg.keepBuilds ?? 1)
    this.log(`instance ${this.store.id} is live${prev ? ` (replaced ${prev})` : ''}${dropped.length ? `; dropped old builds ${dropped.join(', ')}` : ''}`)
  }

  /**
   * Whether this instance's secondary indexes exist; if not, start building them. On Postgres they
   * are built concurrently in the background while the chains keep following the head, and the
   * views are published once they're done (an index build on millions of rows can take many
   * minutes). SQLite builds them right away, under the lock: CREATE INDEX blocks writes to its table.
   */
  private async indexesReady(): Promise<boolean> {
    if (this.store.dialect !== 'postgres') {
      const t0 = Date.now()
      if (await this.lock.run(() => this.store.ensureIndexes())) this.log(`built indexes for instance ${this.store.id} in ${((Date.now() - t0) / 1000).toFixed(1)}s`)
      return true
    }
    if (this.indexesBuilt) return true
    if (!this.indexing) {
      const t0 = Date.now()
      this.log(`building indexes for instance ${this.store.id} before going live; following the head meanwhile`)
      this.indexing = this.store.ensureIndexes(this.log).then(
        () => {
          this.indexesBuilt = true
          this.log(`built indexes for instance ${this.store.id} in ${((Date.now() - t0) / 1000).toFixed(1)}s`)
          if (!this.stopped) void this.chainLive()
        },
        (e) => {
          // Retried on the next head (or by chainLive's retry when no more heads come).
          this.indexing = undefined
          if (this.stopped) return
          this.lastError = (e as Error).message
          this.log(`building indexes failed: ${(e as Error).message}; retrying on the next head`)
          throw e
        },
      )
    }
    // Every chain stopped (stopAtBlock): no head will come, so wait here and start() returns live.
    if (this.phase === 'stopped') await this.indexing
    else await Promise.race([this.indexing, Bun.sleep(0)])
    return this.indexesBuilt
  }

  private liveCacheRows() {
    return this.cfg.liveCacheRows ?? Math.min(this.cfg.maxCacheRows ?? 250_000, 250_000)
  }

  /** Rebuild this instance's tables from the raw-log cache (no RPC). Call after start(). */
  async reindex() {
    const busy = Object.values(this.chains).filter((c) => c.hasContracts && c.phase !== 'stopped')
    if (busy.length) throw new Error(`reindex() needs every chain stopped (stop() first, or stopAtBlock); still running: ${busy.map((c) => c.name).join(', ')}`)
    this.store.setMaxCacheRows(this.cfg.maxCacheRows ?? 250_000) // a rebuild is a backfill
    await this.lock.run(() => this.store.truncate())
    for (const c of Object.values(this.chains).filter((c) => c.hasContracts)) await c.reindexReplay()
  }

  // ---------------------------------------------------------------- health

  status(): IndexerStatus {
    const chains = Object.fromEntries(Object.entries(this.chains).filter(([, c]) => c.hasContracts).map(([n, c]) => [n, c.status(this.cfg.readiness)]))
    const live = !!this._store && this._store.liveBuild === this._store.id
    return {
      build: this.buildId,
      instance: this._store?.id ?? null,
      liveBuild: this._store?.liveBuild ?? null,
      phase: this.phase,
      ready: live && this.phase !== 'failed' && !this.yielded && Object.values(chains).every((c) => c.ready),
      lastError: this.lastError ?? null,
      chains,
    }
  }

  /**
   * GET /health  200 while the process is up and the database is readable (use for volume-backed deploys).
   * GET /ready   200 once this instance is live and every chain is at its head (use for zero-downtime deploys).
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
    return Response.json({ ok, phase: st.phase, build: st.build, instance: st.instance, liveBuild: st.liveBuild, lastError: st.lastError }, { status: ok ? 200 : 503 })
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

  /** Per-chain sync state (cursor, metrics, head mode). */
  chain(name: keyof Ch & string) {
    const c = this.chains[name]
    if (!c) throw new Error(`unknown chain ${name}`)
    return { cursor: c.cursor, finalized: c.finalized, headMode: c.watcher?.mode, metrics: c.metrics, rpc: c.rpc, requests: c.totalRequests() }
  }
  totalRequests() {
    return Object.values(this.chains).reduce((a, c) => a + c.totalRequests(), 0)
  }
}

function rowToLog(r: LogRow): RawLog {
  return { address: r.address, topics: r.topics as `0x${string}`[], data: r.data as `0x${string}`, blockNumber: hex(r.block), blockHash: r.blockHash as `0x${string}`, blockTimestamp: hex(r.ts), transactionHash: r.txHash as `0x${string}`, logIndex: hex(BigInt(r.logIndex)), tsTrusted: true }
}
function toLogRow(l: RawLog): LogRow {
  return { block: BigInt(l.blockNumber), logIndex: Number(l.logIndex), blockHash: l.blockHash, ts: BigInt(l.blockTimestamp!), txHash: l.transactionHash, address: l.address.toLowerCase(), topics: l.topics, data: l.data }
}

/** Contracts whose ABI is typed as `Abi`/`any`: without literal types, event names and args can't be checked. */
type LooseAbiContracts<C> = { [N in keyof C]: C[N] extends { abi: infer A extends Abi } ? (string extends EventNames<A> ? N : never) : never }[keyof C]
// When another part of the contracts config fails to type-check, C falls back to its constraint
// (string keys, loose ABIs); skip the check then so only the real error is reported.
type RequireConstAbis<C> = string extends keyof C ? unknown : [LooseAbiContracts<C>] extends [never]
  ? unknown
  : { contracts: { [N in LooseAbiContracts<C>]: { abi: 'declare this ABI `as const` (or build it with parseAbi) so handlers are typed' } } }

/** Factory placements whose `parameter` isn't an input of the factory event (a typo would index no children). */
type BadFactory<P> = P extends { factory: { event: { inputs: readonly (infer I)[] }; parameter: infer X } }
  ? X extends (I extends { name?: infer Nm } ? Nm : never) ? false : true
  : false
/** Factory placements whose `contract` isn't a contract of this config. */
type BadFactoryContract<P, Names> = P extends { factory: { contract: infer X } } ? (X extends Names ? false : true) : false
type PlacementsOf<T> = T extends { chain: string } ? T : T extends { chain: infer M } ? M[keyof M] : never
type BadFactoryContracts<C> = { [N in keyof C]: BadFactory<PlacementsOf<C[N]>> extends false ? never : N }[keyof C]
type BadFactoryParents<C> = { [N in keyof C]: BadFactoryContract<PlacementsOf<C[N]>, keyof C & string> extends false ? never : N }[keyof C]
type RequireValidFactories<C> = string extends keyof C ? unknown : [BadFactoryContracts<C> | BadFactoryParents<C>] extends [never]
  ? unknown
  : {
      contracts: { [N in BadFactoryContracts<C>]: { 'factory.parameter must name an input of factory.event': true } } & {
        [N in BadFactoryParents<C>]: { 'factory.contract must name a contract of this config': true }
      }
    }

export function createIndexer<const S extends Schema, const Ch extends Record<string, ChainConfig>, const C extends Record<string, ContractConfig<Abi, Extract<keyof Ch, string>>>>(
  config: IndexerConfig<S, C, Ch> & RequireConstAbis<C> & RequireValidFactories<C>,
) {
  return new Indexer<S, C, Ch>(config)
}

/** Backend and location for the startup log, without credentials. */
function describeDatabase(database: string, pgSchema = 'public') {
  if (!isPostgresUrl(database)) return `sqlite ${database}`
  try {
    const u = new URL(database)
    return `postgres ${u.hostname}${u.port ? `:${u.port}` : ''}${u.pathname} (schema ${pgSchema})`
  } catch {
    return `postgres (schema ${pgSchema})`
  }
}

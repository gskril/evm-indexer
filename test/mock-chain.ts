/**
 * In-process fake EVM JSON-RPC (HTTP + websocket newHeads) whose canonical
 * chain can be rewritten to simulate reorgs.
 */
import { encodeAbiParameters, hexToBytes, keccak256, pad, parseAbi, toEventSelector, toHex } from 'viem'

export const COUNTER = '0x00000000000000000000000000000000000c0de1'
export const COUNTER2 = '0x00000000000000000000000000000000000c0de2'
export const counterAbi = parseAbi(['event Inc(address indexed who, uint256 amount)', 'function value() view returns (uint256)'])
export const INC = toEventSelector(counterAbi[0])
/** A registry: links child registries with Link(child) and emits Inc like a counter. */
export const registryAbi = parseAbi(['event Inc(address indexed who, uint256 amount)', 'event Link(address indexed child)'])
export const LINK = toEventSelector(registryAbi[1])
const EOA = '0x000000000000000000000000000000000000beef'
const ARBOS = '0x00000000000000000000000000000000000a4b05'

/** An Inc(who, amount) log, or with `link` a Link(child = who) log. */
export type MockLog = { who: `0x${string}`; amount: bigint; address?: `0x${string}`; link?: true }
type Block = { number: number; hash: `0x${string}`; parentHash: `0x${string}`; timestamp: number; logs: MockLog[]; bloom: `0x${string}` }

function bloomOf(values: `0x${string}`[]): `0x${string}` {
  const b = new Uint8Array(256)
  for (const v of values) {
    const h = hexToBytes(keccak256(v))
    for (let i = 0; i < 6; i += 2) {
      const bit = ((h[i]! << 8) | h[i + 1]!) & 0x7ff
      b[255 - Math.floor(bit / 8)]! |= 1 << (bit % 8)
    }
  }
  return toHex(b)
}

export class MockChain {
  blocks: Block[] = []
  finalizedLag = 5
  archive = true
  calls: Record<string, number> = {}
  getLogsCalls: any[] = []
  server!: ReturnType<typeof Bun.serve>
  private sockets = new Set<any>()
  /** When true, every block starts with an Arbitrum-style ArbOS internal tx (type 0x6a, nonce 0, never increments). */
  arbitrumSystemTx = false
  /** When true, ws accepts connections but never sends heads (to test the stale watchdog). */
  wsSilent = false
  /** When true, every HTTP request fails with 503 (websocket heads still flow unless wsSilent). */
  rpcDown = false
  /** HTTP doesn't know the newest N blocks by hash yet, and answers eth_getLogs for them with [] (a lagging provider). */
  httpBehind = 0
  /** Reject ranged eth_getLogs returning more logs than this, like zkSync's public RPC (suggests a smaller range). */
  maxLogs = Infinity
  /** Reject ranged eth_getLogs spanning more blocks than this, like a provider's block-range limit. */
  maxRange = Infinity

  constructor(n: number, logsAt: (i: number) => MockLog[] = () => [], readonly chainId = 31337) {
    for (let i = 0; i <= n; i++) this.push(logsAt(i), 'a')
  }

  private push(logs: MockLog[], fork: string) {
    const number = this.blocks.length
    const parentHash = number === 0 ? (`0x${'0'.repeat(64)}` as const) : this.blocks[number - 1]!.hash
    const hash = keccak256(toHex(`${fork}:${number}:${parentHash}`))
    const bloom = logs.length ? bloomOf([...new Set(logs.map((l) => l.address ?? COUNTER)), INC, ...(logs.some((l) => l.link) ? [LINK] : [])]) : (`0x${'0'.repeat(511)}1` as `0x${string}`) // nonzero, no match
    this.blocks.push({ number, hash, parentHash, timestamp: 1_000 + number * 2, logs, bloom })
  }

  mine(logs: MockLog[] = [], fork = 'a') {
    this.push(logs, fork)
    this.broadcast(this.blocks.at(-1)!)
  }

  /** Drop the last `depth` blocks and mine `replacement` on a new fork. */
  reorg(depth: number, replacement: MockLog[][], fork = 'b' + Math.random()) {
    this.blocks.length -= depth
    for (const logs of replacement) this.push(logs, fork)
    this.broadcast(this.blocks.at(-1)!)
  }

  head() { return this.blocks.length - 1 }

  /** Ground truth totals from the canonical chain. */
  totals(address: string = COUNTER): Map<string, bigint> {
    const t = new Map<string, bigint>()
    for (const b of this.blocks) for (const l of b.logs) if ((l.address ?? COUNTER) === address && !l.link) t.set(l.who.toLowerCase(), (t.get(l.who.toLowerCase()) ?? 0n) + l.amount)
    return t
  }

  private header(b: Block, full = false) {
    return {
      number: toHex(b.number), hash: b.hash, parentHash: b.parentHash, timestamp: toHex(b.timestamp), logsBloom: b.bloom,
      transactions: [
        ...(this.arbitrumSystemTx ? [{ hash: keccak256(toHex(`sys${b.hash}`)), from: ARBOS, nonce: '0x0', type: '0x6a' }] : []),
        { hash: keccak256(toHex(`tx${b.hash}`)), from: EOA, nonce: toHex(b.number), type: '0x2' },
      ].map((t) => (full ? t : t.hash)),
    }
  }
  private rawLogs(b: Block) {
    return b.logs.map((l, i) => ({
      address: l.address ?? COUNTER, topics: l.link ? [LINK, pad(l.who)] : [INC, pad(l.who)], data: l.link ? '0x' : encodeAbiParameters([{ type: 'uint256' }], [l.amount]),
      blockNumber: toHex(b.number), blockHash: b.hash, transactionHash: keccak256(toHex(`tx${b.hash}`)), logIndex: toHex(i), removed: false,
    }))
  }
  private blockAt(tag: string): Block | undefined {
    if (tag === 'latest') return this.blocks.at(-1)
    if (tag === 'finalized') return this.blocks[Math.max(0, this.head() - this.finalizedLag)]
    return this.blocks[Number(tag)]
  }

  handle(method: string, params: any[]): any {
    this.calls[method] = (this.calls[method] ?? 0) + 1
    switch (method) {
      case 'eth_chainId': return toHex(this.chainId)
      case 'eth_blockNumber': return toHex(this.head())
      case 'eth_getCode': return '0x6000'
      case 'eth_getBlockByNumber': { const b = this.blockAt(params[0]); return b ? this.header(b, params[1]) : null }
      case 'eth_getBlockByHash': { const b = this.blocks.find((x) => x.hash === params[0]); return b && b.number <= this.head() - this.httpBehind ? this.header(b, params[1]) : null }
      case 'eth_getTransactionCount': return this.archive && params[0] !== ARBOS ? toHex(Number(params[1]) + 1) : '0x0'
      case 'eth_getTransactionReceipt': {
        const sys = this.blocks.find((x) => keccak256(toHex(`sys${x.hash}`)) === params[0])
        if (sys) return { transactionHash: params[0], blockNumber: toHex(sys.number), logs: [] }
        const b = this.blocks.find((x) => keccak256(toHex(`tx${x.hash}`)) === params[0])
        return b ? { transactionHash: params[0], blockNumber: toHex(b.number), logs: [{ logIndex: '0x0' }] } : null
      }
      case 'eth_getLogs': {
        const f = params[0]
        this.getLogsCalls.push(f)
        const addrs = f.address ? [f.address].flat().map((a: string) => a.toLowerCase()) : undefined
        let bs: Block[]
        if (f.blockHash) {
          const b = this.blocks.find((x) => x.hash === f.blockHash)
          if (!b) throw { code: -32000, message: 'unknown block' }
          if (b.number > this.head() - this.httpBehind) return []
          bs = [b]
        } else bs = this.blocks.slice(Number(f.fromBlock), Number(f.toBlock) + 1)
        const logs = bs.flatMap((b) => this.rawLogs(b))
        // Preflight asks for unfiltered logs of a block; return a stub so the tx is found.
        if (!addrs && !f.topics) return bs.map((b) => ({ logIndex: '0x0', transactionHash: keccak256(toHex(`tx${b.hash}`)) }))
        const from = Number(f.fromBlock)
        if (!f.blockHash && Number(f.toBlock) - from + 1 > this.maxRange) {
          throw { code: -32602, message: `eth_getLogs is limited to a ${this.maxRange} block range` }
        }
        const t0 = f.topics?.[0] === undefined || f.topics[0] === null ? undefined : [f.topics[0]].flat()
        const out = logs.filter((l) => (!addrs || addrs.includes(l.address)) && (!t0 || t0.includes(l.topics[0])))
        if (!f.blockHash && out.length > this.maxLogs) {
          const end = Number(out[this.maxLogs - 1]!.blockNumber)
          throw { code: -32602, message: `Query returned more than ${this.maxLogs} results. Try with this block range [${toHex(from)}, ${toHex(Math.max(from, end - 1))}].` }
        }
        return out
      }
      case 'eth_call': return encodeAbiParameters([{ type: 'uint256' }], [BigInt(this.head())])
      default: throw { code: -32601, message: `method ${method} not supported` }
    }
  }

  private broadcast(b: Block) {
    if (this.wsSilent) return
    for (const ws of this.sockets) ws.send(JSON.stringify({ jsonrpc: '2.0', method: 'eth_subscription', params: { subscription: '0x1', result: this.header(b) } }))
  }

  closeSockets() { for (const ws of this.sockets) ws.close() }

  start() {
    const self = this
    this.server = Bun.serve({
      port: 0,
      async fetch(req, server) {
        if (server.upgrade(req, { data: undefined })) return
        if (self.rpcDown) return new Response('down', { status: 503 })
        const body = await req.json()
        const one = (r: any) => {
          try { return { jsonrpc: '2.0', id: r.id, result: self.handle(r.method, r.params) } }
          catch (e: any) { return { jsonrpc: '2.0', id: r.id, error: { code: e.code ?? -32000, message: e.message ?? String(e) } } }
        }
        return Response.json(Array.isArray(body) ? body.map(one) : one(body))
      },
      websocket: {
        open(ws) { self.sockets.add(ws) },
        close(ws) { self.sockets.delete(ws) },
        message(ws, m) {
          const d = JSON.parse(String(m))
          if (d.method === 'eth_subscribe') ws.send(JSON.stringify({ jsonrpc: '2.0', id: d.id, result: '0x1' }))
        },
      },
    })
    return this
  }
  get url() { return `http://localhost:${this.server.port}` }
  get wsUrl() { return `ws://localhost:${this.server.port}` }
  stop() { this.server.stop(true) }
}

// Live run on a real chain: verified catch-up of the unfinalized range, then tip-following over ws.
//   RPC=... WS=... CHAIN=324 TOKEN=0x... BACK=20000 SECS=180 bun scripts/live-demo.ts
import { parseAbi } from 'viem'
import { createIndexer, t, table } from '../src/index.ts'
import { HttpRpc } from '../src/rpc.ts'
const RPC = process.env.RPC!, WS = process.env.WS, SECS = Number(process.env.SECS ?? 180)
const head = BigInt(await new HttpRpc({ urls: [RPC] }).request('eth_blockNumber', []))
const ix = createIndexer({
  chains: { main: { id: Number(process.env.CHAIN ?? 324), rpc: RPC, ws: WS } },
  database: ':memory:',
  schema: { transfers: table({ id: t.text().primaryKey(), from: t.hex().notNull(), to: t.hex().notNull(), value: t.bigint().notNull() }) },
  contracts: { Token: { chain: 'main', abi: parseAbi(['event Transfer(address indexed from, address indexed to, uint256 value)']), address: process.env.TOKEN as `0x${string}`, startBlock: head - BigInt(process.env.BACK ?? 20000) } },
})
ix.on('Token:Transfer', ({ event, db }) => db.insert('transfers', { id: event.id, from: event.args.from, to: event.args.to, value: event.args.value }))
await ix.start()
const c = () => ix.chain('main')
const t0 = Date.now(), start = c().cursor, req0 = { ...c().rpc.stats.requests }
setInterval(() => console.log(`t+${((Date.now() - t0) / 1000) | 0}s block=${c().cursor} mode=${c().headMode} rpc=${ix.totalRequests()} tipBlocks=${c().metrics.tipBlocks} bloomSkipped=${c().metrics.tipBlocksSkippedByBloom} logs=${c().metrics.logs}`), 30_000)
setTimeout(async () => {
  const live: Record<string, number> = {}
  for (const [k, v] of Object.entries(c().rpc.stats.requests)) live[k] = v - (req0[k] ?? 0)
  console.log(JSON.stringify({ liveSeconds: SECS, blocksFollowed: Number(c().cursor - start), metrics: c().metrics, totalRequests: c().rpc.stats.requests, requestsAfterBackfill: live, errors: c().rpc.stats.errors }, null, 2))
  await ix.close(); process.exit(0)
}, SECS * 1000)

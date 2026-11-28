// Live run on a real chain: verified catch-up of the unfinalized range, then tip-following over ws.
import { parseAbi } from 'viem'
import { createIndexer } from '../src/index.ts'
import { HttpRpc } from '../src/rpc.ts'
const RPC = process.env.RPC!, WS = process.env.WS, SECS = Number(process.env.SECS ?? 180)
const head = BigInt(await new HttpRpc({ urls: [RPC] }).request('eth_blockNumber', []))
const ix = createIndexer({
  chainId: Number(process.env.CHAIN ?? 324), rpc: RPC, ws: WS, database: ':memory:',
  schema: { transfers: { primaryKey: 'id', columns: { id: 'text', from: 'hex', to: 'hex', value: 'bigint' } } },
  contracts: { Token: { abi: parseAbi(['event Transfer(address indexed from, address indexed to, uint256 value)']), address: process.env.TOKEN as any, startBlock: head - BigInt(process.env.BACK ?? 20000) } },
})
ix.on('Token:Transfer', ({ event, db }) => db.insert('transfers', { id: event.id, from: event.args.from, to: event.args.to, value: event.args.value }))
await ix.start()
const t0 = Date.now(), start = ix.currentBlock, req0 = { ...ix.rpc.stats.requests }
setInterval(() => console.log(`t+${((Date.now() - t0) / 1000) | 0}s block=${ix.currentBlock} mode=${ix.headMode} rpc=${ix.totalRequests()} tipBlocks=${ix.metrics.tipBlocks} bloomSkipped=${ix.metrics.tipBlocksSkippedByBloom} logs=${ix.metrics.logs}`), 30_000)
setTimeout(() => {
  const live: Record<string, number> = {}
  for (const [k, v] of Object.entries(ix.rpc.stats.requests)) live[k] = v - (req0[k] ?? 0)
  console.log(JSON.stringify({ liveSeconds: SECS, blocksFollowed: Number(ix.currentBlock - start), metrics: ix.metrics, totalRequests: ix.rpc.stats.requests, requestsAfterBackfill: live, errors: ix.rpc.stats.errors }, null, 2))
  ix.stop(); process.exit(0)
}, SECS * 1000)

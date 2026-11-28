// Empirically validate the logs bloom on a chain: every block that has a matching
// log must pass the bloom test (no false negatives), and measure how often random
// blocks pass (false positive rate => how many eth_getLogs we'd still make at tip).
import { HttpRpc, hex } from '../src/rpc.ts'
import { bloomMayMatch, inBloom } from '../src/bloom.ts'
import { toEventSelector } from 'viem'
const rpc = new HttpRpc({ urls: [process.env.RPC!] })
const addrs = ['0x5A7d6b2F92C77FAD6CCaBd7EE0624E64907Eaf3E', '0xb83FF6501214ddF40C91C9565d095400f3F45746', '0x76705327e682F2d96943280D99464Ab61219e34f', '0xEEEa739a8b6fB1b8f703E23C9Be03CeeA643b160', '0x0400E6bc22B68686Fb197E91f66E199C6b0DDD6a'].map(a => a.toLowerCase())
const topics = ['event DelegateChanged(address indexed delegator, address indexed fromDelegate, address indexed toDelegate)', 'event DelegateVotesChanged(address indexed delegate, uint256 previousBalance, uint256 newBalance)', 'event VoteCast(address indexed voter, uint256 proposalId, uint8 support, uint256 weight, string reason)'].map(e => toEventSelector(e))
const head = BigInt(await rpc.request('eth_blockNumber', []))
// 1) blocks that DO contain matching logs (recent-ish window + older window)
let tested = 0, falseNeg = 0
for (const start of [head - 200_000n, 60_000_000n, 45_000_000n]) {
  const logs: any[] = await rpc.request('eth_getLogs', [{ fromBlock: hex(start), toBlock: hex(start + 9_999n), address: addrs, topics: [topics] }])
  const blocks = [...new Set(logs.map(l => l.blockNumber))].slice(0, 300)
  const hdrs = await rpc.batch<any>(blocks.map(b => ({ method: 'eth_getBlockByNumber', params: [b, false] })))
  for (const h of hdrs) {
    tested++
    const blockLogs = logs.filter(l => l.blockNumber === h.number)
    const ok = blockLogs.every(l => inBloom(h.logsBloom, l.address) && inBloom(h.logsBloom, l.topics[0]))
    if (!ok) { falseNeg++; console.log('FALSE NEGATIVE at', parseInt(h.number)) }
  }
  console.log(`window ${start}: ${logs.length} logs in ${blocks.length} blocks checked`)
}
// 2) random recent blocks: how many pass the bloom test without having logs
const sample = Array.from({ length: 500 }, (_, i) => head - BigInt(i * 37))
const hdrs = await rpc.batch<any>(sample.map(b => ({ method: 'eth_getBlockByNumber', params: [hex(b), false] })))
const pass = hdrs.filter(h => bloomMayMatch(h.logsBloom, addrs, topics)).length
const zero = hdrs.filter(h => /^0x0+$/.test(h.logsBloom)).length
console.log({ blocksWithLogsTested: tested, falseNeg, randomSample: sample.length, bloomPass: pass, zeroBlooms: zero, stats: rpc.stats.requests })

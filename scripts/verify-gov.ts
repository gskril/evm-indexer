// Ground-truth check: compare indexed state against contract view calls at the stop block.
import { Database } from 'bun:sqlite'
import { decodeFunctionResult, encodeFunctionData, parseAbi } from 'viem'
import { HttpRpc, RpcError, hex } from '../src/rpc.ts'
const [dbPath, blockStr] = process.argv.slice(2)
const block = hex(BigInt(blockStr!))
const rpc = new HttpRpc({ urls: [process.env.RPC!], maxBatchSize: 20, maxInFlight: 2, retries: 8 })
const db = new Database(dbPath!, { readonly: true })
const big = (s: string | null) => (s === null ? null : BigInt(s))
const TOKEN = '0x5A7d6b2F92C77FAD6CCaBd7EE0624E64907Eaf3E'
const abi = parseAbi([
  'function getVotes(address) view returns (uint256)',
  'function delegates(address) view returns (address)',
  'function proposalVotes(uint256) view returns (uint256 against, uint256 forVotes, uint256 abstain)',
  'function minted() view returns (uint256)',
])
async function calls(items: { to: string; fn: string; args: any[] }[]) {
  const res = await rpc.batch<string>(items.map((i) => ({ method: 'eth_call', params: [{ to: i.to, data: encodeFunctionData({ abi, functionName: i.fn as any, args: i.args as any }) }, block] })))
  return res.map((r, i) => (r instanceof RpcError ? r : decodeFunctionResult({ abi, functionName: items[i]!.fn as any, data: r as any })))
}
let bad = 0, errs = 0
// 1. votes for every account with a votes value
const accts = db.query('SELECT address, delegate, votes FROM account').all() as any[]
const withVotes = accts.filter((a) => a.votes !== null)
const r1 = await calls(withVotes.map((a) => ({ to: TOKEN, fn: 'getVotes', args: [a.address] })))
withVotes.forEach((a, i) => { if (r1[i] instanceof RpcError) { errs++; return }; if (r1[i] !== big(a.votes)) { if (bad++ < 5) console.log('votes mismatch', a.address, a.votes && big(a.votes), r1[i]) } })
// 2. delegate for every account that has a delegate
const withDel = accts.filter((a) => a.delegate !== null)
const r2 = await calls(withDel.map((a) => ({ to: TOKEN, fn: 'delegates', args: [a.address] })))
withDel.forEach((a, i) => { if (String(r2[i]).toLowerCase() !== a.delegate) { if (bad++ < 10) console.log('delegate mismatch', a.address, a.delegate, r2[i]) } })
// 3. proposal tallies
const props = db.query('SELECT id, governor, forVotes, againstVotes, abstainVotes FROM proposal').all() as any[]
const r3 = await calls(props.map((p) => ({ to: p.governor, fn: 'proposalVotes', args: [big(p.id)] })))
props.forEach((p, i) => {
  const [against, forV, abstain] = r3[i] as any
  if (against !== big(p.againstVotes) || forV !== big(p.forVotes) || abstain !== big(p.abstainVotes)) { if (bad++ < 15) console.log('tally mismatch', p.id) }
})
// 4. capped minters
const mints = db.query('SELECT address, minted FROM cappedMinter').all() as any[]
const r4 = await calls(mints.map((m) => ({ to: m.address, fn: 'minted', args: [] })))
mints.forEach((m, i) => { if (r4[i] !== big(m.minted)) { if (bad++ < 20) console.log('minted mismatch', m.address, big(m.minted), r4[i]) } })
const counts = Object.fromEntries((db.query("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '\\_%' ESCAPE '\\' AND name NOT LIKE 'sqlite%'").all() as any[]).map((t) => [t.name, (db.query(`SELECT count(*) c FROM "${t.name}"`).get() as any).c]))
console.log({ checked: { votes: withVotes.length, delegates: withDel.length, proposals: props.length, cappedMinters: mints.length }, mismatches: bad, rpcErrors: errs, counts })

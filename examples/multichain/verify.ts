/**
 * Ground-truth check for examples/multichain: compares indexed rows with on-chain view calls
 * at each chain's indexed cursor. Run after the indexer has stopped (or while it runs).
 *
 *   ALCHEMY_KEY=... DB=multi.db bun examples/multichain/verify.ts [samplesPerChain=25]
 */
import { decodeFunctionResult, encodeFunctionData } from 'viem'

import { createReader } from '../../src/index.ts'
import { HttpRpc, RpcError, hex } from '../../src/rpc.ts'
import { factoryAbi, votesAbi } from './index.ts'
import { schema } from './schema.ts'

const env = process.env
const N = Number(process.argv[2] ?? 25)
const db = createReader(schema, { database: env.DATABASE_URL ?? env.DB ?? 'multi.db', databaseSchema: env.DATABASE_SCHEMA })
const nets: Record<number, [string, string]> = { 1: ['mainnet', 'eth-mainnet'], 42161: ['arbitrum', 'arb-mainnet'], 10: ['optimism', 'opt-mainnet'], 8453: ['base', 'base-mainnet'], 324: ['zksync', 'zksync-mainnet'] }
const tokens: Record<number, `0x${string}`> = { 1: '0xC18360217D8F7Ab5e7c516566761Ea12Ce7F9D72', 42161: '0x912CE59144191C1204E64559FE8253a0e49E6548', 10: '0x4200000000000000000000000000000000000042', 324: '0x5A7d6b2F92C77FAD6CCaBd7EE0624E64907Eaf3E' }
const FACTORY = '0x33128a8fC17869897dcE68Ed026d694621f6FDfD'

// Cursors live in the internal _meta table: cursor:<instance>:<chainId>, instance = live_build.
const { sql } = await import('kysely')
const meta = sql.table(env.DATABASE_SCHEMA ? `${env.DATABASE_SCHEMA}._meta` : '_meta')
const live = (await sql<{ value: string }>`SELECT value FROM ${meta} WHERE key = 'live_build'`.execute(db)).rows[0]?.value
if (!live) throw new Error('no live build in this database')
const cursorOf = async (chainId: number) => BigInt((await sql<{ value: string }>`SELECT value FROM ${meta} WHERE key = ${`cursor:${live}:${chainId}`}`.execute(db)).rows[0]!.value)

let bad = 0, checked = 0
const summary: Record<string, unknown> = {}
for (const [idStr, [name, net]] of Object.entries(nets)) {
  const chainId = Number(idStr)
  const rpc = new HttpRpc({ urls: [`https://${net}.g.alchemy.com/v2/${env.ALCHEMY_KEY}`], maxBatchSize: 25 })
  const cursor = await cursorOf(chainId)
  const call = async (to: string, abi: any, functionName: string, args: any[]) => {
    const r = await rpc.batch<string>(args.map((a) => ({ method: 'eth_call', params: [{ to, data: encodeFunctionData({ abi, functionName, args: a }) }, hex(cursor)] })))
    return r.map((x) => (x instanceof RpcError ? x : decodeFunctionResult({ abi, functionName, data: x as `0x${string}` })))
  }
  const s: Record<string, unknown> = { cursor: String(cursor) }
  if (tokens[chainId]) {
    const ds = await db.selectFrom('delegate').selectAll().where('chainId', '=', chainId).orderBy('block', 'desc').limit(N).execute()
    const votes = await call(tokens[chainId]!, votesAbi, 'getVotes', ds.map((d) => [d.address]))
    const vBad = ds.filter((d, i) => votes[i] !== d.votes)
    for (const d of vBad.slice(0, 3)) console.log(`[${name}] votes mismatch ${d.address}: indexed ${d.votes}, chain ${votes[ds.indexOf(d)]}`)
    const dl = await db.selectFrom('delegation').selectAll().where('chainId', '=', chainId).orderBy('block', 'desc').limit(N).execute()
    const dels = await call(tokens[chainId]!, votesAbi, 'delegates', dl.map((d) => [d.delegator]))
    const dBad = dl.filter((d, i) => String(dels[i]).toLowerCase() !== d.delegate)
    for (const d of dBad.slice(0, 3)) console.log(`[${name}] delegate mismatch ${d.delegator}: indexed ${d.delegate}, chain ${dels[dl.indexOf(d)]}`)
    const totals = await db.selectFrom('delegate').select((eb) => eb.fn.countAll<number>().as('n')).where('chainId', '=', chainId).executeTakeFirst()
    Object.assign(s, { delegates: Number(totals?.n ?? 0), votesChecked: ds.length, votesBad: vBad.length, delegationsChecked: dl.length, delegationsBad: dBad.length })
    bad += vBad.length + dBad.length
    checked += ds.length + dl.length
  }
  if (chainId === 8453) {
    const ps = await db.selectFrom('pool').selectAll().where('chainId', '=', chainId).orderBy('block', 'desc').limit(N).execute()
    const got = await call(FACTORY, factoryAbi, 'getPool', ps.map((p) => [p.token0, p.token1, p.fee]))
    const pBad = ps.filter((p, i) => String(got[i]).toLowerCase() !== p.address)
    for (const p of pBad.slice(0, 3)) console.log(`[${name}] pool mismatch ${p.address}: chain ${got[ps.indexOf(p)]}`)
    const totals = await db.selectFrom('pool').select((eb) => eb.fn.countAll<number>().as('n')).where('chainId', '=', chainId).executeTakeFirst()
    Object.assign(s, { pools: Number(totals?.n ?? 0), poolsChecked: ps.length, poolsBad: pBad.length })
    bad += pBad.length
    checked += ps.length
  }
  s.rpcRequests = Object.values(rpc.stats.requests).reduce((a, b) => a + b, 0)
  summary[name] = s
}
console.log(JSON.stringify(summary, null, 2))
console.log(bad === 0 ? `OK: ${checked} rows match the chain` : `FAIL: ${bad} of ${checked} rows differ`)
await db.destroy()
process.exit(bad === 0 ? 0 : 1)

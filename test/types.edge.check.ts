/** More compile-time checks (see types.check.ts): strict handler keys/args and exact db patches. */
import { parseAbi } from 'viem'
import { createIndexer, type Row, t, table } from '../src/index.ts'
import { COUNTER, counterAbi } from './mock-chain.ts'

const schema = {
  acct: table({ address: t.hex().primaryKey(), votes: t.bigint().notNull(), note: t.text(), meta: t.json<{ tags: string[] }>(), live: t.bool() }),
  pair: table({ chainId: t.int(), who: t.hex(), n: t.int().notNull() }, { primaryKey: ['chainId', 'who'] }),
}
const overloadAbi = parseAbi(['event Transfer(address indexed from, address indexed to, uint256 value)', 'event Approval(address indexed owner, address indexed spender, uint256 value)', 'function balanceOf(address) view returns (uint256)'])
const looseAbi: any[] = [...counterAbi]

const contracts = {
  C: { abi: counterAbi, chain: 'a', address: COUNTER, startBlock: 0 },
  Multi: { abi: overloadAbi, chain: { a: { address: COUNTER, startBlock: 0 }, b: { address: COUNTER, startBlock: 5 } } },
  Fac: { abi: counterAbi, chain: 'b', startBlock: 0, factory: { address: COUNTER, event: overloadAbi[0], parameter: 'to' } },
} as const

const ix = createIndexer({ chains: { a: { id: 1, rpc: 'http://x' }, b: { id: 2, rpc: 'http://y' } }, database: ':memory:', schema, contracts })

ix.on('Multi:Transfer', async ({ event, db }) => {
  const n: 'Transfer' = event.name
  const from: `0x${string}` = event.args.from
  const v: bigint = event.args.value
  // @ts-expect-error Approval arg, not Transfer
  event.args.owner
  // @ts-expect-error value is bigint, not number
  const bad: number = event.args.value
  // @ts-expect-error unknown column on insert (excess property)
  await db.insert('acct', { address: from, votes: v, bogus: 1 })
  // @ts-expect-error number where bigint expected
  await db.insert('acct', { address: from, votes: 1 })
  // @ts-expect-error plain string for a hex column
  await db.insert('acct', { address: 'abc', votes: v })
  // @ts-expect-error null for a NOT NULL column
  await db.insert('acct', { address: from, votes: null })
  // @ts-expect-error wrong json shape
  await db.insert('acct', { address: from, votes: v, meta: { tags: [1] } })
  // @ts-expect-error bool column given a number
  await db.insert('acct', { address: from, votes: v, live: 1 })
  // @ts-expect-error upsert patch: wrong type
  await db.upsert('acct', { address: from, votes: v }, { votes: 'x' })
  // @ts-expect-error upsert patch: unknown column
  await db.upsert('acct', { address: from, votes: v }, { bogus: 1 })
  // @ts-expect-error upsert patch: primary key can't change
  await db.upsert('acct', { address: from, votes: v }, { address: from })
  // @ts-expect-error upsert callback returns wrong type
  await db.upsert('acct', { address: from, votes: v }, (r) => ({ votes: r.note }))
  // @ts-expect-error upsert callback returns unknown column
  await db.upsert('acct', { address: from, votes: v }, (r) => ({ votes: r.votes, bogus: 1 }))
  // @ts-expect-error update callback returns unknown column
  await db.update('acct', { address: from }, (r) => ({ votes: r.votes + 1n, bogus: 1 }))
  // @ts-expect-error update: primary key can't change
  await db.update('acct', { address: from }, { address: from })
  // @ts-expect-error find on a composite key needs every key column
  await db.find('pair', { chainId: 1 })
  // @ts-expect-error delete: non-key column
  await db.delete('acct', { votes: v })
  // @ts-expect-error key value wrong type
  await db.delete('pair', { chainId: '1', who: from })
  const row = await db.find('pair', { chainId: 1, who: from })
  const cnt: number | undefined = row?.n
  // @ts-expect-error unknown column on a found row
  row?.bogus
  return [n, cnt, bad]
})
ix.on('Multi:Approval', ({ event }) => { const o: `0x${string}` = event.args.owner; return o })
ix.on('Fac:Inc', ({ event }) => { const a: bigint = event.args.amount; return a })
// @ts-expect-error event exists on another contract only
ix.on('C:Transfer', () => {})
// @ts-expect-error a function, not an event
ix.on('Multi:balanceOf', () => {})
// @ts-expect-error missing contract prefix
ix.on('Inc', () => {})

// @ts-expect-error an ABI typed as any/Abi is rejected: handlers couldn't be typed
createIndexer({ chains: { a: { id: 1, rpc: 'http://x' } }, database: ':memory:', schema, contracts: { L: { abi: looseAbi, chain: 'a', address: COUNTER, startBlock: 0 } } })
// @ts-expect-error an ABI typed as viem's generic Abi is rejected too
createIndexer({ chains: { a: { id: 1, rpc: 'http://x' } }, database: ':memory:', schema, contracts: { L: { abi: counterAbi as import('viem').Abi, chain: 'a', address: COUNTER, startBlock: 0 } } })
// an ABI with no events is still allowed (e.g. only used for readContract)
createIndexer({ chains: { a: { id: 1, rpc: 'http://x' } }, database: ':memory:', schema, contracts: { V: { abi: parseAbi(['function value() view returns (uint256)']), chain: 'a', address: COUNTER, startBlock: 0 } } })

// Regressions caught in review: spreading the existing row, Partial<Row> helpers, and no bogus ABI error on other config mistakes.
ix.on('C:Inc', async ({ event, db }) => {
  await db.update('acct', { address: event.args.who }, (r) => ({ ...r, votes: r.votes + event.args.amount }))
  const bump = (r: Row<typeof schema.acct>): Partial<Row<typeof schema.acct>> => ({ votes: r.votes + 1n })
  await db.upsert('acct', { address: event.args.who, votes: 0n }, bump)
  // @ts-expect-error unknown column alongside a spread
  await db.update('acct', { address: event.args.who }, (r) => ({ ...r, bogus: 1 }))
})

// Factory parameter must be an input of the factory event, on single- and multi-chain placements.
const chains2 = { a: { id: 1, rpc: 'http://x' }, b: { id: 2, rpc: 'http://y' } }
createIndexer({ chains: chains2, database: ':memory:', schema, contracts: { F: { abi: counterAbi, chain: 'a', startBlock: 0, factory: { address: COUNTER, event: overloadAbi[0], parameter: 'to' } } } })
// @ts-expect-error not an input of Transfer
createIndexer({ chains: chains2, database: ':memory:', schema, contracts: { F: { abi: counterAbi, chain: 'a', startBlock: 0, factory: { address: COUNTER, event: overloadAbi[0], parameter: 'nope' } } } })
// @ts-expect-error not an input of Transfer (multi-chain placement)
createIndexer({ chains: chains2, database: ':memory:', schema, contracts: { F: { abi: counterAbi, chain: { a: { startBlock: 0 }, b: { startBlock: 0, factory: { address: COUNTER, event: overloadAbi[0], parameter: 'nope' } } } } } })

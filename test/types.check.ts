/**
 * Compile-time checks for the public typing (run by `bunx tsc --noEmit`; never executed).
 * Each `@ts-expect-error` must be an error, so a typing regression fails the typecheck.
 */
import { Kysely } from 'kysely'
import { parseAbi } from 'viem'

import { createIndexer, type Database, IndexerPlugin, type Insert, type Row, t, table } from '../src/index.ts'
import { COUNTER, counterAbi } from './mock-chain.ts'

const schema = {
  acct: table({ address: t.hex().primaryKey(), votes: t.bigint().notNull(), note: t.text(), meta: t.json<{ tags: string[] }>() }),
  pair: table({ chainId: t.int(), who: t.hex(), n: t.int().notNull() }, { primaryKey: ['chainId', 'who'] }),
}

// Row / Insert types
type Acct = Row<typeof schema.acct>
const a: Acct = { address: '0xab', votes: 1n, note: null, meta: { tags: [] } }
// @ts-expect-error votes is NOT NULL
const a2: Acct = { address: '0xab', votes: null, note: null, meta: null }
const i1: Insert<typeof schema.acct> = { address: '0xab', votes: 1n }
// @ts-expect-error votes is required on insert
const i2: Insert<typeof schema.acct> = { address: '0xab' }
// composite primary-key columns are NOT NULL even without .notNull()
const p: Row<typeof schema.pair> = { chainId: 1, who: '0x01', n: 2 }
// @ts-expect-error chainId is part of the primary key
const p2: Row<typeof schema.pair> = { chainId: null, who: '0x01', n: 2 }

const ix = createIndexer({
  chains: { a: { id: 1, rpc: 'http://x' } },
  database: ':memory:',
  schema,
  contracts: { C: { abi: counterAbi, chain: 'a', address: COUNTER, startBlock: 0 } },
})

ix.on('C:Inc', async ({ event, db, client, chain }) => {
  const amount: bigint = event.args.amount
  const who: `0x${string}` = event.args.who
  const id: number = chain.id
  // @ts-expect-error not an event arg
  event.args.nope
  await db.insert('acct', { address: who, votes: amount })
  // @ts-expect-error votes is required
  await db.insert('acct', { address: who })
  // @ts-expect-error unknown table
  await db.find('nope', { id: 1 })
  // @ts-expect-error wrong key column
  await db.find('acct', { votes: 1n })
  const r = await db.find('acct', { address: who })
  const v: bigint | undefined = r?.votes
  const n: string | null | undefined = r?.note
  const tags: string[] | undefined = r?.meta?.tags
  await db.update('acct', { address: who }, (row) => ({ votes: row.votes + amount }))
  // @ts-expect-error wrong value type
  await db.update('acct', { address: who }, { votes: 'x' })
  await db.upsert('pair', { chainId: id, who, n: 1 }, (row) => ({ n: row.n + 1 }))
  const value: bigint = await client.readContract({ abi: counterAbi, address: COUNTER, functionName: 'value' })
  // @ts-expect-error not a view function in the ABI
  await client.readContract({ abi: counterAbi, address: COUNTER, functionName: 'nope' })
  return [v, n, tags, value]
})
// @ts-expect-error unknown event
ix.on('C:Nope', () => {})
// @ts-expect-error unknown contract
ix.on('D:Inc', () => {})

// Factories pointing at a contract (recursive when it names itself), fixed addresses, or both
const registryAbi = parseAbi(['event Link(address indexed child)', 'event Inc(address indexed who, uint256 amount)'])
const recursive = createIndexer({
  chains: { a: { id: 1, rpc: 'http://x' }, b: { id: 2, rpc: 'http://y' } },
  database: ':memory:',
  schema,
  contracts: {
    Registry: { abi: registryAbi, chain: 'a', address: [COUNTER, COUNTER], startBlock: 0, factory: { contract: 'Registry', event: registryAbi[0], parameter: 'child', history: 'full' } },
    Leaf: { abi: counterAbi, chain: 'a', startBlock: 0, factory: { contract: 'Registry', address: [COUNTER], event: registryAbi[0], parameter: 'child' } },
    Multi: { abi: counterAbi, chain: { a: { startBlock: 0, factory: { address: COUNTER, event: registryAbi[0], parameter: 'child', history: 'fromDiscovery' } } } },
  },
})
recursive.on('Registry:Link', ({ event }) => event.args.child)
createIndexer({
  chains: { a: { id: 1, rpc: 'http://x' } },
  database: ':memory:',
  schema,
  // @ts-expect-error factory.contract must name a contract of this config
  contracts: { Registry: { abi: registryAbi, chain: 'a', address: COUNTER, startBlock: 0, factory: { contract: 'Registr', event: registryAbi[0], parameter: 'child' } } },
})
createIndexer({
  chains: { a: { id: 1, rpc: 'http://x' } },
  database: ':memory:',
  schema,
  // @ts-expect-error factory.contract must name a contract of this config (multi-chain form)
  contracts: { Registry: { abi: registryAbi, chain: { a: { address: COUNTER, startBlock: 0, factory: { contract: 'Nope', event: registryAbi[0], parameter: 'child' } } } } },
})
createIndexer({
  chains: { a: { id: 1, rpc: 'http://x' } },
  database: ':memory:',
  schema,
  // @ts-expect-error parameter must still name an input of the event with factory.contract
  contracts: { Registry: { abi: registryAbi, chain: 'a', address: COUNTER, startBlock: 0, factory: { contract: 'Registry', event: registryAbi[0], parameter: 'subregistry' } } },
})
createIndexer({
  chains: { a: { id: 1, rpc: 'http://x' } },
  database: ':memory:',
  schema,
  // @ts-expect-error a factory needs an address or a contract
  contracts: { Registry: { abi: registryAbi, chain: 'a', address: COUNTER, startBlock: 0, factory: { event: registryAbi[0], parameter: 'child' } } },
})
createIndexer({
  chains: { a: { id: 1, rpc: 'http://x' } },
  database: ':memory:',
  schema,
  // @ts-expect-error unknown history mode
  contracts: { Registry: { abi: registryAbi, chain: 'a', address: COUNTER, startBlock: 0, factory: { contract: 'Registry', event: registryAbi[0], parameter: 'child', history: 'all' } } },
})

// Reader types (in-process and standalone Kysely)
async function reads() {
  const rows = await ix.db.selectFrom('acct').select(['address', 'votes']).where('votes', '>', 0n).orderBy('votes', 'desc').execute()
  const top: bigint = rows[0]!.votes
  // @ts-expect-error unknown column
  await ix.db.selectFrom('acct').select('nope').execute()
  const standalone = new Kysely<Database<typeof schema>>({ dialect: undefined as any, plugins: [new IndexerPlugin(schema)] })
  const pairs = await standalone.selectFrom('pair').selectAll().execute()
  const pn: number = pairs[0]!.n
  return [top, pn]
}

export { a, a2, i1, i2, p, p2, reads }

/**
 * Five chains, one database: governance-token delegation on mainnet (ENS), Arbitrum (ARB),
 * OP Mainnet (OP) and zkSync (ZK) with one shared ABI, plus Uniswap V3 pool creation on Base.
 *
 *   ALCHEMY_KEY=... DB=multi.db PORT=42069 bun examples/multichain/index.ts
 *   DATABASE_URL=postgres://... works too. Start offsets (blocks before head) via BACK_<CHAIN>.
 */
import { parseAbi } from 'viem'

import { createIndexer } from '../../src/index.ts'
import { schema } from './schema.ts'

const env = process.env
const key = env.ALCHEMY_KEY
if (!key) throw new Error('set ALCHEMY_KEY')
const alchemy = (net: string) => ({ rpc: `https://${net}.g.alchemy.com/v2/${key}`, ws: env.NO_WS ? undefined : `wss://${net}.g.alchemy.com/v2/${key}` })
const back = (chain: string, d: number) => -Number(env[`BACK_${chain.toUpperCase()}`] ?? d)

export const votesAbi = parseAbi([
  'event DelegateChanged(address indexed delegator, address indexed fromDelegate, address indexed toDelegate)',
  'event DelegateVotesChanged(address indexed delegate, uint256 previousVotes, uint256 newVotes)',
  'function getVotes(address account) view returns (uint256)',
  'function delegates(address account) view returns (address)',
])
export const factoryAbi = parseAbi([
  'event PoolCreated(address indexed token0, address indexed token1, uint24 indexed fee, int24 tickSpacing, address pool)',
  'function getPool(address, address, uint24) view returns (address)',
])

export const indexer = createIndexer({
  chains: {
    mainnet: { id: 1, ...alchemy('eth-mainnet') },
    arbitrum: { id: 42161, ...alchemy('arb-mainnet') },
    optimism: { id: 10, ...alchemy('opt-mainnet') },
    base: { id: 8453, ...alchemy('base-mainnet') },
    // zkSync's `finalized` tag lags ~23h; it has a single sequencer, so use confirmations.
    zksync: { id: 324, ...alchemy('zksync-mainnet'), finality: { confirmations: 64 } },
  },
  database: env.DATABASE_URL ?? env.DB ?? 'multi.db',
  databaseSchema: env.DATABASE_SCHEMA,
  version: env.VERSION,
  schema,
  contracts: {
    VotesToken: {
      abi: votesAbi,
      chain: {
        mainnet: { address: '0xC18360217D8F7Ab5e7c516566761Ea12Ce7F9D72', startBlock: back('mainnet', 3_000) }, // ENS
        arbitrum: { address: '0x912CE59144191C1204E64559FE8253a0e49E6548', startBlock: back('arbitrum', 40_000) }, // ARB
        optimism: { address: '0x4200000000000000000000000000000000000042', startBlock: back('optimism', 10_000) }, // OP
        zksync: { address: '0x5A7d6b2F92C77FAD6CCaBd7EE0624E64907Eaf3E', startBlock: back('zksync', 10_000) }, // ZK
      },
    },
    UniswapV3Factory: { abi: factoryAbi, chain: 'base', address: '0x33128a8fC17869897dcE68Ed026d694621f6FDfD', startBlock: back('base', 20_000) },
  },
})

indexer.on('VotesToken:DelegateVotesChanged', async ({ event, db, chain }) => {
  await db.upsert('delegate', { chainId: chain.id, address: event.args.delegate, votes: event.args.newVotes, block: event.block.number }, { votes: event.args.newVotes, block: event.block.number })
})
indexer.on('VotesToken:DelegateChanged', async ({ event, db, chain }) => {
  await db.upsert('delegation', { chainId: chain.id, delegator: event.args.delegator, delegate: event.args.toDelegate, block: event.block.number }, { delegate: event.args.toDelegate, block: event.block.number })
})
indexer.on('UniswapV3Factory:PoolCreated', async ({ event, db, chain }) => {
  await db.insert('pool', { chainId: chain.id, address: event.args.pool, token0: event.args.token0, token1: event.args.token1, fee: event.args.fee, block: event.block.number })
})

if (import.meta.main) {
  if (env.PORT) indexer.serve({ port: Number(env.PORT) })
  process.on('SIGTERM', () => void indexer.close().finally(() => process.exit(0)))
  process.on('SIGINT', () => void indexer.close().finally(() => process.exit(0)))
  await indexer.start()
  if (env.RUN_SECS) {
    await Bun.sleep(Number(env.RUN_SECS) * 1000)
    console.log(JSON.stringify(indexer.status(), null, 2))
    await indexer.close()
    process.exit(0)
  }
}

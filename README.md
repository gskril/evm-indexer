# evm-indexer

A small EVM event indexer library for Bun. It follows any number of chains, writes to one Postgres or SQLite database, and handles reorgs for you.

- **Any RPC provider.** Uses only standard JSON-RPC and fails over between endpoints. You need an archive node.
- **Typed end to end.** Event args come from your ABI, and database reads and writes from your schema.
- **Cheap rebuilds.** Logs and contract reads are cached, so changing a handler doesn't mean fetching everything again.
- **Zero-downtime deploys.** On Postgres, the old build keeps serving until the new one has caught up.

## Install

This package isn't on npm. Install a commit from [pkg.pr.new](https://pkg.pr.new), using a commit SHA or a pull request number:

```sh
bun add https://pkg.pr.new/gskril/evm-indexer/@gregskril/evm-indexer@<sha>
```

The indexer needs Bun 1.4 or later. [Reading the data](docs/reading-data.md) also works from Node.

## Quick start

Define your tables:

```ts
// schema.ts
import { t, table } from '@gregskril/evm-indexer/schema'

export const schema = {
  delegate: table(
    { chainId: t.int().notNull(), address: t.hex().notNull(), votes: t.bigint().notNull() },
    { primaryKey: ['chainId', 'address'], indexes: [['chainId', 'votes']] },
  ),
}
```

Then choose the contracts and handle their events:

```ts
// indexer.ts
import { createIndexer } from '@gregskril/evm-indexer'
import { parseAbi } from 'viem'
import { schema } from './schema'

const tokenAbi = parseAbi(['event DelegateVotesChanged(address indexed delegate, uint256 previousVotes, uint256 newVotes)'])

const indexer = createIndexer({
  chains: {
    mainnet: { id: 1, rpc: [process.env.ETH_RPC_1!, process.env.ETH_RPC_2!], ws: process.env.ETH_WS },
  },
  database: process.env.DATABASE_URL ?? 'gov.db', // postgres://… or a SQLite file
  schema,
  contracts: {
    Token: { abi: tokenAbi, chain: 'mainnet', address: '0xC18360217D8F7Ab5e7c516566761Ea12Ce7F9D72', startBlock: 13_533_418 },
  },
})

indexer.on('Token:DelegateVotesChanged', async ({ event, db, chain }) => {
  const { delegate, newVotes } = event.args
  await db.upsert('delegate', { chainId: chain.id, address: delegate, votes: newVotes }, { votes: newVotes })
})

indexer.serve({ port: 42069 }) // /health, /ready, /status

// Exit cleanly on SIGTERM, and non-zero on a fatal error so your platform restarts the process.
const die = (e: Error) => { console.error(`indexer failed: ${e.message}`); process.exit(1) }
process.on('SIGTERM', () => void indexer.close().then(() => process.exit(0)))
indexer.done.then(() => process.exit(0), die)
await indexer.start().catch(die)
```

Query the results with Kysely, or with plain SQL (`SELECT * FROM delegate`):

```ts
const top = await indexer.db.selectFrom('delegate').selectAll().orderBy('votes', 'desc').limit(10).execute()
```

## Good to know

- **Multiple chains:** add them to `chains`, and include `chain.id` in the primary key of any table they share. Handlers on different chains [aren't ordered](docs/how-it-works.md#multiple-chains) relative to each other.
- **Changing code:** editing the schema, config or a handler starts a new build automatically. If behavior changes somewhere the handler's source doesn't show, such as an imported helper, bump `version`.
- **Scaling:** run one indexer process per configuration, and as many [API processes](docs/reading-data.md#running-the-api-separately) as you like.
- **RPC costs:** `ws` is billed for every block on the chain, and prices differ several-fold between providers. [Compare them](docs/rpc-costs.md) before following a fast chain.

## Docs

- [Reading data](docs/reading-data.md): column types, typed queries, a separate API, data freshness
- [Factories](docs/factories.md): contracts discovered from events
- [How it works](docs/how-it-works.md): syncing, storage, reorg guarantees, versioning
- [RPC costs](docs/rpc-costs.md): provider prices and block range limits
- [Deploying](docs/deploying.md): health endpoints and Railway
- [Limitations](docs/limitations.md)

## Examples

- [`examples/multichain`](examples/multichain): governance tokens and Uniswap pools across five chains
- [`examples/zksync-governance`](examples/zksync-governance): a full governance indexer with factories
- [`examples/api`](examples/api): a read-only HTTP API with freshness headers

## Development

```sh
bun test                                  # SQLite, against an in-process fake chain
TEST_DATABASE_URL=postgres://… bun test   # the same suite on Postgres
bun run typecheck
```

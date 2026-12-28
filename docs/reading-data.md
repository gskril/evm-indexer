# Reading data

Each table in your schema is a database view with the same name, so `SELECT * FROM delegate` always reads the live build. For typed queries, use Kysely.

## Column types

`t.text()`, `t.hex()` (lowercased `0x…`), `t.bigint()` (fits a uint256), `t.int()`, `t.bool()` and `t.json<T>()`. Columns are nullable unless marked `.notNull()` or part of the primary key.

## Querying

| From | Use |
|---|---|
| The indexer process | `indexer.db` |
| Another Bun process | `createReader(schema, { database, databaseSchema })` |
| Node, Next.js or any Kysely dialect | `IndexerPlugin`, below |
| A repo that can't import your schema | `bun scripts/generate-types.ts path/to/schema.ts > db-types.ts` |

```ts
import { Kysely, PostgresDialect } from 'kysely'
import { type Database, IndexerPlugin } from '@gregskril/evm-indexer/schema'
import { schema } from '../indexer/schema'

const db = new Kysely<Database<typeof schema>>({ dialect: new PostgresDialect({ pool }), plugins: [new IndexerPlugin(schema)] })
const top = await db.selectFrom('delegate').selectAll().orderBy('votes', 'desc').limit(10).execute()
//    ^? { chainId: number; address: `0x${string}`; votes: bigint }[]
```

`IndexerPlugin` converts stored values to the schema's types, including through aliases and joins. Expressions like `count(*)`, and columns from CTEs or derived tables, come back as the driver returns them. On SQLite, pass `{ dialect: 'sqlite' }` as its second argument.

Generated types are a standalone file that needs only `kysely`: `new Kysely<DB>({ dialect, plugins: [new IndexerPlugin(columns)] })`.

## Indexes

Declare indexes in the schema. Ones you add by hand are dropped from the live tables the next time the indexer starts.

On Postgres, `text`, `hex` and `json` columns get hash indexes, because a btree can't hold values over about 2.7 KB. Hash indexes:
- speed up `=` and `in`, but not ranges or `ORDER BY`
- are slow to build and update when many rows share a value

For short values such as addresses and hashes, use `.short()` (`t.hex().short()`) to get a btree. Writing a value over about 2.7 KB to that column then fails. You can add `.short()` to a deployed schema without reindexing or blocking reads.

Primary keys are always btrees, so keep long text out of them.

## Running the API separately

```
RPC ──▶ indexer (1 process) ──writes──▶ Postgres ◀──reads── API (N processes)
```

- **Run one indexer per configuration.** A second copy doesn't share the work; it replays the history into its own tables.
- **Run as many API processes as you need.** Each holds its own connection pool, sized with `createReader(…, { max })`. The API only imports the schema file.
- **Indexer deploys don't affect the API.** Views switch to the new build in one transaction.
- **Give each configuration its own `databaseSchema`** if several share a database.

[`examples/api`](../examples/api) is a complete example.

## Freshness

`readSyncStatus(db)` tells you how current the data is, using only the database:

```ts
const sync = await readSyncStatus(db)
// {
//   liveBuild: '045373c2ef',      // null before the first publish
//   heartbeatAt: 1796853499285,
//   writerAlive: true,            // pass { leaseMs } if you changed it
//   chains: [{ chainId: 324, name: 'zksync', block: 53_400_120n, head: 53_400_120n, lagBlocks: 0, updatedAt: 1796853503384 }],
// }
```

`block` is the last block included in the data, `head` is the chain head the indexer had seen at that point, and `updatedAt` is when it was written. The indexer writes every block at the tip, even empty ones. If `updatedAt` stops moving, the indexer stalled, the chain stopped, or it reached `stopAtBlock`.

To get rows and the exact block they reflect, use `readSnapshot` with the views you read:

```ts
const { sync, data } = await readSnapshot(db, ['delegate'], (trx) =>
  trx.selectFrom('delegate').selectAll().orderBy('votes', 'desc').limit(10).execute(),
)
```

An ordinary Postgres transaction isn't enough, because a deploy could switch the views between your two reads. `readSnapshot` locks the views to prevent that, so keep the callback short: a waiting deploy also holds up new reads. It throws if the views don't exist yet. Don't write inside the callback; SQLite won't reliably stop you.

For monitoring, alert on staleness but don't use it as the API's health check. If the indexer stalls, the API should keep serving the last data it has.

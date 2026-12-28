# Reading data

How to query indexed data with types, run an API as its own service, and tell how fresh the data is.

## Typed reads

The schema drives the types end to end. Columns are `t.text()`, `t.hex()` (lowercased `0x…`), `t.bigint()` (uint256-safe), `t.int()`, `t.bool()` and `t.json<T>()`. They are nullable unless marked `.notNull()` or part of the primary key.

On Postgres, `indexes` on `text`, `hex` and `json` columns are hash indexes, because a btree can't hold a value over about 2.7 KB (a spam token name or long calldata would otherwise fail the write). They speed up `=` and `in`, not ranges or `ORDER BY`. A multi-column index that mixes them becomes a btree over its other columns plus a hash index per unbounded column. A hash index is slow to build and update when many rows share a value (an owner, a parent node). Mark columns whose values stay short, like addresses and hashes, with `.short()` (`t.hex().short()`) to give them btrees instead. A value over about 2.7 KB in such a column fails the write. `.short()` doesn't change the build id, so adding it to a deployed schema doesn't reindex: the live instance builds the btree and then drops the hash index on its next start. Both happen concurrently, so reads and writes aren't blocked. Secondary indexes the schema doesn't declare are dropped from the live tables the same way, so add your own indexes through `indexes`, not by hand. Primary keys are always btrees, so keep long free-form text out of them.

- **In handlers:** `indexer.on('Contract:Event')` only accepts events in that contract's ABI, and `event.args` and `event.name` are typed from it. ABIs must have literal types (`as const` or `parseAbi`); one typed as `Abi` or `any` is a compile error. `db.find/insert/upsert/update/delete` only accept known tables, columns, value types and full primary keys. `insert` requires every NOT NULL column, unknown columns are rejected (including in `upsert`/`update` callbacks), and primary-key columns can't be patched. A factory's `parameter` must name an input of its event, and `factory.contract` must name a contract of the config. `client.readContract` is typed from the ABI and function name.
- **In the same process:** `indexer.db` is a `Kysely<Database<typeof schema>>` over the views.
- **From another Bun process:** `createReader(schema, { database, databaseSchema })`. `readSyncStatus(db)` tells it which block the data is at (see [Freshness](#freshness)).
- **From Node, Next.js or any Kysely dialect:** import the schema and add the plugin:

  ```ts
  import { Kysely, PostgresDialect } from 'kysely'
  import { type Database, IndexerPlugin } from '@gregskril/evm-indexer/schema'
  import { schema } from '../indexer/schema'

  const db = new Kysely<Database<typeof schema>>({ dialect: new PostgresDialect({ pool }), plugins: [new IndexerPlugin(schema)] })
  const top = await db.selectFrom('delegate').selectAll().where('chainId', '=', 1).orderBy('votes', 'desc').limit(10).execute()
  //    ^? { chainId: number; address: `0x${string}`; votes: bigint }[]
  ```

  `IndexerPlugin` makes reads behave like the schema types:
  - Results are decoded. Postgres `numeric` strings and SQLite fixed-width text become `bigint`, int8 strings become `number`, 0/1 become `boolean`, and SQLite JSON text becomes objects.
  - Output columns are resolved through the query's table aliases and joins, so `select('i.amount as a')` is decoded too. Expressions such as `count(*) as n` come back as the driver returns them.
  - On SQLite, pass `new IndexerPlugin(schema, { dialect: 'sqlite' })`. Comparisons against bigint columns, like `where('votes', '>', 10n)` or `in [...]`, are then encoded the way the values are stored. `indexer.db` and `createReader` set this for you.
- **From a repo that can't import the schema:** `bun scripts/generate-types.ts path/to/schema.ts > db-types.ts` writes a standalone file. It contains the `DB` interface, a `columns` map and its own copy of `IndexerPlugin`, and its only import is `kysely`. Use it as `new Kysely<DB>({ dialect, plugins: [new IndexerPlugin(columns)] })`.

Inside the indexer, the store is built on Kysely too, with dialects on Bun's built-in drivers (`bun:sqlite`, `Bun.SQL`). The only runtime dependency besides `viem` is `kysely`.

## Running the API separately

The indexer is the only writer. An API is a separate, stateless process that reads the views, so you can run as many copies as you need behind a load balancer. Postgres stays the source of truth. The API imports only the schema file: no handlers, ABIs or RPC config. `examples/api/server.ts` is a full example over the zksync-governance schema.

```
RPC ──▶ indexer (1 process) ──writes──▶ Postgres ◀──reads── API (N processes)
```

- **Indexer: one process per configuration.** A second copy of the same build doesn't split the work. It takes its own table set and replays the history itself, and the newest process takes the views. That is how a zero-downtime deploy works, not a way to scale. One process already runs every chain.
- **API: any number of instances.** Each one holds a pool (`createReader(..., { max })`), so the total connection count is `max` × instances, plus the indexer's pool. Put PgBouncer or your provider's pooler in front once that gets large. A Postgres read replica also works, but adds replication lag.
- **Deploys don't touch the API.** The views swap to a new build in one transaction, so API instances never restart for an indexer deploy and never see a half-built table.
- **Two indexer configurations in one database need separate `databaseSchema`s.** Each configuration publishes its own views and live build.

### Freshness

`readSyncStatus(db)` reads how fresh the data behind the views is, from the database alone. The API doesn't need to reach the indexer's `/status`. It works on any Kysely instance: the one from `createReader`, or a Node `PostgresDialect` with `IndexerPlugin`. It and `readSnapshot` are exported from both `@gregskril/evm-indexer` and `@gregskril/evm-indexer/schema`.

```ts
const sync = await readSyncStatus(db)
// {
//   liveBuild: '045373c2ef',      // the instance the views point at (null before the first publish)
//   heartbeatAt: 1796853499285,   // last heartbeat of the process writing those tables
//   writerAlive: true,            // heartbeat newer than leaseMs (pass { leaseMs } if you changed it)
//   chains: [{ chainId: 324, name: 'zksync', block: 53_400_120n, head: 53_400_120n, lagBlocks: 0, updatedAt: 1796853503384 }],
// }
```

- **`block`** is the last block whose writes are visible through the views. It is committed in the same transaction as the data.
- **`head`** is the chain head the indexer had seen at that commit.
- **`updatedAt`** is when that commit happened. A reorg revert also updates it.

At the tip, the indexer commits every block, even blocks with no matching logs. A growing `now - updatedAt` therefore means one of three things: the indexer has stalled, the chain stopped producing blocks, or the chain reached its `stopAtBlock`.

Before any indexer has run against the database, `readSyncStatus` returns `liveBuild: null` and no chains.

To report exactly the block a response reflects, use `readSnapshot`. Pass the views your queries read:

```ts
const { sync, data } = await readSnapshot(db, ['delegate'], (trx) =>
  trx.selectFrom('delegate').selectAll().orderBy('votes', 'desc').limit(10).execute(),
)
// sync.chains[0].block is the block `data` reflects
```

It runs `fn` in a read-only `repeatable read` transaction that also reads the sync status.

- **Why not just a transaction?** On Postgres, a transaction is not enough. Postgres finds a view's definition in the latest committed catalog, not in the transaction's snapshot. If a deploy swaps the views between your two reads, your rows come from the new build while the status describes the old one.
- **What `readSnapshot` does about it:** it first locks the listed views in `ACCESS SHARE` mode, before the snapshot starts. A swap then waits until the transaction ends. Postgres queues requests for a lock in order, so a waiting swap holds up new reads of those views for as long as the oldest open transaction runs. Keep `fn` short.
- **SQLite** (WAL) keeps the schema in the snapshot, so it doesn't need the lock. With `read only`, `createReader`'s dialect starts the transaction `DEFERRED`, so the reader never takes the write lock. SQLite doesn't enforce `read only`, though: a write inside such a transaction tries to upgrade the lock and can fail with `SQLITE_BUSY`.
- **Before the views exist**, `readSnapshot` throws, because they haven't been published yet.

The example API puts this in `x-indexed-block` and `x-indexed-at` response headers. It also serves `GET /sync`, which returns 503 when the writer is gone or nothing has committed for `MAX_STALE_MS`. Point an uptime alert at `/sync`, not the load balancer's health check: when the indexer stalls, the API should keep serving the last indexed state rather than having every instance pulled at once. The example's `/health` only checks the database connection (`SELECT 1`), so it passes even before the indexer has published views.

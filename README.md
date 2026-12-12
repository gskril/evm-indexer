# evm-indexer

A small, provider-agnostic EVM event indexer library for Bun. It uses only standard JSON-RPC (`eth_getLogs`, `eth_getBlockByNumber`, `eth_call`, `eth_subscribe`), so any archive endpoint works. It indexes any number of chains into one Postgres or SQLite database, and both the handler and reader APIs are fully typed.

## Install

Not published to npm. Every commit on `main` and every pull request is built and published to [pkg.pr.new](https://pkg.pr.new) by CI (`.github/workflows/preview.yml`). Install a commit by its URL:

```sh
bun add https://pkg.pr.new/gskril/evm-indexer/@gregskril/evm-indexer@<sha>
# or: npm i https://pkg.pr.new/gskril/evm-indexer/@gregskril/evm-indexer@<sha>
```

Use the short commit SHA the bot posts on the pull request or commit. A PR number in place of the SHA (`@12`) gives that PR's latest build. The tarball already contains the Node build in `dist/` (for `@gregskril/evm-indexer/schema`), so no install scripts need to run.

Don't `npm i @gregskril/evm-indexer` by name; it isn't on npm. (A `prepublishOnly` script and a `publishConfig` pointing at a dead registry make an accidental publish fail.)

The indexer is Bun only and runs from `src/`. The read side (`@gregskril/evm-indexer/schema`) also works from Node.

```ts
// schema.ts: no runtime dependencies, so your API can import it for typed queries
import { t, table } from '@gregskril/evm-indexer/schema'

export const schema = {
  delegate: table(
    { chainId: t.int().notNull(), address: t.hex().notNull(), votes: t.bigint().notNull() },
    { primaryKey: ['chainId', 'address'], indexes: [['chainId', 'votes']] },
  ),
  proposal: table({ id: t.bigint().primaryKey(), title: t.text().notNull(), targets: t.json<readonly string[]>().notNull() }),
}
```

```ts
// indexer.ts
import { createIndexer } from '@gregskril/evm-indexer'
import { schema } from './schema'

const indexer = createIndexer({
  chains: {
    mainnet: { id: 1, rpc: [process.env.ETH_RPC_1!, process.env.ETH_RPC_2!], ws: process.env.ETH_WS },
    zksync: { id: 324, rpc: process.env.ZKSYNC_RPC!, finality: { confirmations: 64 } },
  },
  database: process.env.DATABASE_URL ?? 'gov.db', // postgres://… in production, or a SQLite file
  schema,
  contracts: {
    // the same ABI on several chains
    Token: { abi: tokenAbi, chain: { mainnet: { address: '0x…', startBlock: 13_533_418 }, zksync: { address: '0x…', startBlock: 34_572_100 } } },
    // one chain; factory children discovered from an event (see Factories)
    Minter: { abi: minterAbi, chain: 'zksync', startBlock: 53_321_793, factory: { address: '0x…', event: createdEvent, parameter: 'minterAddress' } },
  },
})

indexer.on('Token:DelegateVotesChanged', async ({ event, db, chain }) => {
  // event.args is typed from the ABI (declare ABIs `as const`, or use parseAbi); db calls are typed from the schema
  await db.upsert('delegate', { chainId: chain.id, address: event.args.delegate, votes: event.args.newVotes }, { votes: event.args.newVotes })
})

indexer.serve({ port: 42069 }) // /health, /ready, /status
process.on('SIGTERM', () => void indexer.close().then(() => process.exit(0)))
// Exit non-zero on a fatal error (bad RPC config at boot, every RPC down for `rpcOutageMs`, a reorg deeper
// than finality) so the platform restarts the process. `done` also covers errors after start() resolves.
const die = (e: Error) => { console.error(`indexer failed: ${e.message}`); process.exit(1) }
// `done` resolves after close(), or when a newer process with the same build took over the tables.
indexer.done.then(() => process.exit(0), die)
await indexer.start().catch(die)
```

Consumers read through one view per table (`SELECT * FROM delegate`). Each view points at the live build's tables. See [Typed reads](#typed-reads). In production, run the API as its own service; see [Running the API separately](#running-the-api-separately).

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

## Multiple chains

`chains` maps a name to `{ id, rpc, ws?, finality?, … }`. Tuning options are per chain: block ranges, concurrency, tip distance, polling interval, bloom use, `stopAtBlock`.

- **One database, independent progress.** Each chain has its own sync loop, cursor, finality, undo log and preflight check. They all write to one database, one chunk at a time.
- **No cross-chain ordering.** Handlers on different chains aren't ordered relative to each other. Ponder's `omnichain` mode works the same way.
- **Key per-chain data by chain id.** Include `chain.id` in the primary key of any table that more than one chain writes to, as in the example above. A reorg reverts only the reorged chain's writes. If two chains update the same row inside their unfinalized windows, the revert restores that chain's earlier value over the other chain's later write.
- **Event ids** are `<chainId>-<block>-<logIndex>`, so they're unique across chains.
- **Readiness.** The views swap, and `/ready` returns 200, only once every chain has reached its head.

## Factories

A contract without fixed addresses gets them from a factory event: every `parameter` of `event` emitted by a factory is a child address.

```ts
contracts: {
  // Fixed factory address(es)
  Pool: { abi: poolAbi, chain: 'base', startBlock: 1_371_680, factory: { address: ['0x…', '0x…'], event: poolCreated, parameter: 'pool' } },
  // Recursive: every Registry address, static or discovered, is a factory for more Registries
  Registry: {
    abi: registryAbi,
    chain: 'mainnet',
    address: [ROOT_REGISTRY, ETH_REGISTRY], // seeds
    startBlock: 26_105_621,
    factory: { contract: 'Registry', event: subregistryUpdated, parameter: 'subregistry', history: 'full' },
  },
}
```

- **`factory.address`**: one address or an array.
- **`factory.contract`**: every address of that contract on the chain is a factory, its static addresses and every child discovered for it. A contract naming itself is a recursive factory: children link children to any depth. `address` and `contract` can be combined.
- **Discovery is resolved per range.** A tree created in one block, or one transaction, is followed down to its last level before the range is applied. Cycles (a registry linking an ancestor, itself or a seed) and a child linked by several parents add the child once, at its earliest link. Children are not removed when a parent unlinks them, and the zero address (an unlink, in ENSv2) is never a child.
- **Requests.** Address lists go out 500 per `eth_getLogs` request, so large child sets work, at the cost of more requests per range.

### `history`

| `history` | A child's events are indexed |
|---|---|
| `'fromDiscovery'` (default) | from the block of the factory event that linked it. The whole block counts, so events the child emitted earlier in the same block or transaction (e.g. in its constructor) are included. |
| `'full'` | from the placement's `startBlock`, including events the child emitted before it was linked (e.g. a registry that was filled first and linked later). |

Ordering with `'full'`:
- **Backfill (start → finalized) is in chain order.** Before any handler runs, the indexer scans only the factory events over the whole range, repeating for each newly found factory until no new children appear. Then every child is known, and backfill applies its whole history in chain order, before the event that links it. The children are stored right away, so a restart doesn't lose them.
- **A child discovered later is delivered at discovery.** That covers children linked above the finalized block (catch-up and the tip), and children linked past the point an earlier run stopped at. The indexer fetches the child's history (and that of children it linked in that history, recursively) and applies it **right after the factory event that linked it**, in its original order. Then the rest of the block follows. `event.block` and `event.id` are the events' own; their writes belong to the discovery block.
- **A rebuild replays in chain order.** The cache holds those events by their own blocks, so a new build (handler change, `version` bump) applies them where they happened, as a backfill would. Handlers whose result depends on the order between a child's early events and its link can differ between the live build and a rebuild. Write handlers so either order gives the same result (e.g. don't require the link to be processed first), or bump `version` to rebuild in chain order.

Reorgs and storage:
- Children are stored per instance (`_children`), with the block that linked them. A child delivered at discovery is stored with the discovery block, and so is any child found in its history.
- A reorg reverts every block above the common ancestor, so it also drops children linked in those blocks, at every depth (a dropped registry's grandchildren were linked in the same or later blocks). Their writes are reverted through the undo log, late history included. If the new fork links them again, they are discovered again.
- Children and their history spans are recorded in the coverage table. A rebuild finds them in the shared cache, level by level, with no log requests.
- The build id hashes the whole factory config (`address`, `contract`, `event`, `parameter`, `history`).

## How it syncs

| Range | Strategy | RPC cost |
|---|---|---|
| start → `finalized` | Wide `eth_getLogs`: one call covers every contract and event on the chain, using address + topic0 arrays. Several are in flight, applied in order. No undo log. | ≈ blocks / max range |
| `finalized` → head−K | Range `eth_getLogs`. The end block's hash is read before and after, and every log's `blockHash` must match the canonical header. Writes go to the undo log. | + 1 header per block that has logs |
| last K blocks / live | One block at a time from `newHeads`. Each block's parentHash must match the stored hash of the previous block. The `logsBloom` decides whether to call `eth_getLogs({blockHash})` at all. | ~0 per block without matches |

Timestamps come from the `blockTimestamp` field some providers add to logs. The indexer only trusts that field after it has matched a real block header once. Otherwise it fetches the headers of blocks that have logs.

## Storage

`database` picks the backend: a `postgres://` URL means Postgres, anything else is a SQLite file. Both behave the same, and the whole test suite runs against both. On Postgres, `databaseSchema` (default `public`) holds everything, and `bigint` columns are `numeric(78,0)`.

Writes don't hit the database one at a time:
- **One transaction per chunk.** A chunk's handler writes are buffered in memory, then flushed together with the raw logs, block hashes and cursor in one transaction. On Postgres each table is written with one `unnest` statement per chunk.
- **Cached reads.** Rows stay in an in-memory cache. While a table's cache is complete (the table started empty and nothing has been evicted), a lookup miss means the row doesn't exist, and no query is made. That covers backfill and rebuilds.
- **Duplicate inserts fail.** `insert` of an existing key fails the chunk, so the chunk is rolled back and nothing partial is written.
- **Merged commits.** When commits fall behind fetching, backfill merges ranges that have already arrived into one transaction.

## Guarantees

- **Atomicity.** A chunk's handler writes, its raw logs and the cursor commit in one transaction. A crash or handler error leaves no partial state.
- **Reorgs.** Every write above the finalized block records the previous row. On a parent-hash mismatch, the indexer finds the newest stored block hash that is still canonical and reverts all of that chain's writes after it, newest first. Then it re-syncs to the current head. A reorg deeper than finality is a hard error, never silent.
- **Several processes, one database.** This is what a zero-downtime deploy does.
  - Each process writes only its own tables, undo log, block hashes and factory children.
  - The shared caches (`_logs`, `_coverage`) only ever receive **finalized** data, so a reorg seen by one process never changes what another reads.
  - Unfinalized logs wait in a per-process pending table. They move to the shared cache once finalized, and only after the indexer has checked that the fork it indexed is still canonical. A reorg that happened while the process was down is reverted first.
  - **Fencing.** Every write transaction checks that this process still owns its lease. A process that stalls past `leaseMs` while another one takes over its tables fails instead of writing (`/health` returns 503).
- **Consistent reads.** `client.readContract` inside handlers is pinned to the event's **block hash** (EIP-1898), so a reorg can't mix state from two forks. Results are cached.
- **Archive preflight.** These checks run for every endpoint of every chain, before indexing:
  - The chain id must match.
  - Every configured contract must have code.
  - The sender of a transaction in the start block must have a nonce **greater** than that transaction's nonce at that block. A pruned node either errors or returns 0, and both fail the check.
  - `eth_getLogs` must return a known receipt's logs, which catches pruned log history.

  `eth_getCode` alone is not enough: pruned nodes were observed serving bytecode for old blocks.

  An endpoint that can't be reached or rejects requests (bad API key, inactive app, quota) is skipped with a warning, and the chain runs on its other endpoints. If none is usable, `start()` rejects with a `PreflightError` that names each endpoint and its error: at once when every endpoint rejected the requests or failed a check, or after `rpcOutageMs` of retries when some are only temporarily down (HTTP 5xx/429, rate limits, network errors, timeouts).
- **RPC failover.** Transport failures, provider/account errors (HTTP 401/402/403, or "inactive", "unauthorized", API key, quota or billing messages) and responses with nothing but rate-limit or internal errors move requests to the next endpoint, with backoff. When only some items of a batch fail transiently, those are retried on the same endpoint. Reverts and other request errors go back to the caller and never count against the endpoint. If every endpoint keeps failing for `rpcOutageMs` (per chain, default 5 minutes), the indexer fails: `start()` rejects during backfill, and `indexer.done` rejects once live. At boot, preflight retries the same way (see above), so restarts during a provider outage don't exhaust the host's restart limit. Lower it to be alerted sooner.
- **Websocket → HTTP.** If the socket drops, the indexer polls over HTTP immediately and reconnects in the background with backoff. A watchdog recycles a socket that stays connected but stops delivering heads.
- **Reindex without RPC.** `indexer.reindex()` replays the raw-log cache and cached `eth_call` results.

## Versioning (schema or handler changes)

Every build has an id: a hash of the schema, chains, contract config, handler and `setup` source, and the optional `version` string. It works the way Ponder's per-deployment schemas do:

- **Separate tables per build.** Each build writes to its own tables, `delegate__<buildId>`. Readers query plain views, `delegate`, which point at the live build.
- **The old build keeps serving.** On deploy, a new build starts and the previous build's views keep answering queries.
- **Rebuilds use the cache, not RPC.**
  - The new build replays the shared raw-log cache through its handlers.
  - It only fetches the (chain, address, topic0) spans that the coverage table doesn't vouch for, and it reuses cached `eth_call` results.
  - If only handler logic changed, the rebuild makes no log requests at all. A new contract or event costs exactly its own span.
- **Views swap atomically.** Once the new build reaches the head of every chain, the views move to it in one transaction. Readers never see a half-built table.
- **Rollback is fast.** The previous build's tables are kept (`keepBuilds`, default 1), so rolling back resumes from its cursors instead of rebuilding.
- **The same build in two processes can't collide.**
  - A process holds a lease on its tables: a heartbeat in `_builds`, with `leaseMs` defaulting to 30s.
  - A redeploy can have the same build id, for example when only an env var changed. If the old process is still running, the new one takes over its tables and continues from its cursor. The old one's next write fails the lease check, so it stops: `start()` and `indexer.done` resolve rather than reject, and the process can exit 0. Exiting 0 keeps a restart-on-failure policy from bringing it back to take the tables back. Run one replica per build with restart on failure only (not `always`), or two processes will keep taking the tables from each other. The new process checks its RPCs before taking over, so a redeploy with a broken RPC URL fails and leaves the old one running.
  - `indexer.close()` on SIGTERM releases the lease, so the next start resumes those tables directly.
  - A failure releases the lease too, before `start()` or `indexer.done` rejects, so a process that exits on the error restarts into the same tables. Only a hard kill (OOM, SIGKILL) leaves the lease held until `leaseMs` passes.
- **Newest process wins the views.** A process only takes the views if no more recently started process is live, so an old process that is still running can't take them back.

The id hashes handler *source text*. If behaviour changes through something the source doesn't show, bump `version`. Examples: an imported helper, an env var, a closed-over value.

## Health endpoints

`indexer.serve({ port })` serves these endpoints. Alternatively, mount `indexer.fetch(req)` in an existing router; it returns `undefined` for other paths.

| Path | 200 when |
|---|---|
| `/health` | The process is up and the database is readable. Returns 503 after a fatal error, e.g. preflight failure, every RPC down for `rpcOutageMs` (default 5 minutes), or a reorg deeper than finality. |
| `/ready` | This process is live (views point at its tables), and every chain is within `readiness.maxLagBlocks` of its head (default 20) with a head received within `readiness.maxHeadAgeMs` (default 60s). |
| `/status` | Always 200. JSON with build, instance (table set), live instance, phase, and per chain: cursor, head, lag, head age, finalized block, websocket/http mode, RPC count and last error. |

## Deploying on Railway

**Use Postgres in production; use SQLite on a volume only as a fallback.** Railway won't overlap two deployments of a service that has a volume attached. During a deploy it stops the old container before starting the new one, so a volume always means a short outage.

| Setup | Volume | Healthcheck | Downtime on deploy | RPC per deploy |
|---|---|---|---|---|
| **Postgres (recommended)** | **No.** All state is in Postgres; a volume would only bring back the outage. | `/ready` (see `examples/railway.json`) | **None.** The old process serves until the new one is at the head; then the views swap and Railway stops the old one. | Only uncached spans. Usually ~0. |
| SQLite (fallback) | **Yes.** It holds the database file. | `/health` | Seconds, while the container is replaced. The new build serves the previous build's views while it replays from the cache. | Only uncached spans. Usually ~0. |
| SQLite without a volume | No | `/ready` | None | A full resync on every deploy and every crash restart. Avoid this setup. |

Railway setup for Postgres:
1. Add a Postgres service.
2. Set `DATABASE_URL=${{Postgres.DATABASE_URL}}` on the indexer.
3. Keep the healthcheck on `/ready`.
4. Add the API as a second service from the same repo, with `DATABASE_URL=${{Postgres.DATABASE_URL}}` and a config like `examples/api/railway.json` (start command `bun examples/api/server.ts`, healthcheck `/health`). Scale its replicas as needed. Keep the indexer at one replica. See [Running the API separately](#running-the-api-separately).

## Status / known gaps

- Bun only, because the indexer uses `bun:sqlite`, `Bun.SQL` and `Bun.serve`. The read side (`@gregskril/evm-indexer/schema` plus any Kysely dialect) also works in Node.
- Use Bun 1.4 or later. On Bun 1.3, Postgres writes work, but a transaction can fail when its pooled connection reaches `pool.maxLifetime` (a Bun 1.3 bug).
- Text and JSON values can't contain NUL (`\u0000`), because Postgres can't store it. Writes that contain one throw an error naming the column, on both dialects. Decide in the handler how to represent such strings, e.g. store a hash or an encoded form.
- In SQLite, `bigint` columns are stored as fixed-width text so they sort correctly. In Postgres they're `numeric(78,0)`.
- A database created by an earlier version of this library is rejected; start from a new database.
- Table names are limited to 40 characters, so physical names stay within Postgres's 63-byte identifier limit.
- `reindex()` only runs while every chain is stopped. It rewrites the current instance's tables in place, so a failure halfway leaves them partly rebuilt. For rebuilds while serving, bump `version` instead: that builds new tables and swaps the views only when they're complete.
- The build id hashes handler source and each contract's ABI. It can't see ABIs or helpers that handlers import from elsewhere; bump `version` when those change.
- The reader plugin decodes columns selected from tables, through aliases and joins. It doesn't decode columns that come out of derived tables or CTEs. On SQLite, comparing a bigint column against an int column compares their stored representations, so cast explicitly.
- No GraphQL. Query the views with Kysely or SQL.
- No traces or receipts (`includeTransactionReceipts`-style); events and `eth_call` only.
- Handlers inside a chunk see their own buffered writes through `db.find`, but raw SQL against the database doesn't see unflushed writes.

## Tests

`bun test` runs against an in-process fake chain (HTTP + websocket) that can rewrite its canonical chain. `TEST_DATABASE_URL=postgres://… bun test` runs the same suite on Postgres, with one throwaway schema per database. `bunx tsc --noEmit` also checks `test/types.check.ts`, which pins the public typing with `@ts-expect-error` cases. The tests cover:

- tip reorgs, and deep reorgs inside the range above finality
- a replacement block at the same height arriving over the websocket
- a websocket drop with HTTP fallback, and a silent websocket
- new builds replaying from the cache without log fetches, while old views keep serving
- an added contract fetching only its own span, and rollback to a kept build
- recursive factories: a 4-level chain over backfill, catch-up and tip; a whole chain created in one block; cycles and duplicate links; `history: 'full'` in chain order during backfill, at the link for children found at the tip or after a restart; a reorg dropping linked children and their writes; a rebuild of the tree with no log requests; seeded random trees (cycles, unlinks, several parents) checked against the rules over backfill, rebuild, restart and a reorg at the tip
- `/health`, `/ready` and `/status`
- the same build started while the old process still runs: separate tables, the newest process takes the views, and the old one never takes them back
- a reorg seen by one of two processes: only its own tables are reverted, and the shared cache holds finalized logs only
- unfinalized logs moving into the shared cache once finalized
- two chains in one database: per-chain cursors, and a reorg on one chain leaving the other untouched
- typed reads on both backends: bigint (including negative values and ordering), bool, json and int columns, also from a separate reader connection
- generated standalone types
- `readSyncStatus` and `readSnapshot` from a separate reader: before any indexer ran, at the tip, after the writer stopped, and per chain after a reorg
- a view swap during `readSnapshot` on Postgres: the swap waits, and the rows and the reported build match
- bloom skipping, non-archive rejection, atomic chunks on handler failure, `insert` conflicts, and reindexing with zero RPC calls

Examples and scripts:
- `examples/zksync-governance/`: port of the zksync-governance Ponder indexer (`schema.ts` + `index.ts`)
- `examples/api/`: a read-only HTTP API as its own service (`createReader`, `readSnapshot`, `readSyncStatus`), with freshness headers and a `/sync` staleness endpoint
- `examples/multichain/`: governance tokens on mainnet, Arbitrum, OP Mainnet and zkSync, plus Uniswap V3 pools on Base, in one database. `verify.ts` checks indexed rows against on-chain view calls.
- `scripts/generate-types.ts`: standalone Kysely types for a schema
- `scripts/preflight-check.ts`: run the archive check against any URL
- `scripts/bloom-check.ts`: measure bloom false negatives and pass rate on a real chain
- `scripts/verify-gov.ts`: compare indexed governance state with on-chain view calls
- `scripts/live-demo.ts`: follow the tip on a real chain and print RPC usage

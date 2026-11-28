# evm-indexer (proof of concept)

A small, provider-agnostic EVM event indexer library. It uses only standard
JSON-RPC (`eth_getLogs`, `eth_getBlockByNumber`, `eth_call`, `eth_subscribe`),
so any archive endpoint works.

```ts
import { createIndexer } from 'evm-indexer'

const indexer = createIndexer({
  chainId: 324,
  rpc: [process.env.RPC_1, process.env.RPC_2], // failover order; every endpoint is preflight-checked
  ws: process.env.WS,                          // optional; http polling is the fallback
  database: process.env.DATABASE_URL ?? 'gov.db', // postgres://… in production, or a SQLite file
  version: '1',                                // optional; bump when a change isn't visible in handler source
  schema: { account: { primaryKey: 'address', columns: { address: 'hex', votes: 'bigint' }, indexes: [['votes']] } },
  contracts: {
    Token: { abi, address: '0x…', startBlock: 34572100 },
    Minter: { abi, startBlock: 53321793, factory: { address: '0x…', event: createdEvent, parameter: 'minterAddress' } },
  },
})

indexer.on('Token:DelegateVotesChanged', async ({ event, db, client }) => {
  await db.upsert('account', { address: event.args.delegate, votes: event.args.newBalance }, { votes: event.args.newBalance })
})

indexer.serve({ port: 42069 })                 // /health, /ready, /status
process.on('SIGTERM', () => void indexer.close().then(() => process.exit(0)))
await indexer.start()
```

Consumers read the database directly, through one view per schema entry (`SELECT * FROM account`). Each view points at the live build's tables.

## Storage

`database` picks the backend: a `postgres://` URL uses Postgres (Bun's built-in client, no extra dependency); anything else is a SQLite file. Both behave the same and the whole test suite runs against both. On Postgres, `databaseSchema` (default `public`) holds everything, and `bigint` columns are `numeric(78,0)`.

The `db` calls are async (`await db.find(...)`). Writes don't hit the database one by one:
- Handler writes for a chunk are buffered in memory, then flushed together with the raw logs, block hashes and cursor in one transaction. On Postgres each table is written with one `unnest` statement per chunk.
- Rows stay in an in-memory cache. While a table's cache is complete (the table started empty and nothing has been evicted), a lookup miss means the row doesn't exist, with no query. That covers backfill and rebuilds.
- `insert` of an existing key fails the chunk, so it's rolled back and nothing partial is written.
- When commits fall behind fetching, backfill merges ranges that have already arrived into one transaction.

## How it syncs

| Range | Strategy | RPC cost |
|---|---|---|
| start → `finalized` | Wide `eth_getLogs` (one call covers every contract and event, using address + topic0 arrays), several in flight, applied in order. No undo log. | ≈ blocks / max range |
| `finalized` → head−K | Range `eth_getLogs`. The end block's hash is read before and after, and every log's `blockHash` must match the canonical header. Writes go to the undo log. | + 1 header per block that has logs |
| last K blocks / live | One block at a time from `newHeads`. Each block's parentHash must match the stored hash of the previous block. The `logsBloom` decides whether to call `eth_getLogs({blockHash})` at all. | ~0 per block without matches |

## Guarantees

- **Atomicity.** A chunk's handler writes, its raw logs and the cursor commit in one transaction. A crash or handler error leaves no partial state.
- **Several processes, one database.** This is what a zero-downtime deploy does. Each process writes only its own tables, undo log, block hashes and factory children. The shared caches (`_logs`, `_coverage`) only ever receive **finalized** data, so a reorg seen by one process never changes what another reads. Unfinalized logs wait in a per-process pending table and move to the shared cache once finalized.
- **Reorgs.** Every write above the finalized block records the previous row. On a parent-hash mismatch, the indexer finds the newest stored block hash that is still canonical and reverts all writes after it, newest first. It then re-syncs to the current head. A reorg deeper than finality is a hard error, never silent.
- **Consistent reads.** `client.readContract` inside handlers is pinned to the event's **block hash** (EIP-1898), so a reorg can't mix state from two forks. Results are cached.
- **Archive preflight.** For every endpoint, before indexing:
  - The chain id must match.
  - Every configured contract must have code.
  - The sender of a transaction in the start block must have a nonce **greater** than that transaction's nonce at that block. A pruned node either errors or returns 0, and both fail.
  - `eth_getLogs` must return a known receipt's logs, which catches pruned log history.

  `eth_getCode` alone is not enough: pruned nodes were observed serving bytecode for old blocks.
- **Websocket → HTTP.** If the socket drops, the indexer polls over HTTP immediately and reconnects in the background with backoff. A watchdog recycles a socket that stays connected but stops delivering heads.
- **Reindex without RPC.** `indexer.reindex()` replays the raw-log cache and cached `eth_call` results.

## Versioning (schema or handler changes)

Every build has an id: a hash of the schema, contract config, handler and `setup` source, and the optional `version` string. It works the way Ponder's per-deployment schemas do:

- **Separate tables per build.** Each build writes to its own tables, `account__<buildId>`. Readers query plain views, `account`, which point at the live build.
- **The old build keeps serving.** On deploy, a new build starts and the previous build's views keep answering queries.
- **Rebuilds use the cache, not RPC.** The new build replays the shared raw-log cache through its handlers. It only fetches the (address, topic0) spans that the cache's coverage table doesn't vouch for, and it reuses cached `eth_call` results. If only handler logic changed, the rebuild makes no log requests at all. A new contract or event costs exactly its own span.
- **Views swap atomically.** Once the new build reaches the chain head, the views move to it in one transaction. Readers never see a half-built table.
- **Rollback is fast.** The previous build's tables are kept (`keepBuilds`, default 1), so rolling back resumes from its cursor instead of rebuilding.
- **The same build in two processes can't collide.** A process holds a lease on its tables (a heartbeat in `_builds`, `leaseMs` default 30s). If a redeploy has the same build id, for example only an env var changed, and the old process is still running, the new one takes a fresh table set (`<buildId>r1`) and replays from the cache. `indexer.close()` on SIGTERM releases the lease, so the next start resumes those tables directly.
- **Newest process wins the views.** A process only takes the views if no more recently started process is live, so an old process that is still running can't take them back.

The id hashes handler *source text*. If behaviour changes through something the source doesn't show, bump `version`. Examples: an imported helper, an env var, a closed-over value.

## Health endpoints

`indexer.serve({ port })` serves these endpoints. Alternatively, mount `indexer.fetch(req)` in an existing router; it returns `undefined` for other paths.

| Path | 200 when |
|---|---|
| `/health` | The process is up and the database is readable. 503 after a fatal error, e.g. preflight failure or a reorg deeper than finality. |
| `/ready` | This process is live (views point at its tables), within `readiness.maxLagBlocks` of the head (default 20), and a head arrived within `readiness.maxHeadAgeMs` (default 60s). |
| `/status` | Always 200. Returns JSON: build, instance (table set), live instance, phase, cursor, head, lag, head age, websocket/http mode, RPC count, last error. |

## Deploying on Railway

Railway only shifts traffic once the healthcheck passes. It does **not** overlap deployments for a service with a volume attached ("to prevent data corruption"), so the database's location decides what you get:

| Setup | Healthcheck | Downtime on deploy | RPC per deploy |
|---|---|---|---|
| **Postgres (recommended)**: set `DATABASE_URL` to a Railway Postgres | `/ready` (see `examples/railway.json`) | **None.** The old process serves until the new one is at the head; then the views swap and Railway stops the old one. | Only uncached spans. Usually ~0. |
| SQLite on a volume (fallback) | `/health` | Seconds, while the container is replaced. The new build serves the previous build's views while it replays from the cache. | Only uncached spans. Usually ~0. |
| SQLite on ephemeral disk | `/ready`, with `healthcheckTimeout` raised | None | A full sync on every deploy and on every crash restart |

With Postgres, point the API at the same database and query the views. Readers never see a half-built table: the swap is one transaction.

## Status / known gaps

- In SQLite, `bigint` columns are stored as fixed-width text so they sort correctly. In Postgres they're `numeric(78,0)`.
- A database created by the earlier SQLite-only version is rejected: start from a new database.
- On this machine, bulk inserts into Postgres take ~50 µs per row, so a large backfill is 2-3× slower on Postgres than on SQLite. Both are far ahead of RPC time for most ranges.
- Single chain per indexer instance. Run one per chain.
- No GraphQL or HTTP API layer. Query the tables.
- No traces or receipts (`includeTransactionReceipts`-style); events and `eth_call` only.

## Tests

`bun test` runs against an in-process fake chain (HTTP + websocket) that can rewrite its canonical chain. `TEST_DATABASE_URL=postgres://… bun test` runs the same suite on Postgres (one throwaway schema per database). It covers:

- tip reorgs, and deep reorgs inside the range above finality
- a replacement block at the same height arriving over the websocket
- a websocket drop with HTTP fallback, and a silent websocket
- new builds replaying from the cache without log fetches, while old views keep serving
- an added contract fetching only its own span, and rollback to a kept build
- `/health`, `/ready` and `/status`
- the same build started while the old process still runs: separate tables, the newest takes the views, the old one never takes them back
- a reorg seen by one of two processes: only its own tables are reverted, and the shared cache holds finalized logs only
- unfinalized logs moving into the shared cache once finalized
- `insert` on an existing key failing the chunk
- bloom skipping
- non-archive rejection
- atomic chunks on handler failure
- reindexing with zero RPC calls

Scripts:
- `scripts/preflight-check.ts`: run the archive check against any URL
- `scripts/bloom-check.ts`: measure bloom false negatives and pass rate on a real chain
- `scripts/verify-gov.ts`: compare indexed governance state with on-chain view calls
- `scripts/live-demo.ts`: follow the tip on a real chain and print RPC usage

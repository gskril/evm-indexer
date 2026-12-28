# How it works

Sync strategy, storage, guarantees, and what happens when you change the schema or handlers.

## How it syncs

| Range | Strategy | RPC cost |
|---|---|---|
| start → `finalized` | Wide `eth_getLogs`: one call covers every contract and event on the chain, using address + topic0 arrays. Several are in flight, applied in order. No undo log. | ≈ blocks / max range |
| `finalized` → head−K | Range `eth_getLogs`. The end block's hash is read before and after, and every log's `blockHash` must match the canonical header. Writes go to the undo log. | + 1 header per block that has logs |
| last K blocks / live | One block at a time from `newHeads`. Each block's parentHash must match the stored hash of the previous block. The `logsBloom` decides whether to call `eth_getLogs({blockHash})` at all. | ~0 per block without matches |

A block announced by the websocket may not have reached the HTTP endpoint yet. When the bloom says it may match, the block is requested along with its logs, and empty logs are only accepted once the endpoint has the block.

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

  An endpoint that can't be reached or rejects requests (bad API key, inactive app, quota) is skipped with a warning, and the chain runs on its other endpoints. If none is usable, `start()` rejects at once with a `PreflightError` that names each endpoint and its error.
- **RPC failover.** Transport failures, provider/account errors (HTTP 401/402/403, or "inactive", "unauthorized", API key, quota or billing messages) and responses with nothing but rate-limit or internal errors move requests to the next endpoint, with backoff. When only some items of a batch fail transiently, those are retried on the same endpoint. Reverts and other request errors go back to the caller and never count against the endpoint. If every endpoint keeps failing for `rpcOutageMs` (per chain, default 5 minutes), the indexer fails: `start()` rejects during backfill, and `indexer.done` rejects once live. Lower it to be alerted sooner.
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

## Multiple chains

`chains` maps a name to `{ id, rpc, ws?, finality?, … }`. Tuning options are per chain: block ranges, concurrency, tip distance, polling interval, bloom use, `stopAtBlock`.

- **One database, independent progress.** Each chain has its own sync loop, cursor, finality, undo log and preflight check. They all write to one database, one chunk at a time.
- **No cross-chain ordering.** Handlers on different chains aren't ordered relative to each other. Ponder's `omnichain` mode works the same way.
- **Key per-chain data by chain id.** Include `chain.id` in the primary key of any table that more than one chain writes to, as in the [README example](../README.md#quick-start). A reorg reverts only the reorged chain's writes. If two chains update the same row inside their unfinalized windows, the revert restores that chain's earlier value over the other chain's later write.
- **Event ids** are `<chainId>-<block>-<logIndex>`, so they're unique across chains.
- **Readiness.** The views swap, and `/ready` returns 200, only once every chain has reached its head.

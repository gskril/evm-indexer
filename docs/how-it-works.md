# How it works

## Syncing

| Blocks | Method |
|---|---|
| Start to `finalized` | Wide `eth_getLogs` ranges covering every contract and event, several at a time |
| `finalized` to near the head | `eth_getLogs` ranges, with each log's block hash checked against the canonical chain |
| Last few blocks and live | One block at a time, checking that each block's parent matches the previous one |

At the tip, the block's `logsBloom` shows whether it could contain your events, so most blocks need no log request.

A websocket can announce a block before the HTTP endpoint has it. Empty logs for a new block are only accepted once the endpoint has that block.

## Guarantees

- **Atomic writes.** Handler writes, raw logs and progress commit together. A crash or handler error leaves nothing partial.
- **Reorgs are reverted.** Writes above the finalized block can be undone. On a reorg, the indexer goes back to the last shared block and syncs again. A reorg deeper than finality is a fatal error.
- **Contract reads match the event.** `client.readContract` in a handler reads at the event's block hash. Results are cached.
- **Endpoints are checked before indexing.** Each must have the right chain id, your contracts' code, archive state and historical logs. Unreachable endpoints are skipped with a warning. If none work, `start()` rejects.
- **RPC failover.** Outages, account errors and rate limits move requests to the next endpoint. If all of them fail for `rpcOutageMs` (5 minutes by default), the indexer stops with an error.
- **Websocket fallback.** If the socket drops or goes silent, the indexer polls over HTTP and reconnects in the background.

## Multiple chains

Chains share a database but sync independently.

- **Include `chain.id` in the primary key** of any table that several chains write to. Otherwise a reorg on one chain can overwrite another chain's data.
- **Handlers on different chains aren't ordered** relative to each other.
- **Event ids** (`<chainId>-<block>-<logIndex>`) are unique across chains.
- **A new build goes live** only when every chain has reached its head.

Settings such as `pollingIntervalMs`, `finality` and `stopAtBlock` are per chain. `ChainConfig` in [`src/indexer.ts`](../src/indexer.ts) documents all of them.

## Changing the schema or handlers

Each build has an id, made from the schema, chains, contracts, handler source and optional `version`. When it changes:

1. The new build writes to its own tables while the old one keeps serving.
2. It replays cached logs and contract reads, and requests only what's missing. A handler-only change needs no log requests.
3. Once every chain reaches its head, the views switch to the new build in one transaction.

The previous build's tables are kept (`keepBuilds`, default 1), so a rollback resumes where it left off.

**Bump `version` when the handler source doesn't show the change:** an imported helper, an env var, or an ABI imported inside a handler.

### Redeploying the same build

A process holds a lease on its tables. If you redeploy without changing the build, the new process checks its RPCs, takes over the tables and continues. The old one stops, and `indexer.done` resolves so it can exit 0.

- **Run one replica, restarting on failure only.** With `always`, two processes keep taking the tables from each other.
- **Call `indexer.close()` on SIGTERM.** This releases the lease, as does a fatal error. After a hard kill, the lease is held until `leaseMs` passes (30 seconds by default).

## Storage

A `postgres://` URL uses Postgres; anything else is a SQLite file. On Postgres, everything lives in `databaseSchema` (default `public`).

Raw logs are cached in tables shared by all builds, and only once finalized. Everything else belongs to one build, so a reorg in one process never affects another's data.

`insert` fails if the key already exists. Use `upsert` when it might.

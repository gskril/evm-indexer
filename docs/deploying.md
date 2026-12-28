# Deploying

Health endpoints and a Railway setup.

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
4. Add the API as a second service from the same repo, with `DATABASE_URL=${{Postgres.DATABASE_URL}}` and a config like `examples/api/railway.json` (start command `bun examples/api/server.ts`, healthcheck `/health`). Scale its replicas as needed. Keep the indexer at one replica. See [Running the API separately](reading-data.md#running-the-api-separately).

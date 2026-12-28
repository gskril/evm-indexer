# Deploying

## Health endpoints

`indexer.serve({ port })` serves these. To use your own router, call `indexer.fetch(req)`, which returns `undefined` for other paths.

| Path | Returns 200 when |
|---|---|
| `/health` | The process is up and can read the database. Returns 503 after a fatal error. |
| `/ready` | This build is live, and every chain is within `readiness.maxLagBlocks` (default 20) with a head received in the last `readiness.maxHeadAgeMs` (default 60s) |
| `/status` | Always. JSON with progress, lag, RPC count and last error per chain |

## Railway

**Use Postgres in production.** Railway can't overlap deployments of a service with a volume, so SQLite on a volume means a few seconds of downtime per deploy.

| Setup | Volume | Healthcheck | Downtime on deploy |
|---|---|---|---|
| **Postgres** | No | `/ready` | None |
| SQLite | Yes | `/health` | Seconds |

Don't run SQLite without a volume: every deploy or restart would sync from scratch.

To set up Postgres:

1. Add a Postgres service.
2. Set `DATABASE_URL=${{Postgres.DATABASE_URL}}` on the indexer.
3. Use `/ready` as the healthcheck and keep one replica. See [`examples/railway.json`](../examples/railway.json).
4. If you have an API, add it as a second service with the same `DATABASE_URL`. See [`examples/api/railway.json`](../examples/api/railway.json). It can have several replicas.

/**
 * Handler + store throughput without RPC: index START..STOP_AT once (fills the log cache), then
 * time a full replay from the cache.
 *
 *   RPC=... START=36791000 STOP_AT=36796000 DATABASE_URL=postgres://... bun examples/zksync-governance/bench-replay.ts
 */
import { indexer } from './index.ts'

await indexer.start()
const c = indexer.chain('zksync')
const runs = Number(process.env.RUNS ?? 1)
for (let i = 0; i < runs; i++) {
  const logs0 = c.metrics.logs
  const t0 = performance.now()
  await indexer.reindex()
  const secs = (performance.now() - t0) / 1000
  const logs = c.metrics.logs - logs0
  console.log(JSON.stringify({ run: i, secs: +secs.toFixed(2), logs, logsPerSec: Math.round(logs / secs), rss_mb: Math.round(process.memoryUsage().rss / 2 ** 20) }))
}
if (process.env.DIGEST) {
  // Order-independent digest of every table, read through the typed views.
  const { schema } = await import('./schema.ts')
  const out: Record<string, string> = {}
  for (const t of Object.keys(schema)) {
    const rows = (await (indexer.db as any).selectFrom(t).selectAll().execute()).map((r: any) => JSON.stringify(r, (_k, v) => (typeof v === 'bigint' ? v.toString() : v))).sort()
    out[t] = `${rows.length}:${new Bun.CryptoHasher('sha256').update(rows.join('\n')).digest('hex').slice(0, 16)}`
  }
  console.log(JSON.stringify({ digest: out }))
}
await indexer.close()
process.exit(0)

import { expect, test } from 'bun:test'

import { PreflightError, RpcUnavailableError } from '../src/index.ts'
import { A, at, every3, type Harness, harness, state, testDatabases, truth, until } from './harness.ts'

const { sharedDb, freshDb } = testDatabases()

/** These sit through the real RPC retry backoff (about 4s each), so they run concurrently, each on its own harness. */
function outageTest(name: string, run: (h: Harness) => Promise<void>) {
  test.concurrent(name, async () => {
    const h = harness(freshDb)
    try {
      await run(h)
    } finally {
      await h.close()
    }
  }, 40_000)
}

/** An RPC whose provider account is dead: every request gets Alchemy's "App is inactive". */
function inactiveRpc() {
  const s = Bun.serve({ port: 0, fetch: async (req) => {
      const body: any = await req.json()
      return Response.json({ jsonrpc: '2.0', id: Array.isArray(body) ? null : body.id, error: { code: -32600, message: 'App is inactive. Please create a new app' } }, { status: 401 })
    },
  })
  return { url: `http://127.0.0.1:${s.port}/v2/abcdefghijklmnop1234`, stop: () => s.stop(true) }
}

outageTest('a dead endpoint (inactive app) is skipped at boot when another one works', async ({ chain, indexer }) => {
  const c = chain(10, every3)
  c.finalizedLag = 0
  const dead = inactiveRpc()
  const logs: string[] = []
  try {
    const ix = indexer(c, { rpc: [dead.url, c.url], stopAtBlock: 10, log: (m: string) => logs.push(m) })
    await ix.start()
    expect(at(ix)).toBe(10n)
    expect(logs.some((m) => m.includes('warning: skipping rpc') && m.includes('App is inactive') && !m.includes('abcdefghijklmnop1234'))).toBe(true)
  } finally {
    dead.stop()
  }
})

outageTest('every endpoint dead at boot fails fast with a readable PreflightError', async ({ chain, indexer }) => {
  const c = chain(10)
  const dead = inactiveRpc()
  try {
    const ix = indexer(c, { rpc: [dead.url] })
    const t0 = Date.now()
    const err = await ix.start().catch((e) => e)
    expect(Date.now() - t0).toBeLessThan(10_000)
    expect(err).toBeInstanceOf(PreflightError)
    expect(err.message).toBe(`no usable RPC endpoint for chain ${c.chainId}: http://127.0.0.1:${new URL(dead.url).port}/v2/***: endpoint rejected the request (HTTP 401, code -32600): App is inactive. Please create a new app`)
    // done reports the same failure.
    expect(await ix.done.catch((e) => e)).toBe(err)
  } finally {
    dead.stop()
  }
})

outageTest('an endpoint that fails partway through preflight is skipped, not called "not an archive node"', async ({ chain, indexer }) => {
  const c = chain(10, every3)
  c.finalizedLag = 0
  // Proxies to the mock chain but goes down for historical state lookups.
  const flaky = Bun.serve({ port: 0, fetch: async (req) => {
      const body: any = await req.json()
      if (!Array.isArray(body) && body.method === 'eth_getTransactionCount') return new Response('bad gateway', { status: 502 })
      return fetch(c.url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) })
    },
  })
  const logs: string[] = []
  try {
    const ix = indexer(c, { rpc: [`http://127.0.0.1:${flaky.port}/`, c.url], stopAtBlock: 10, log: (m: string) => logs.push(m) })
    await ix.start()
    expect(at(ix)).toBe(10n)
    expect(logs.some((m) => m.includes('warning: skipping rpc') && m.includes('502'))).toBe(true)
  } finally {
    flaky.stop(true)
  }
})

outageTest('stop() during an RPC outage returns promptly and resolves done', async ({ chain, indexer }) => {
  const c = chain(20, every3)
  const ix = indexer(c, { ws: c.wsUrl, pollingIntervalMs: 60_000 })
  await ix.start()
  await until(() => ix.chain('local').headMode === 'ws')
  // Heads keep arriving over the websocket while every HTTP request fails, so a head is stuck riding out the outage.
  c.rpcDown = true
  c.mine([{ who: A, amount: 5n }])
  await Bun.sleep(1_500)
  const t0 = Date.now()
  await ix.stop()
  expect(Date.now() - t0).toBeLessThan(20_000)
  expect(await ix.done.then(() => 'resolved', () => 'rejected')).toBe('resolved')
  c.rpcDown = false
})

outageTest('every RPC down for rpcOutageMs while live is fatal and rejects done', async ({ chain, indexer }) => {
  const c = chain(20, every3)
  const ix = indexer(c, { rpcOutageMs: 1_000 })
  await ix.start()
  c.rpcDown = true
  const e = await ix.done.then(() => undefined, (x) => x)
  c.rpcDown = false
  expect(e).toBeInstanceOf(RpcUnavailableError)
  expect(e.message).toContain('all RPC endpoints failing')
  expect(ix.status().phase).toBe('failed')
})

outageTest('a crash releases the lease, so a restart that exits without close() resumes the same tables', async ({ chain, indexer }) => {
  const c = chain(60, every3)
  c.finalizedLag = 0
  const db = { ...sharedDb(), leaseMs: 60_000 } // a restart never waits this out
  // Crash during backfill: start() rejects (the README's die() exits right here, without close()).
  const first = indexer(c, { ...db, initialBlockRange: 10 }, (amount) => { if (amount === 33n) throw new Error('boom') })
  await expect(first.start()).rejects.toThrow('boom')
  expect(await first.store.cursor(c.chainId)).toBeGreaterThan(0n)

  // Fatal error while live: done rejects.
  const second = indexer(c, { ...db, rpcOutageMs: 1_000 })
  await second.start()
  await until(() => second.status().ready)
  expect(second.store.id).toBe(first.store.id)
  c.rpcDown = true
  await expect(second.done).rejects.toBeInstanceOf(RpcUnavailableError)
  c.rpcDown = false

  const third = indexer(c, db)
  await third.start()
  await until(() => third.status().ready && at(third) === BigInt(c.head()))
  expect(third.store.id).toBe(first.store.id)
  expect(await state(third)).toEqual(truth(c))
})

outageTest('live status line every interval, and a warning when the head stalls', async ({ chain, indexer }) => {
  const c = chain(20, every3)
  const logs: string[] = []
  const ix = indexer(c, { statusLogIntervalMs: 200, log: (m: string) => logs.push(m) })
  await ix.start()
  const mining = setInterval(() => c.mine([{ who: A, amount: 1n }]), 20)
  // A line that saw blocks with logs applied.
  const withLogs = () => logs.find((m) => / at block /.test(m) && /\+[1-9]\d* logs/.test(m))
  await until(() => !!withLogs(), 3000)
  clearInterval(mining)
  expect(withLogs()).toMatch(/\[local\] (live|catchup) at block \d+ \(lag \d+, (ws|http)\) · last 200ms: \+\d+ blocks, \+\d+ logs, \+\d+ rpc, 0 reorgs/)
  // No new blocks, and the RPC agrees: the chain is quiet, which is not a warning.
  await until(() => logs.some((m) => m.endsWith('no new blocks on chain')), 3000)
  expect(logs.some((m) => m.includes('warning'))).toBe(false)
  // No new blocks and the RPC can't be reached: that is a warning.
  c.rpcDown = true
  await until(() => logs.some((m) => m.includes('warning: no new head') && m.includes('rpc head check failed')), 20_000)
  c.rpcDown = false
  await ix.close()
})

outageTest('a same-build process with broken RPCs fails before taking over the running one', async ({ chain, indexer }) => {
  const c = chain(20, every3)
  c.finalizedLag = 5
  const db = sharedDb()
  const ix1 = indexer(c, db)
  await ix1.start()
  await until(() => ix1.status().ready)
  const ix2 = indexer(c, { ...db, rpc: 'http://127.0.0.1:1' }) // e.g. a redeploy with a bad RPC_URL
  expect(ix2.buildId).toBe(ix1.buildId)
  await expect(ix2.start()).rejects.toThrow()
  c.mine([{ who: A, amount: 1n }])
  await until(() => at(ix1) === BigInt(c.head()))
  expect(ix1.status()).toMatchObject({ phase: 'live', ready: true })
})

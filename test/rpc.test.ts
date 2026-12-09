import { expect, test } from 'bun:test'

import { HttpRpc, RpcError, RpcUnavailableError, redact } from '../src/rpc.ts'

test('failover to the next endpoint is logged with redacted urls', async () => {
  const server = Bun.serve({ port: 0, fetch: async (req) => {
      const body = await req.json()
      const one = (r: any) => ({ jsonrpc: '2.0', id: r.id, result: '0x1' })
      return Response.json(Array.isArray(body) ? body.map(one) : one(body))
    },
  })
  const logs: string[] = []
  const dead = 'http://127.0.0.1:1/v2/abcdefghijklmnop1234'
  const rpc = new HttpRpc({ urls: [dead, `http://127.0.0.1:${server.port}/`], retries: 2, log: (m) => logs.push(m) })
  try {
    expect(await rpc.request('eth_chainId', [])).toBe('0x1')
    expect(logs).toHaveLength(1)
    expect(logs[0]).toContain(`rpc: now using http://127.0.0.1:${server.port}/ (http://127.0.0.1:1/v2/*** failed`)
    expect(logs[0]).not.toContain('abcdefghijklmnop1234')
    // Staying on the working endpoint logs nothing more.
    await rpc.request('eth_chainId', [])
    expect(logs).toHaveLength(1)
  } finally {
    server.stop(true)
  }
})

test('redact masks path keys and key-like query params', () => {
  expect(redact('https://zksync-mainnet.g.alchemy.com/v2/abcdefghijklmnop1234')).toBe('https://zksync-mainnet.g.alchemy.com/v2/***')
  expect(redact('https://rpc.example.com/?apikey=s3cret&x=1')).toBe('https://rpc.example.com/?apikey=***&x=1')
  expect(redact('wss://x.example.com/ws?token=abc')).toBe('wss://x.example.com/ws?token=***')
  expect(redact('https://mainnet.era.zksync.io')).toBe('https://mainnet.era.zksync.io')
  expect(redact('https://user:hunter2@node.example.com')).toBe('https://***@node.example.com/')
  expect(redact('wss://acct:s3cr3t@rpc.example.com/ws')).not.toContain('s3cr3t')
  expect(redact('https://rpc.example.com/?auth=abc')).toBe('https://rpc.example.com/?auth=***')
})

/** A JSON-RPC server whose answer per request is decided by `handle` (default: result 0x1). */
function server(handle: (r: any) => { status?: number; body: any } | undefined = () => undefined) {
  const hits: string[] = []
  const s = Bun.serve({ port: 0, fetch: async (req) => {
      const body = await req.json()
      const reqs = Array.isArray(body) ? body : [body]
      for (const r of reqs) hits.push(r.method)
      const custom = handle(reqs[0])
      if (custom) return Response.json(custom.body, { status: custom.status ?? 200 })
      const one = (r: any) => ({ jsonrpc: '2.0', id: r.id, result: '0x1' })
      return Response.json(Array.isArray(body) ? body.map(one) : one(body))
    },
  })
  return { url: `http://127.0.0.1:${s.port}/v2/abcdefghijklmnop1234`, hits, stop: () => s.stop(true) }
}
const inactive = (r: any) => ({ status: 401, body: { jsonrpc: '2.0', id: r?.id ?? null, error: { code: -32600, message: 'App is inactive. Please create a new app or contact support' } } })

test('provider/account errors (inactive app) fail over to the next endpoint', async () => {
  const dead = server(inactive)
  const good = server()
  const logs: string[] = []
  const rpc = new HttpRpc({ urls: [dead.url, good.url], retries: 2, log: (m) => logs.push(m) })
  try {
    expect(await rpc.request('eth_chainId', [])).toBe('0x1')
    // A batch answered with one error object for the whole batch is an endpoint error too.
    const rpc2 = new HttpRpc({ urls: [dead.url, good.url], retries: 2 })
    expect(await rpc2.batch([{ method: 'eth_chainId', params: [] }, { method: 'eth_blockNumber', params: [] }])).toEqual(['0x1', '0x1'])
    expect(logs[0]).toContain('App is inactive')
  } finally {
    dead.stop()
    good.stop()
  }
})

test('reverts are returned to the caller, not treated as endpoint failures', async () => {
  const a = server((r) => ({ body: { jsonrpc: '2.0', id: r.id, error: { code: 3, message: 'execution reverted: not allowed', data: '0x' } } }))
  const b = server()
  const rpc = new HttpRpc({ urls: [a.url, b.url], retries: 2 })
  try {
    const err = await rpc.request('eth_call', [{}, 'latest']).catch((e) => e)
    expect(err).toBeInstanceOf(RpcError)
    expect(err.code).toBe(3)
    expect(a.hits).toHaveLength(1)
    expect(b.hits).toHaveLength(0)
  } finally {
    a.stop()
    b.stop()
  }
})

test('every endpoint failing on a client that never worked fails fast with a readable error', async () => {
  const dead = server(inactive)
  const rpc = new HttpRpc({ urls: [dead.url, 'http://127.0.0.1:1/'], retries: 1, outageMs: 60_000 })
  try {
    const t0 = Date.now()
    const err = await rpc.request('eth_chainId', []).catch((e) => e)
    expect(Date.now() - t0).toBeLessThan(5_000)
    expect(err).toBeInstanceOf(RpcUnavailableError)
    expect(err.message).toContain('App is inactive')
    expect(err.message).toContain('http://127.0.0.1:1/')
    expect(err.message).not.toContain('abcdefghijklmnop1234')
  } finally {
    dead.stop()
  }
})

test('an outage is ridden out up to outageMs, then RpcUnavailableError', async () => {
  let down = false
  const s = server((r) => (down ? inactive(r) : undefined))
  const rpc = new HttpRpc({ urls: [s.url], retries: 1, outageMs: 3_000 })
  try {
    expect(await rpc.request('eth_chainId', [])).toBe('0x1')
    down = true
    setTimeout(() => (down = false), 1_000)
    // Comes back within the window: the request succeeds.
    expect(await rpc.request('eth_chainId', [])).toBe('0x1')
    down = true
    const t0 = Date.now()
    const err = await rpc.request('eth_chainId', []).catch((e) => e)
    expect(err).toBeInstanceOf(RpcUnavailableError)
    expect(Date.now() - t0).toBeGreaterThanOrEqual(2_500)
    // Health probes don't wait out the outage.
    const t1 = Date.now()
    await rpc.request('eth_chainId', [], { failFast: true }).catch(() => {})
    expect(Date.now() - t1).toBeLessThan(2_000)
  } finally {
    s.stop()
  }
}, 20_000)

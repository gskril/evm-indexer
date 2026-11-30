import { expect, test } from 'bun:test'

import { HttpRpc, redact } from '../src/rpc.ts'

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

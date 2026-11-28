import { preflight } from '../src/preflight.ts'
const [url, chainId, start, addr] = process.argv.slice(2)
try {
  await preflight({ urls: [url!], chainId: Number(chainId), startBlock: BigInt(start!), addresses: [addr!], log: console.log })
} catch (e) { console.log('FAIL:', (e as Error).message.slice(0, 300)) }

/**
 * Preflight checks run against EVERY configured endpoint before indexing.
 * The goal is to fail loudly up front instead of silently indexing empty data
 * from a pruned node.
 *
 * - chain id matches config
 * - historical STATE is available at the start block. We don't use eth_getCode
 *   because some pruned nodes serve bytecode for old blocks. Instead we pick a
 *   transaction mined in the start block and ask for its sender's nonce at that
 *   block: it must be > tx.nonce. A node without the state either errors or
 *   returns 0, and both fail the check. No known-good values are needed, so it
 *   works on any chain.
 * - historical LOGS are available. Some nodes prune old receipts and logs
 *   (EIP-4444 history expiry). We take a receipt with logs from that same era
 *   and require eth_getLogs over that block to return those logs.
 *
 * An endpoint that can't be reached or rejects requests (bad API key, inactive app, quota) is
 * skipped with a warning, and the indexer runs on the others. A reachable endpoint that fails a
 * check (wrong chain, pruned) is an error: it would serve wrong data. If no endpoint is usable,
 * preflight throws a PreflightError. Returns the endpoints that passed.
 */
import { HttpRpc, RpcError, RpcTransportError, RpcUnavailableError, hex, redact } from './rpc.ts'

export class PreflightError extends Error {}

type Tx = { hash: string; from: string; nonce: string; type?: string }
type Log = { logIndex: string }
type Receipt = { transactionHash: string; blockNumber: string; logs: Log[] }
type Block = { number: string; hash: string; transactions: Tx[] }

export async function preflight(opts: {
  urls: string[]
  chainId: number
  startBlock: bigint
  addresses: string[]
  log: (msg: string) => void
}): Promise<string[]> {
  const ok: string[] = []
  const unusable: string[] = []
  for (const url of opts.urls) {
    try {
      await check(url, opts)
      ok.push(url)
    } catch (e) {
      // Only "can't reach it / it rejects us" skips an endpoint; anything else is a real failure.
      if (!(e instanceof RpcTransportError)) throw e
      // An exhausted retry already names the endpoint; keep just its error.
      const msg = `${redact(url)}: ${e instanceof RpcUnavailableError ? e.errors.map((x) => x.message).join('; ') : (e as Error).message}`
      unusable.push(msg)
      opts.log(`warning: skipping rpc ${msg}`)
    }
  }
  if (ok.length === 0) throw new PreflightError(`no usable RPC endpoint for chain ${opts.chainId}: ${unusable.join('; ')}`)
  return ok
}

async function check(url: string, opts: { chainId: number; startBlock: bigint; addresses: string[]; log: (msg: string) => void }) {
  // A few seconds of retries, so a brief blip doesn't drop a good endpoint for the whole run.
  const rpc = new HttpRpc({ urls: [url], retries: 4, maxBatchSize: 1 })
  const name = redact(url)
  const chainId = Number(await rpc.request('eth_chainId', []))
  if (chainId !== opts.chainId) {
    throw new PreflightError(`${name}: chain id ${chainId}, expected ${opts.chainId}`)
  }

  // Config sanity: every static address must have code today.
  const codes = await rpc.batch<string>(opts.addresses.map((a) => ({ method: 'eth_getCode', params: [a, 'latest'] })))
  codes.forEach((c, i) => {
    if (c instanceof RpcError || c === '0x') {
      throw new PreflightError(`${name}: no contract code at ${opts.addresses[i]} on chain ${opts.chainId}`)
    }
  })

  const { block, tx } = await findBlockWithTx(rpc, opts.startBlock, name)
  const n = Number(block.number)

  // State check.
  let nonceAtBlock: string
  try {
    nonceAtBlock = await rpc.request<string>('eth_getTransactionCount', [tx.from, block.number])
  } catch (e) {
    if (e instanceof RpcTransportError) throw e
    throw new PreflightError(
      `${name}: not an archive node. Historical state at block ${n} unavailable: ${(e as Error).message}`,
    )
  }
  if (BigInt(nonceAtBlock) <= BigInt(tx.nonce)) {
    throw new PreflightError(
      `${name}: not an archive node. It reported nonce ${BigInt(nonceAtBlock)} for ${tx.from} at block ${n}, ` +
        `but that account sent a tx with nonce ${BigInt(tx.nonce)} in that block (empty/stale state returned)`,
    )
  }

  // History (logs) check.
  const receipt = await findReceiptWithLogs(rpc, block, name)
  if (receipt) {
    const blockNumber = hex(BigInt(receipt.blockNumber))
    const txHash = receipt.transactionHash.toLowerCase()
    let logs: (Log & { transactionHash: string })[]
    try {
      logs = await rpc.request<typeof logs>('eth_getLogs', [{ fromBlock: blockNumber, toBlock: blockNumber }])
    } catch (e) {
      if (e instanceof RpcTransportError) throw e
      throw new PreflightError(`${name}: historical logs unavailable at block ${receipt.blockNumber}: ${(e as Error).message}`)
    }
    const missing = new Set(receipt.logs.map((l) => BigInt(l.logIndex)))
    for (const l of logs) {
      if (l.transactionHash.toLowerCase() === txHash) missing.delete(BigInt(l.logIndex))
    }
    if (missing.size) {
      throw new PreflightError(
        `${name}: eth_getLogs for block ${BigInt(receipt.blockNumber)} is missing ${missing.size} of ${receipt.logs.length} logs ` +
          `for tx ${receipt.transactionHash} (pruned log history?)`,
      )
    }
  } else {
    opts.log(`${name}: no receipts with logs near block ${n}; log-history check skipped`)
  }
  opts.log(`preflight ok: ${name} (chain ${chainId}, archive state + logs at block ${n})`)
}

/**
 * Transaction types whose sender nonce is the account nonce and increments: legacy, 2930, 1559,
 * 4844, 7702, and zkSync's EIP-712 (0x71). L2 system/deposit types are excluded because their
 * `nonce` field is not the sender's account nonce: OP deposits (0x7e), zkSync priority (0xff), and
 * Arbitrum's 0x64-0x6a (every Arbitrum block starts with an ArbOS internal tx, type 0x6a from
 * 0x…0a4b05, nonce 0, which never increments).
 */
const USER_TX_TYPES = new Set(['0x0', '0x1', '0x2', '0x3', '0x4', '0x71'])

async function findBlockWithTx(rpc: HttpRpc, from: bigint, name: string) {
  // Scan forward from the start block for a regular (non-system) transaction.
  for (let b = from; b < from + 200n; b += 10n) {
    const reqs = Array.from({ length: 10 }, (_, i) => ({ method: 'eth_getBlockByNumber', params: [hex(b + BigInt(i)), true] }))
    const blocks = await rpc.batch<Block | null>(reqs)
    for (const blk of blocks) {
      if (blk instanceof RpcError) throw new PreflightError(`${name}: eth_getBlockByNumber failed: ${blk.message}`)
      if (blk === null) throw new PreflightError(`${name}: block history unavailable (block ${b} returned null)`)
      const tx = blk.transactions.find(
        (t) => t.from && !/^0x0+$/.test(t.from) && !/^0x0+8001$/i.test(t.from) && (t.type === undefined || USER_TX_TYPES.has(t.type)),
      )
      if (tx) return { block: blk, tx }
    }
  }
  throw new PreflightError(`${name}: could not find any transaction near block ${from} to verify archive state`)
}

const RECEIPT_LIMIT = 20
const RECEIPT_BLOCKS = 5

/**
 * A receipt with logs near `block`, to check that eth_getLogs still serves that history.
 * User txs first (L2 system/deposit txs usually have no logs); looks a few blocks ahead
 * when the first block has none.
 */
async function findReceiptWithLogs(rpc: HttpRpc, block: Block, name: string) {
  let blk: Block | null = block
  for (let i = 0; i < RECEIPT_BLOCKS && blk; i++) {
    const txs: Tx[] = []
    const system: Tx[] = []
    for (const tx of blk.transactions) {
      if (tx.type === undefined || USER_TX_TYPES.has(tx.type)) txs.push(tx)
      else if (system.length < RECEIPT_LIMIT) system.push(tx)
      if (txs.length === RECEIPT_LIMIT) break
    }
    txs.push(...system.slice(0, RECEIPT_LIMIT - txs.length))
    const receipts = await rpc.batch<Receipt | null>(txs.map((t) => ({ method: 'eth_getTransactionReceipt', params: [t.hash] })))
    for (let j = 0; j < receipts.length; j++) {
      const r = receipts[j]
      if (r instanceof RpcError || r === null) throw new PreflightError(`${name}: receipt for ${txs[j]!.hash} unavailable (pruned history?)`)
      if (r.logs.length > 0) return r
    }
    if (i + 1 === RECEIPT_BLOCKS) break
    const next: Block | null = await rpc.request<Block | null>('eth_getBlockByNumber', [hex(BigInt(blk.number) + 1n), true]).catch((e) => {
      if (e instanceof RpcTransportError) throw e
      return null
    })
    blk = next
  }
  return undefined
}

export { redact }

/**
 * Port of zksync-governance/indexer (Ponder) to this library. Handlers mirror
 * indexer/src/{Governor,Token,CappedMinter}.ts. ABIs come straight from the
 * repo's `shared` package.
 *
 *   RPC=... WS=... DB=gov.db PORT=42069 bun examples/zksync-governance.ts
 */
import { type Tokens, marked } from 'marked'
import type { AbiEvent } from 'viem'
import { keccak256, toHex, zeroAddress } from 'viem'

import {
  ZkCappedMinterV2,
  ZkCappedMinterV2Factory,
  ZkGovOpsGovernor,
  ZkProtocolGovernor,
  ZkToken,
  ZkTokenGovernor,
} from '../../zksync-governance/shared/src/contracts/index.ts'
import { createIndexer } from '../src/index.ts'

const env = process.env
const bench = env.BENCH_RANGE === '1' // same fixed range as the Ponder baseline
// START_BACK=20000 -> start every contract 20k blocks before head (state before that needs seeding via indexer.setup()).
const back = env.START_BACK ? -Number(env.START_BACK) : env.START ? Number(env.START) : undefined

export const indexer = createIndexer({
  chainId: 324,
  rpc: (env.RPC ?? '').split(',').filter(Boolean),
  ws: env.WS,
  // Postgres in production (DATABASE_URL), a SQLite file otherwise.
  database: env.DATABASE_URL ?? env.DB ?? 'gov.db',
  databaseSchema: env.DATABASE_SCHEMA,
  stopAtBlock: env.STOP_AT ? BigInt(env.STOP_AT) : undefined,
  version: env.VERSION,
  concurrency: Number(env.CONCURRENCY ?? 4),
  // zkSync Era has a single sequencer and doesn't reorg in practice. Its `finalized` tag
  // (L1-executed batches) lags ~23h, which would put ~13k blocks in the reorg-protected window.
  // N confirmations keeps a small undo window instead.
  finality: { confirmations: Number(env.CONFIRMATIONS ?? 64) },
  schema: {
    proposal: {
      primaryKey: 'id',
      columns: {
        id: 'bigint', title: 'text', createdAtBlock: 'bigint', createdAtTimestamp: 'bigint', queuedAtTimestamp: 'bigint',
        executedAtTimestamp: 'bigint', canceledAtTimestamp: 'bigint', quorum: 'bigint', forVotes: 'bigint', againstVotes: 'bigint',
        abstainVotes: 'bigint', createTransaction: 'hex', executeTransaction: 'hex', descriptionHash: 'hex', governor: 'hex',
        summary: 'text', proposer: 'hex', targets: 'json', values: 'json', signatures: 'json', calldatas: 'json',
        startTimestamp: 'bigint', endTimestamp: 'bigint', description: 'text',
      },
    },
    proposalCanceledEvent: { primaryKey: 'id', columns: { id: 'text', timestamp: 'bigint', proposalId: 'bigint' } },
    proposalCreatedEvent: {
      primaryKey: 'id',
      columns: { id: 'text', timestamp: 'bigint', proposalId: 'bigint', proposer: 'hex', targets: 'json', values: 'json', signatures: 'json', calldatas: 'json', voteStart: 'bigint', voteEnd: 'bigint', description: 'text' },
    },
    proposalExtendedEvent: { primaryKey: 'id', columns: { id: 'text', timestamp: 'bigint', proposalId: 'bigint', extendedDeadline: 'bigint' } },
    proposalExecutedEvent: { primaryKey: 'id', columns: { id: 'text', timestamp: 'bigint', transaction: 'hex', proposalId: 'bigint' } },
    proposalQueuedEvent: { primaryKey: 'id', columns: { id: 'text', timestamp: 'bigint', proposalId: 'bigint', eta: 'bigint' } },
    timelockChangeEvent: { primaryKey: 'id', columns: { id: 'text', timestamp: 'bigint', oldTimelock: 'hex', newTimelock: 'hex' } },
    voteCastEvent: {
      primaryKey: 'id',
      indexes: [['proposalId'], ['voter']],
      columns: { id: 'text', timestamp: 'bigint', transaction: 'hex', voter: 'hex', proposalId: 'bigint', proposalStartTimestamp: 'bigint', support: 'int', weight: 'bigint', reason: 'text' },
    },
    account: { primaryKey: 'address', indexes: [['votes']], columns: { address: 'hex', delegate: 'hex', votes: 'bigint' } },
    delegateChangedEvent: { primaryKey: 'id', columns: { id: 'text', timestamp: 'bigint', delegator: 'hex', fromDelegate: 'hex', toDelegate: 'hex' } },
    delegateVotesChangedEvent: { primaryKey: 'id', columns: { id: 'text', timestamp: 'bigint', delegate: 'hex', previousBalance: 'bigint', newBalance: 'bigint' } },
    cappedMinterCreatedEvent: { primaryKey: 'id', columns: { id: 'text', timestamp: 'bigint', minter: 'hex' } },
    cappedMinter: {
      primaryKey: 'address',
      columns: { address: 'hex', createdAt: 'int', mintable: 'hex', admin: 'hex', cap: 'bigint', minted: 'bigint', startTime: 'int', expirationTime: 'int', minter: 'hex' },
    },
  },
  contracts: {
    Governor: {
      abi: ZkTokenGovernor.abi,
      address: [ZkTokenGovernor.address, ZkProtocolGovernor.address, ZkGovOpsGovernor.address],
      startBlock: back ?? ZkProtocolGovernor.startBlock,
    },
    Token: { abi: ZkToken.abi, address: ZkToken.address, startBlock: back ?? (bench ? 55_000_000 : ZkToken.startBlock) },
    CappedMinterFactory: { abi: ZkCappedMinterV2Factory.abi, address: ZkCappedMinterV2Factory.address, startBlock: back ?? ZkCappedMinterV2Factory.startBlock },
    CappedMinter: {
      abi: ZkCappedMinterV2.abi,
      startBlock: back ?? ZkCappedMinterV2Factory.startBlock,
      factory: { address: ZkCappedMinterV2Factory.address, event: ZkCappedMinterV2Factory.abi[1] as AbiEvent, parameter: 'minterAddress' },
    },
  },
})

// ------------------------------------------------------------------ Governor
indexer.on('Governor:ProposalCanceled', async ({ event, db }) => {
  await db.insert('proposalCanceledEvent', { id: event.id, timestamp: event.block.timestamp, proposalId: event.args.proposalId })
  await db.update('proposal', { id: event.args.proposalId }, { canceledAtTimestamp: event.block.timestamp })
})

indexer.on('Governor:ProposalCreated', async ({ event, db, client }) => {
  const a = event.args
  const values = a.values.map((v: bigint) => String(v))
  await db.insert('proposalCreatedEvent', { id: event.id, timestamp: event.block.timestamp, proposalId: a.proposalId, proposer: a.proposer, targets: a.targets, values, signatures: a.signatures, calldatas: a.calldatas, voteStart: a.voteStart, voteEnd: a.voteEnd, description: a.description })
  const quorum = await client.readContract<bigint>({ abi: ZkTokenGovernor.abi, address: event.log.address, functionName: 'quorum', args: [event.block.timestamp - 1n] })
  await db.insert('proposal', {
    id: a.proposalId, title: getTitle(a.description), createdAtBlock: event.block.number, createdAtTimestamp: event.block.timestamp,
    quorum, forVotes: 0n, againstVotes: 0n, abstainVotes: 0n, createTransaction: event.transaction.hash,
    descriptionHash: keccak256(toHex(a.description)), summary: getSummary(a.description), startTimestamp: a.voteStart,
    endTimestamp: a.voteEnd, governor: event.log.address, proposer: a.proposer, targets: a.targets, values,
    signatures: a.signatures, calldatas: a.calldatas, description: removeTitle(a.description),
  })
})

indexer.on('Governor:ProposalExtended', async ({ event, db }) => {
  await db.insert('proposalExtendedEvent', { id: event.id, timestamp: event.block.timestamp, proposalId: event.args.proposalId, extendedDeadline: event.args.extendedDeadline })
  await db.update('proposal', { id: event.args.proposalId }, { endTimestamp: event.args.extendedDeadline })
})

indexer.on('Governor:ProposalExecuted', async ({ event, db }) => {
  await db.insert('proposalExecutedEvent', { id: event.id, timestamp: event.block.timestamp, transaction: event.transaction.hash, proposalId: event.args.proposalId })
  await db.update('proposal', { id: event.args.proposalId }, { executedAtTimestamp: event.block.timestamp, executeTransaction: event.transaction.hash })
})

indexer.on('Governor:ProposalQueued', async ({ event, db }) => {
  await db.insert('proposalQueuedEvent', { id: event.id, timestamp: event.block.timestamp, proposalId: event.args.proposalId, eta: event.args.eta })
  await db.update('proposal', { id: event.args.proposalId }, { queuedAtTimestamp: event.block.timestamp })
})

indexer.on('Governor:TimelockChange', async ({ event, db }) => {
  await db.insert('timelockChangeEvent', { id: event.id, timestamp: event.block.timestamp, oldTimelock: event.args.oldTimelock, newTimelock: event.args.newTimelock })
})

indexer.on('Governor:VoteCast', async ({ event, db }) => {
  const a = event.args
  const p = await db.find('proposal', { id: a.proposalId })
  await db.insert('voteCastEvent', { id: event.id, timestamp: event.block.timestamp, transaction: event.transaction.hash, voter: a.voter, proposalId: a.proposalId, proposalStartTimestamp: p?.startTimestamp ?? 0n, support: a.support, weight: a.weight, reason: a.reason })
  const col = a.support === 0 ? 'againstVotes' : a.support === 1 ? 'forVotes' : a.support === 2 ? 'abstainVotes' : undefined
  if (col) await db.update('proposal', { id: a.proposalId }, (row) => ({ [col]: row[col] + a.weight }))
})

// ------------------------------------------------------------------ Token
indexer.on('Token:DelegateChanged', async ({ event, db }) => {
  const a = event.args
  await db.insert('delegateChangedEvent', { id: event.id, timestamp: event.block.timestamp, delegator: a.delegator, fromDelegate: a.fromDelegate, toDelegate: a.toDelegate })
  await db.upsert('account', { address: a.delegator, delegate: a.toDelegate }, { delegate: a.toDelegate })
})

indexer.on('Token:DelegateVotesChanged', async ({ event, db }) => {
  const a = event.args
  await db.insert('delegateVotesChangedEvent', { id: event.id, timestamp: event.block.timestamp, delegate: a.delegate, previousBalance: a.previousBalance, newBalance: a.newBalance })
  await db.upsert('account', { address: a.delegate, votes: a.newBalance }, { votes: a.newBalance })
})

// ------------------------------------------------------------------ CappedMinter
const minterRole = keccak256(toHex('MINTER_ROLE'))

indexer.on('CappedMinterFactory:CappedMinterV2Created', async ({ event, db }) => {
  const a = event.args
  await db.insert('cappedMinterCreatedEvent', { id: event.id, timestamp: event.block.timestamp, minter: a.minterAddress })
  await db.insert('cappedMinter', { address: a.minterAddress, mintable: a.mintable, admin: a.admin, cap: a.cap, startTime: Number(a.startTime), expirationTime: Number(a.expirationTime), createdAt: Number(event.block.timestamp), minted: 0n, minter: zeroAddress })
})

indexer.on('CappedMinter:Minted', async ({ event, db }) => {
  await db.update('cappedMinter', { address: event.log.address }, (row) => ({ minted: row.minted + event.args.amount }))
})

indexer.on('CappedMinter:RoleGranted', async ({ event, db }) => {
  if (event.args.role === minterRole) await db.update('cappedMinter', { address: event.log.address }, { minter: event.args.account })
})

// ------------------------------------------------------------------ utils (copied from indexer/src/utils.ts)
function firstHeading(description: string) {
  return marked.lexer(description).find((t) => t.type === 'heading' && t.depth === 1) as Tokens.Heading | undefined
}
function getTitle(description: string) {
  return firstHeading(description)?.text ?? description.slice(0, 60) + '...'
}
function removeTitle(description: string) {
  const h = firstHeading(description)
  return marked.lexer(description).filter((t: any) => t.type !== h?.type || t.depth !== h?.depth || t.text !== h?.text).map((t) => t.raw).join('')
}
function getSummary(description: string) {
  const table = marked.lexer(description).find((t) => t.type === 'table') as Tokens.Table | undefined
  if (!table) return null
  const rows = table.rows.map((row) => row.map((cell) => cell.tokens as Tokens.Text[]))
  const row = rows.find((r) => (r[0]?.[0]?.text?.trim().replace(/[:|\t]/g, '') || '') === 'One Sentence Summary')
  return row ? (row[1]?.map((c) => c.text).join('') ?? null) : null
}

if (import.meta.main) {
  const t0 = Date.now()
  // /health, /ready, /status. Start serving before start() so the deploy platform can poll during sync.
  if (env.PORT) indexer.serve({ port: Number(env.PORT) })
  // Release this process's lease on shutdown so the next deploy can resume its tables.
  process.on('SIGTERM', () => void indexer.close().finally(() => process.exit(0)))
  await indexer.start()
  if (env.RUN_SECS) {
    await Bun.sleep(Number(env.RUN_SECS) * 1000)
    console.log(JSON.stringify({ block: String(indexer.currentBlock), mode: indexer.headMode, totalRequests: indexer.totalRequests(), ...indexer.rpc.stats, metrics: indexer.metrics }, null, 2))
    await indexer.close()
    process.exit(0)
  }
  if (indexer['cfg'].stopAtBlock !== undefined) {
    const secs = ((Date.now() - t0) / 1000).toFixed(1)
    console.log(JSON.stringify({ seconds: Number(secs), totalRequests: indexer.totalRequests(), ...indexer.rpc.stats, metrics: indexer.metrics }, null, 2))
  }
}

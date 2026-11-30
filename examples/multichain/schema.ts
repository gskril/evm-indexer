import { t, table } from '../../src/schema.ts'

/** Rows are keyed by chain id, so the same contract on several chains never collides. */
export const schema = {
  delegate: table(
    { chainId: t.int().notNull(), address: t.hex().notNull(), votes: t.bigint().notNull(), block: t.bigint().notNull() },
    { primaryKey: ['chainId', 'address'], indexes: [['chainId', 'votes']] },
  ),
  delegation: table(
    { chainId: t.int().notNull(), delegator: t.hex().notNull(), delegate: t.hex().notNull(), block: t.bigint().notNull() },
    { primaryKey: ['chainId', 'delegator'] },
  ),
  pool: table(
    { chainId: t.int().notNull(), address: t.hex().notNull(), token0: t.hex().notNull(), token1: t.hex().notNull(), fee: t.int().notNull(), block: t.bigint().notNull() },
    { primaryKey: ['chainId', 'address'] },
  ),
}

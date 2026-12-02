/**
 * Typed read access to an indexer database from a separate (Bun) process, e.g. an API.
 * For Node, use any Kysely dialect with `IndexerPlugin` from `@gregskril/evm-indexer/schema`.
 */
import { Kysely } from 'kysely'

import { BunPostgresDialect, BunSqliteDialect, isPostgresUrl, type PgPoolOptions } from './dialects.ts'
import { type Database, IndexerPlugin, type Schema } from './schema.ts'

export function createReader<S extends Schema>(schema: S, opts: { database: string; databaseSchema?: string; max?: number; pool?: PgPoolOptions }): Kysely<Database<S>> {
  const pg = isPostgresUrl(opts.database)
  const db = new Kysely<Database<S>>({
    dialect: pg ? new BunPostgresDialect(opts.database, { ...opts.pool, max: opts.max ?? opts.pool?.max }) : new BunSqliteDialect(opts.database),
    plugins: [new IndexerPlugin(schema, { dialect: pg ? 'postgres' : 'sqlite' })],
  })
  return pg && opts.databaseSchema ? db.withSchema(opts.databaseSchema) : db
}

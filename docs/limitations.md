# Limitations

- Bun only, because the indexer uses `bun:sqlite`, `Bun.SQL` and `Bun.serve`. The read side (`@gregskril/evm-indexer/schema` plus any Kysely dialect) also works in Node.
- Use Bun 1.4 or later. On Bun 1.3, Postgres writes work, but a transaction can fail when its pooled connection reaches `pool.maxLifetime` (a Bun 1.3 bug).
- Text and JSON values can't contain NUL (`\u0000`), because Postgres can't store it. Writes that contain one throw an error naming the column, on both dialects. Decide in the handler how to represent such strings, e.g. store a hash or an encoded form.
- In SQLite, `bigint` columns are stored as fixed-width text so they sort correctly. In Postgres they're `numeric(78,0)`.
- A database created by an earlier version of this library is rejected; start from a new database.
- Table names are limited to 40 characters, so physical names stay within Postgres's 63-byte identifier limit.
- `reindex()` only runs while every chain is stopped. It rewrites the current instance's tables in place, so a failure halfway leaves them partly rebuilt. For rebuilds while serving, bump `version` instead: that builds new tables and swaps the views only when they're complete.
- The build id hashes handler source and each contract's ABI. It can't see ABIs or helpers that handlers import from elsewhere; bump `version` when those change.
- The reader plugin decodes columns selected from tables, through aliases and joins. It doesn't decode columns that come out of derived tables or CTEs. On SQLite, comparing a bigint column against an int column compares their stored representations, so cast explicitly.
- No GraphQL. Query the views with Kysely or SQL.
- No traces or receipts (`includeTransactionReceipts`-style); events and `eth_call` only.
- Handlers inside a chunk see their own buffered writes through `db.find`, but raw SQL against the database doesn't see unflushed writes.

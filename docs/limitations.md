# Limitations

- **Bun only, 1.4 or later.** On Bun 1.3, Postgres transactions can fail when a pooled connection expires. [Reading data](reading-data.md) also works from Node.
- **Events and `eth_call` only.** No traces, receipts or GraphQL.
- **No NUL characters (`\u0000`)** in text or JSON, because Postgres can't store them. The write throws, so encode or hash such strings first.
- **Table names** can have at most 40 characters.
- **Raw SQL in handlers** doesn't see writes that haven't been committed yet. `db.find` does.
- **`reindex()`** needs every chain stopped and rewrites tables in place, so a failure leaves them partly rebuilt. To rebuild while serving, bump `version`.
- **On SQLite,** `bigint` columns are stored as fixed-width text so they sort correctly. Cast explicitly when comparing one with an `int` column.
- **No database upgrades.** A database from an earlier version of this library is rejected; start with a new one.

import { afterAll } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

/** One directory per suite, with a separate SQLite file for each shared database. */
export function temporaryDatabases() {
  let dir: string | undefined
  let next = 0
  afterAll(() => {
    if (dir) rmSync(dir, { recursive: true, force: true })
  })
  return () => {
    dir ??= mkdtempSync(join(tmpdir(), 'evmidx-'))
    return join(dir, `${next++}.db`)
  }
}

// Emit a standalone Kysely types file for an indexer schema (its only import is `kysely`).
//   bun scripts/generate-types.ts examples/zksync-governance/schema.ts [exportName=schema] > db-types.ts
import { resolve } from 'node:path'
import { generateTypes } from '../src/codegen.ts'

const [file, name = 'schema'] = process.argv.slice(2)
if (!file) throw new Error('usage: bun scripts/generate-types.ts <schema module> [export name]')
const mod = await import(resolve(file))
if (!mod[name]) throw new Error(`${file} has no export named ${name}`)
process.stdout.write(generateTypes(mod[name]))

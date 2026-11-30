import { expect, test } from 'bun:test'

import { KeyFilter } from '../src/keyfilter.ts'

test('key filter has no false negatives and a low false-positive rate as it grows', () => {
  const f = new KeyFilter(1000)
  const n = 200_000
  for (let i = 0; i < n; i++) f.add(`["0x${i.toString(16).padStart(40, '0')}"]`)
  for (let i = 0; i < n; i++) expect(f.has(`["0x${i.toString(16).padStart(40, '0')}"]`)).toBe(true)
  let fp = 0
  const probes = 100_000
  for (let i = 0; i < probes; i++) if (f.has(`["0x${(n + i).toString(16).padStart(40, '0')}"]`)) fp++
  expect(fp / probes).toBeLessThan(0.02)
  expect(f.size).toBe(n)
  // ~1.5-2 bytes per key; layers double, so allow some slack.
  expect(f.bytes / n).toBeLessThan(4)
})

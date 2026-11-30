/**
 * A scalable Bloom filter over strings. `has` answers "definitely absent" (false) or "maybe
 * present" (true). It never forgets a key, so it stays a safe over-approximation of a table's
 * primary keys through deletes and rolled-back writes.
 *
 * Layers double in capacity as keys are added, and each layer's false-positive rate is half the
 * previous one's, so the overall rate stays under 2 × `fpr` (1% by default) at about 1.5–2 bytes
 * per key, without knowing the table size up front.
 */
export class KeyFilter {
  private layers: { bits: Uint32Array; m: number; k: number; cap: number; n: number }[] = []
  size = 0

  constructor(
    initialCapacity = 1 << 16,
    private fpr = 0.005,
  ) {
    this.grow(initialCapacity)
  }

  private grow(cap: number) {
    const p = this.fpr / 2 ** this.layers.length
    const m = Math.max(64, Math.ceil((-cap * Math.log(p)) / Math.LN2 ** 2 / 32) * 32)
    const k = Math.max(1, Math.round((m / cap) * Math.LN2))
    this.layers.push({ bits: new Uint32Array(m / 32), m, k, cap, n: 0 })
  }

  add(key: string) {
    let l = this.layers[this.layers.length - 1]!
    if (l.n >= l.cap) {
      this.grow(l.cap * 2)
      l = this.layers[this.layers.length - 1]!
    }
    const [h1, h2] = hashes(key)
    for (let i = 0; i < l.k; i++) {
      const bit = (h1 + i * h2) >>> 0
      const b = bit % l.m
      l.bits[b >>> 5]! |= 1 << (b & 31)
    }
    l.n++
    this.size++
  }

  has(key: string): boolean {
    const [h1, h2] = hashes(key)
    for (const l of this.layers) {
      let hit = true
      for (let i = 0; i < l.k; i++) {
        const b = ((h1 + i * h2) >>> 0) % l.m
        if ((l.bits[b >>> 5]! & (1 << (b & 31))) === 0) {
          hit = false
          break
        }
      }
      if (hit) return true
    }
    return false
  }

  /** Approximate memory use in bytes. */
  get bytes() {
    return this.layers.reduce((a, l) => a + l.bits.byteLength, 0)
  }
}

function hashes(key: string): [number, number] {
  // Lone surrogates are bound to the database as U+FFFD, so hash them the same way.
  const s = key as string & { isWellFormed(): boolean; toWellFormed(): string }
  const k = s.isWellFormed() ? key : s.toWellFormed()
  return [Bun.hash.murmur32v3(k, 0), Bun.hash.murmur32v3(k, 0x9747b28c) | 1]
}

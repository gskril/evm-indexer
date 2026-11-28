import { hexToBytes, keccak256 } from 'viem'

/** Standard Ethereum 2048-bit logs bloom membership test. */
export function inBloom(bloom: `0x${string}`, value: `0x${string}`): boolean {
  const b = hexToBytes(bloom)
  const h = hexToBytes(keccak256(value))
  for (let i = 0; i < 6; i += 2) {
    const bit = ((h[i]! << 8) | h[i + 1]!) & 0x7ff
    const byte = 255 - Math.floor(bit / 8)
    if ((b[byte]! & (1 << (bit % 8))) === 0) return false
  }
  return true
}

const ZERO_BLOOM = `0x${'0'.repeat(512)}`

/**
 * Could the block contain a log from any of `addresses` with topic0 in `topics`?
 * A zero/missing bloom is treated as "maybe": some chains don't populate it.
 */
export function bloomMayMatch(bloom: `0x${string}` | undefined, addresses: string[], topics: string[]): boolean {
  if (!bloom || bloom === ZERO_BLOOM) return true
  return addresses.some((a) => inBloom(bloom, a as `0x${string}`)) && topics.some((t) => inBloom(bloom, t as `0x${string}`))
}

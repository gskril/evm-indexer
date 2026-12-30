# Factories

Use a factory when a contract's addresses come from events. Each `parameter` value of `event` becomes an indexed address.

```ts
contracts: {
  // Fixed factory addresses
  Pool: { abi: poolAbi, chain: 'base', startBlock: 1_371_680, factory: { address: ['0x…', '0x…'], event: poolCreated, parameter: 'pool' } },
  // Recursive: every Registry can link more Registries
  Registry: {
    abi: registryAbi,
    chain: 'mainnet',
    address: [ROOT_REGISTRY, ETH_REGISTRY],
    startBlock: 26_105_621,
    factory: { contract: 'Registry', event: subregistryUpdated, parameter: 'subregistry', history: 'full' },
  },
}
```

- **`factory.address`** is one or more fixed factory addresses.
- **`factory.contract`** treats every address of that contract as a factory, including discovered ones. A contract can name itself, to any depth. You can combine it with `address`.

Each child is added once, at its earliest link, even with cycles or several parents. Unlinking doesn't remove a child, and the zero address is ignored. Every 500 addresses add another `eth_getLogs` request per range.

Use `factory.liveTopicOnly: true` for large sets of children with selective event topics. At the tip, the indexer requests those topics by block hash and checks emitting addresses locally. Common topics can increase response size. If the provider rejects the filter or exceeds the response limit, the indexer retries with address batches. Backfill continues to use address filters.

## `history`

| Value | Which of a child's events are indexed |
|---|---|
| `'fromDiscovery'` (default) | From the block that linked it, including earlier events in that block |
| `'full'` | From the contract's `startBlock`, including events before it was linked |

With `'full'`, the order depends on when the child is found:

- **During backfill,** all children are found first, so events are handled in chain order.
- **Later, such as at the tip,** the child's past events are handled right after the event that linked it. `event.block` is still the original block.
- **In a rebuild,** those events go back to chain order.

**Write handlers that work in either order.** For example, don't assume the link was handled before the child's other events.

## Reorgs and rebuilds

A reorg removes children linked in the dropped blocks, along with everything written because of them. They're found again if the new fork links them. Rebuilds find known children in the cache, without new log requests. Changing any factory setting starts a new build.

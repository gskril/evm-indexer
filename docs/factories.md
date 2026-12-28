# Factories

Index contracts whose addresses come from onchain events.

A contract without fixed addresses gets them from a factory event: every `parameter` of `event` emitted by a factory is a child address.

```ts
contracts: {
  // Fixed factory address(es)
  Pool: { abi: poolAbi, chain: 'base', startBlock: 1_371_680, factory: { address: ['0x…', '0x…'], event: poolCreated, parameter: 'pool' } },
  // Recursive: every Registry address, static or discovered, is a factory for more Registries
  Registry: {
    abi: registryAbi,
    chain: 'mainnet',
    address: [ROOT_REGISTRY, ETH_REGISTRY], // seeds
    startBlock: 26_105_621,
    factory: { contract: 'Registry', event: subregistryUpdated, parameter: 'subregistry', history: 'full' },
  },
}
```

- **`factory.address`**: one address or an array.
- **`factory.contract`**: every address of that contract on the chain is a factory, its static addresses and every child discovered for it. A contract naming itself is a recursive factory: children link children to any depth. `address` and `contract` can be combined.
- **Discovery is resolved per range.** A tree created in one block, or one transaction, is followed down to its last level before the range is applied. Cycles (a registry linking an ancestor, itself or a seed) and a child linked by several parents add the child once, at its earliest link. Children are not removed when a parent unlinks them, and the zero address (an unlink, in ENSv2) is never a child.
- **Requests.** Address lists go out 500 per `eth_getLogs` request, so large child sets work, at the cost of more requests per range.

## `history`

| `history` | A child's events are indexed |
|---|---|
| `'fromDiscovery'` (default) | from the block of the factory event that linked it. The whole block counts, so events the child emitted earlier in the same block or transaction (e.g. in its constructor) are included. |
| `'full'` | from the placement's `startBlock`, including events the child emitted before it was linked (e.g. a registry that was filled first and linked later). |

Ordering with `'full'`:
- **Backfill (start → finalized) is in chain order.** Before any handler runs, the indexer scans only the factory events over the whole range, repeating for each newly found factory until no new children appear. Then every child is known, and backfill applies its whole history in chain order, before the event that links it. The children are stored right away, so a restart doesn't lose them.
- **A child discovered later is delivered at discovery.** That covers children linked above the finalized block (catch-up and the tip), and children linked past the point an earlier run stopped at. The indexer fetches the child's history (and that of children it linked in that history, recursively) and applies it **right after the factory event that linked it**, in its original order. Then the rest of the block follows. `event.block` and `event.id` are the events' own; their writes belong to the discovery block.
- **A rebuild replays in chain order.** The cache holds those events by their own blocks, so a new build (handler change, `version` bump) applies them where they happened, as a backfill would. Handlers whose result depends on the order between a child's early events and its link can differ between the live build and a rebuild. Write handlers so either order gives the same result (e.g. don't require the link to be processed first), or bump `version` to rebuild in chain order.

Reorgs and storage:
- Children are stored per instance (`_children`), with the block that linked them. A child delivered at discovery is stored with the discovery block, and so is any child found in its history.
- A reorg reverts every block above the common ancestor, so it also drops children linked in those blocks, at every depth (a dropped registry's grandchildren were linked in the same or later blocks). Their writes are reverted through the undo log, late history included. If the new fork links them again, they are discovered again.
- Children and their history spans are recorded in the coverage table. A rebuild finds them in the shared cache, level by level, with no log requests.
- The build id hashes the whole factory config (`address`, `contract`, `event`, `parameter`, `history`).

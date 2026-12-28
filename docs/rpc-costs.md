# RPC costs

What an always-on indexer costs at different providers, and how to spend less.

## Following the tip

`ws` subscribes to `newHeads`, so you pay for **every block on the chain**, whether or not it has your events. Providers price that very differently. Estimated cost of one always-on subscription for 30 days, in USD:

| Chain | Blocks/day | Header message | Alchemy | dRPC | Ankr |
|---|--:|--:|--:|--:|--:|
| Ethereum | 7,158 | 1,863 B | $8 (16M CU) | $1.30 (4.3M CU) | $2.15 |
| zkSync Era | 16,863 | 1,389 B | $14 (28M CU) | $3.04 (10M CU) | $5.06 |
| OP Mainnet | 43,200 | 1,822 B | $47 (95M CU) | $7.80 (26M CU) | $13 |
| Polygon PoS | 57,599 | 1,790 B | $62 (124M CU) | $10 (35M CU) | $17 |
| Arbitrum One | 296,755 | 1,691 B | $286 (602M CU) | $53 (178M CU) | $89 |
| Base | 432,000 | 1,846 B | $446 (957M CU) | $78 (259M CU) | $130 |

Pay-as-you-go list prices, checked 2026-12-28. Free allowances and plan discounts are not applied. A CU is not the same unit across providers, so compare the dollars.

- [Alchemy](https://www.alchemy.com/docs/reference/compute-unit-costs#webhooks-and-subscription-apis): 0.04 CU per byte delivered, at [$0.50 per 1M CU](https://www.alchemy.com/pricing) up to 300M a month and $0.45 above.
- [dRPC](https://drpc.org/docs/pricing/subscriptions/evm): 20 CU per notification, at [$0.30 per 1M CU](https://drpc.org/docs/pricing/compute-units).
- [Ankr](https://www.ankr.com/docs/rpc-service/pricing/): $0.00001 per notification.
- [Infura](https://docs.infura.io/concepts/websockets/) isn't in the table because it sells daily credit quotas: 50 credits per block, so 0.36M credits a day on Ethereum and 21.6M on Base.

These are calculated from published prices, not from bills. Block rates are averages over the preceding 0.7 to 7 days, and message sizes are medians from public endpoints. Block times change, and Alchemy's payload can differ from the one measured, so check your own usage page after a day. Not every provider serves every chain over websocket.

The table covers heads only. Everything else goes to `rpc` over HTTP and is billed per request.

## HTTP requests

USD per 1M requests, from the same price lists (Alchemy at its $0.50 rate):

| Method | Used for | Alchemy | dRPC | Ankr |
|---|---|--:|--:|--:|
| `eth_getLogs` | backfill, blocks that may match | $30 (60 CU) | $6 | $20 |
| `eth_call` | `client.readContract` in handlers | $13 (26 CU) | $6 | $20 |
| `eth_getBlockByNumber` | polling, finality, timestamps | $10 (20 CU) | $6 | $20 |
| `eth_blockNumber` | finality by confirmations | $5 (10 CU) | $6 | $20 |

## `eth_getLogs` ranges

A backfill needs about one request per allowed block range, more where logs are dense, so the range limit matters as much as the price:

| Plan | Blocks per request |
|---|---|
| [Alchemy](https://www.alchemy.com/docs/chains/ethereum/ethereum-api-endpoints/eth-get-logs) pay-as-you-go | Unlimited on Ethereum, Base, OP Mainnet, Arbitrum and Polygon; 10,000 on zkSync |
| Alchemy free | 10 |
| [dRPC](https://drpc.org/docs/ethereum-api/eventlogs/eth_getLogs) free | 100 |

dRPC's paid limit isn't documented. Its [free plan](https://drpc.org/docs/pricing/plans) also has no websocket or archive access.

At 10,000 blocks per request, samples of `examples/zksync-governance` took about 105 `eth_getLogs` per million blocks. That puts its full 39M-block history at roughly 5,000 requests, or $0.15 at Alchemy's prices. For most indexers, following the tip costs far more than the backfill.

## Spending less

- **Use a different provider for `ws`.** `ws` and `rpc` are independent, so heads can come from whoever is cheapest: `{ id: 1, rpc: ALCHEMY_URL, ws: DRPC_WS_URL }`.
- **Or drop `ws` and poll.** Set `pollingIntervalMs` to the delay you can accept. The default of 2 seconds is 1.3M requests a month before any other reads, which on a slow chain can cost more than the websocket. If blocks per poll approach `readiness.maxLagBlocks`, raise that too.

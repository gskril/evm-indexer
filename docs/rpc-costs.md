# RPC costs

What an always-on indexer costs at different providers, and how to spend less.

Prices are pay-as-you-go list prices, checked 2026-12-28, without free allowances or plan discounts.

## Following the tip

`ws` subscribes to `newHeads`, so you pay for **every block on the chain**, even ones without your events. Estimated cost of one subscription for 30 days:

| Chain | Blocks/day | Header message | Alchemy | dRPC | Ankr |
|---|--:|--:|--:|--:|--:|
| Ethereum | 7,158 | 1,863 B | $8 (16M CU) | $1.30 (4.3M CU) | $2.15 |
| zkSync Era | 16,863 | 1,389 B | $14 (28M CU) | $3.04 (10M CU) | $5.06 |
| OP Mainnet | 43,200 | 1,822 B | $47 (95M CU) | $7.80 (26M CU) | $13 |
| Polygon PoS | 57,599 | 1,790 B | $62 (124M CU) | $10 (35M CU) | $17 |
| Arbitrum One | 296,755 | 1,691 B | $286 (602M CU) | $53 (178M CU) | $89 |
| Base | 432,000 | 1,846 B | $446 (957M CU) | $78 (259M CU) | $130 |

- [Alchemy](https://www.alchemy.com/docs/reference/compute-unit-costs#webhooks-and-subscription-apis) charges 0.04 CU per byte, at [$0.50 per 1M CU](https://www.alchemy.com/pricing) ($0.45 above 300M a month).
- [dRPC](https://drpc.org/docs/pricing/subscriptions/evm) charges 20 CU per block, at [$0.30 per 1M CU](https://drpc.org/docs/pricing/compute-units).
- [Ankr](https://www.ankr.com/docs/rpc-service/pricing/) charges $0.00001 per block.
- [Infura](https://docs.infura.io/concepts/websockets/) sells daily quotas instead, and uses 50 credits per block.

These are calculated from recent block rates and header sizes measured on public endpoints, not from bills. Check your usage page after a day.

## HTTP requests

USD per 1M requests:

| Method | Used for | Alchemy | dRPC | Ankr |
|---|---|--:|--:|--:|
| `eth_getLogs` | backfill, blocks that may match | $30 (60 CU) | $6 | $20 |
| `eth_call` | `client.readContract` in handlers | $13 (26 CU) | $6 | $20 |
| `eth_getBlockByNumber` | polling, finality, timestamps | $10 (20 CU) | $6 | $20 |
| `eth_blockNumber` | finality by confirmations | $5 (10 CU) | $6 | $20 |

## `eth_getLogs` ranges

Backfills need about one request per allowed range, and more where logs are dense.

| Plan | Blocks per request |
|---|---|
| [Alchemy](https://www.alchemy.com/docs/chains/ethereum/ethereum-api-endpoints/eth-get-logs) pay-as-you-go | Unlimited on Ethereum, Base, OP Mainnet, Arbitrum and Polygon; 10,000 on zkSync |
| Alchemy free | 10 |
| [dRPC](https://drpc.org/docs/ethereum-api/eventlogs/eth_getLogs) free | 100 |

dRPC doesn't document its paid limit. Its [free plan](https://drpc.org/docs/pricing/plans) has no websocket or archive access.

Backfills are usually cheap. The full 39M-block history of `examples/zksync-governance` needs roughly 5,000 requests, or $0.15 on Alchemy (extrapolated from samples).

## Spending less

- **Use a cheaper provider for `ws`.** It can differ from `rpc`: `{ id: 1, rpc: ALCHEMY_URL, ws: DRPC_WS_URL }`.
- **Or drop `ws` and poll.** Set `pollingIntervalMs` to the delay you can accept. The 2-second default can cost more than a websocket on slow chains. On fast chains, raise `readiness.maxLagBlocks` if a poll can span more blocks than that.

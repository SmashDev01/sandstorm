# Sandstorm

Sandstorm is an experimental Ethereum MEV research project focused on transparent, non-predatory arbitrage and backrunning infrastructure.

## Network configuration

Current deployment target: Ethereum Sepolia (chain ID `11155111`). The scanner, V2/V3 factory discovery, QuoterV2 calls, contract-status check, and executor all use Sepolia addresses. The mainnet `ETH_WS_URL` variable is intentionally ignored. Set `SEPOLIA_WS_URL` only if you want to override the default shared PublicNode Sepolia WebSocket endpoint; shared public RPCs can be rate-limited.

## Current scope

- Read-only Ethereum JSON-RPC/WebSocket observation
- Pending-transaction telemetry and structured logging
- Swap-selector screening, pool discovery, read-only quote comparison and simulation endpoints
- Backrunning research that does not front-run or deliberately worsen a user's execution
- Candidate evaluation is restricted to token pairs with discovered cross-venue liquidity; screened pending swaps alone are not treated as arbitrage opportunities
- Quote and simulation handlers prefer fresh cached pool observations and treat on-demand RPC discovery as best-effort, preserving cached evaluation when the discovery endpoint is temporarily unavailable
- Reproducible benchmarks and analytics

The initial implementation is read-only. It does not load private keys, sign transactions, submit bundles, or broadcast transactions. Selector matches are classified as swap activity; they are not evidence of profitable arbitrage.

## Requirements

- Rust stable (edition 2021)
- An Ethereum WebSocket RPC endpoint for live pending-transaction notifications

## Quick start

1. Copy `.env.example` to `.env`.
2. Set `SEPOLIA_WS_URL` to a WebSocket endpoint from your RPC provider.
3. Run `cargo run`.

Sandstorm targets Ethereum Sepolia for the current test deployment. It uses `SEPOLIA_WS_URL` when supplied, otherwise the public shared Sepolia WebSocket endpoint. The public endpoint may be rate-limited. The app does not reuse a mainnet `ETH_WS_URL` for Sepolia calls.

The dashboard/API listens on port `8080` by default. Set `PORT` to override it.

## Deploy with Railway

The repository includes a root-level `Dockerfile`, which Railway can detect automatically.

1. Sign in to Railway and choose **New Project → Deploy from GitHub repo**.
2. Connect GitHub if prompted, then select `SmashDev01/sandstorm`.
3. Wait for the first Docker build and deployment.
4. Open the Sandstorm service's **Variables** tab and optionally add `SEPOLIA_WS_URL` with your provider's secure WebSocket endpoint, for example `wss://ethereum-sepolia-rpc.publicnode.com`.
5. Review and deploy the staged variable change.
6. In **Settings → Networking**, generate a public domain to open the dashboard.

Keep RPC API keys in Railway Variables only. Do not commit them to source code, paste them into issues, or reuse a key that has been exposed. If a key has been shared in chat or elsewhere, rotate it with the provider before deployment.

Railway automatically rebuilds and deploys when new commits are pushed to the connected branch.

## API

- `GET /api/status` — connection state and notification counters.
- `GET /api/transactions` — the latest unique pending transaction hashes observed.
- `GET /api/opportunities` — pending transactions whose calldata matches known swap-router selectors. These are screening candidates only, not verified arbitrage opportunities or profit estimates.
- `GET /api/pools` — recently discovered Ethereum Sepolia Uniswap V2 pair snapshots, including explicit `venue` and `factory_address` identifiers, raw reserves, reserve block timestamp, fetch-observation time, and ERC-20 token decimals when exposed.
- `GET /api/pools/v3` — recently discovered Uniswap V3 pool snapshots across the common 100, 500, 3000 and 10000 fee tiers, plus any fee tiers decoded from pending swap calldata. Every screened swap triggers read-only discovery against the configured Uniswap V2 and SushiSwap V2 factories and the Uniswap V3 factory, including explicit V2 venue/factory identity, pool address, fee tier, liquidity, `sqrtPriceX96`, tick, token decimals when available, and observation time. These are pool-state observations, not executable quotes.

- `GET /api/pools/v4` — recently verified standard hookless Uniswap V4 Sepolia pools. Candidate PoolIds are derived from token pairs plus the standard fee/tick-spacing tiers (100/1, 500/10, 3000/60, 10000/200); StateView `getSlot0` and `getLiquidity` must both return initialized, non-zero state before a pool is cached.
- `POST /api/quote/v4` — read-only Uniswap V4 Quoter exact-input quote. Send `token_in`, `token_out`, `fee`, and `amount_in` as a raw integer string. The endpoint verifies current StateView state before calling the V4 Quoter with `eth_call`; it returns raw output, gas estimate, PoolId and state fields. Only standard hookless pools are supported; custom hooks and custom tick-spacing keys are not enumerated.
- `GET /api/diagnostics/v4-sepolia` — checks Sepolia WETH/USDC across the four standard hookless fee tiers and returns each verified state/quote or its RPC error for a 0.001 WETH input. It never signs or submits a transaction. An empty result means no initialized standard hookless pool was verified for that key on the RPC's current state.
- `POST /api/arbitrage/evaluate-v4` — read-only two-leg route evaluator for fresh, active-liquidity Uniswap V3/V4 pools of the supplied token pair. Evaluates V3→V4, V4→V3, and V4→V4 combinations in both pool orderings using exact-input Quoter `eth_call` calls. Returns raw intermediate/final amounts and gross return only. Quoter gas estimates are diagnostics, not full executor transaction gas; this endpoint does not claim net profitability, sign, or submit transactions.
- `POST /api/quote` — read-only constant-product AMM estimate using caller-supplied reserves. Send `amount_in`, `reserve_in`, and `reserve_out` as integer strings, plus `fee_bps` as an integer (for example, `30` for 0.30%).
- `POST /api/quote/v3` — read-only Uniswap V3 QuoterV2 exact-input route simulation. Send `token_path` (2–10 token addresses), `fee_tiers` (one fee per hop), and `amount_in` as a raw integer string. The endpoint calls QuoterV2 using the configured WebSocket RPC and returns raw `amount_out` and `gas_estimate` values. The current endpoint accepts amounts up to `u128::MAX`.
- `POST /api/quote/v3/exact-output` — read-only Uniswap V3 QuoterV2 exact-output simulation. Send `token_path` and `fee_tiers` in forward trade order, plus `amount_out` as a raw integer string. The API reverses the packed path as required and returns required raw `amount_in` plus `gas_estimate`.
- `POST /api/quote/pool` — estimate output using a recently observed Uniswap V2 pool snapshot. Send `token_in`, `token_out`, `amount_in` (raw integer token units), and `fee_bps`. The response includes raw integer amounts, token decimal metadata, and formatted amounts when both token decimals are known. A quote is rejected when its stored pool observation is older than 120 seconds.
- `POST /api/compare` — compare a fresh Uniswap V2 reserve-based estimate with up to eight discovered Uniswap V3 fee-tier quotes for the same token pair. Send `token_in`, `token_out`, `amount_in` as a raw integer string, and optional `v2_fee_bps` (defaults to 30). The dashboard includes a form for this endpoint under Cross-venue quote comparison. A fresh V2 observation (≤120 seconds) is required; only fresh V3 pools with non-zero active liquidity are quoted via QuoterV2 `eth_call`. The response includes `best_gross_output_venue` and `best_gross_output_amount`, comparing raw output units only.
- `POST /api/arbitrage/simulate` — simulate two-leg V2→V3 and V3→V2 round trips for a user-supplied token pair and input amount. Requires fresh V2 reserves and at least one fresh non-zero-liquidity V3 pool. Returns gross return and gross PnL in raw input-token units, plus the V3 leg's gas estimate. The dashboard includes a separate two-leg simulation control. It excludes gas costs from PnL and never signs or sends transactions.
- `POST /api/backtest` — evaluate 1–10000 supplied historical quote samples. Each sample contains `timestamp_unix_secs`, `amount_in`, `amount_returned`, and `gas_cost_input_token` as integer strings (optional `label`). The gas cost must already be converted into raw input-token units. Optional `safety_margin_bps` (0–10000) pads gas costs before net PnL, win-rate and aggregate metrics are calculated. The dashboard includes a JSON dataset runner. This endpoint evaluates user-supplied history; it does not fetch or fabricate historical chain data.
- `GET /api/markets` — group discovered V2/V3 pools by token pair when at least two distinct pools have been observed.

V3 QuoterV2 responses are read-only simulations against the RPC node state at the time of the call; they are not execution guarantees and can change before inclusion. Separate V3 endpoints support both exact-input and exact-output paths. Quotes are not executable orders. V2 mathematical estimates are not executable quotes. Cross-venue comparisons rank gross output only and do not calculate net profit or account for gas conversion, slippage protection, routing competition, token transfer taxes, or a guarantee of execution. The V2 fee basis points are supplied by the caller and are not verified against each pair.
## Safety boundary

Sandstorm is intentionally designed for observation, simulation, and non-predatory execution research. It does not implement victim-targeting sandwich execution.


## Observed pool history

Sandstorm appends newly observed Uniswap V2 and V3 pool snapshots to JSONL storage. Configure `SANDSTORM_HISTORY_PATH` to choose the file location; the default is `./data/history.jsonl`. `GET /api/history` returns the latest 500 recorded events.

This is an observation archive, not a complete chain history or a backtest dataset by itself. V2 records contain observed reserves; V3 records contain observed `slot0` and active liquidity, but not the complete tick bitmap/liquidity distribution needed to replay arbitrary V3 trades exactly. The current backtester still requires user-supplied realized sample outputs and gas costs.

The Railway service currently has no attached volume. Its container filesystem is not durable across replacement/redeploy. For durable history, attach a Railway volume mounted at `/data` and set `SANDSTORM_HISTORY_PATH=/data/history.jsonl`. Without that volume, collection works while the current container lives but can be lost on redeploy.


## Unsigned executor calldata builder (not an execution service)

- `POST /api/executor/contract-status` — read-only Ethereum-Sepolia `eth_getCode` check for a supplied executor address. Reports whether bytecode exists and its byte length; it does not prove source identity, ownership, router approvals, funding, or safety.
- `POST /api/executor/calldata` — ABI-encodes an unsigned call to the owner-controlled executor for `v2_then_v3`, `v3_then_v2`, or `v3_then_v3`. Supply the deployed contract address, approved router addresses, token pair, V3 fee tier, raw integer input/minimum amounts, minimum profit, and deadline as strings where applicable.
- The response contains Ethereum Sepolia `chain_id`, `to`, `data`, and `value: 0x0`. The endpoint never signs or submits a transaction.
- For `v3_then_v2`, the encoder orders router arguments to match the Solidity function's V3-first signature.
- This endpoint does not confirm that the contract is deployed, the router addresses are approved, the executor has token balance, the allowances are available, or that the route is currently profitable. Minimum outputs must come from fresh, route-specific quotes. Simulate the exact transaction with the intended sender before any signing.

## Exact transaction gas estimation (read-only)

The API exposes `POST /api/gas/estimate` for Ethereum JSON-RPC `eth_estimateGas` against the latest state. Example request:

```json
{
  "from": "0x1111111111111111111111111111111111111111",
  "to": "0x2222222222222222222222222222222222222222",
  "data": "0x12345678",
  "value": "0x0"
}
```

The example addresses and calldata are placeholders, not a runnable swap. A successful result estimates gas only for the exact supplied transaction fields and the RPC node's latest state. The node may reject a simulation if the sender lacks ETH, token balance, or allowance, or if the calldata would revert. This endpoint does not construct router calldata, guarantee future execution, sign, or submit transactions. The dashboard's cross-venue cycle gas remains explicitly heuristic until a supported route builder supplies the actual router call and sender context.




## Sepolia V3 quote diagnostics

`GET /api/diagnostics/v3-quote` performs read-only `eth_call` requests against the configured Sepolia Uniswap QuoterV2 for 0.001 WETH → USDC at fee tiers 100, 500, 3000, and 10000. It returns each tier's output amount and QuoterV2 gas estimate, or the exact RPC/revert error for that tier. It never signs or submits a transaction. This diagnostic is intended to isolate quote/RPC failures; it is not an arbitrage profitability check.

## Atomic executor contract (Sepolia test deployment)

`contracts/SandstormArbitrageExecutor.sol` contains an owner-controlled, pre-funded two-venue executor for V2→V3, V3→V2, and V3→V3 routes. It:
- only calls router addresses explicitly approved by the owner;
- uses fixed, typed V2 `swapExactTokensForTokens` and V3 `exactInputSingle` interfaces (no arbitrary call target or calldata);
- enforces per-leg minimum outputs, a deadline, and a minimum final profit in the starting token;
- reverts the entire transaction if either leg fails or the minimum profit is not achieved;
- allows only the owner to execute routes or withdraw tokens.

A prior README revision recorded `0x7F00A771EBa409457940D1e9aecf2e14D4261C61` as a Sepolia deployment, but its source identity, owner, and router allowlists have not been re-verified in this deployment preparation. Do not send funds, approve tokens, or use that address until `eth_getCode`, the deployed ABI/runtime bytecode, `owner()`, and router allowlist reads are independently confirmed. It has **not** been funded or independently audited, and no live trade has been executed. Solidity CI compiles it with pinned solc 0.8.24 (optimizer + viaIR), runs local mock-router tests for both directions and rollback, and runs Ethereum mainnet-fork integration tests against the canonical Uniswap V2/V3 routers. The fork tests exercise both route directions with a deliberately unprofitable minimum-profit threshold and verify that the executor reverts through its loss/profit safety guards. This confirms router-call compatibility and loss rejection for those test inputs; it does **not** prove a profitable route exists, establish execution reliability under changing market conditions, or replace an independent security audit. Before deployment, independently verify every router and token address, review token compatibility (fee-on-transfer/rebasing tokens are unsupported), obtain an audit, and run a controlled deployment rehearsal. Do not fund or approve routers until those checks are complete. No private key is stored by Sandstorm.


## Corrected Sepolia executor and dry-run behavior

The current corrected Sepolia executor is `0x7d59AEC53fF3e5B90712d0E24E85a56256BdCafA`. Its deployed executable runtime has been compared against the pinned Solidity source; only the compiler's IPFS metadata fingerprint differs. The owner read-back matches the configured owner, and the candidate Uniswap V3 SwapRouter02 allowlist read-back is `false`.

The read-only executor dry-run targets this corrected address. It temporarily overrides the executor's WETH balance and the V2/V3 router allowlist mapping slots inside `eth_call` only, so it can test router compatibility without sending approval transactions. These state overrides are not persisted on-chain: the live router approvals remain disabled. The dry-run also checks current V2/V3 quotes and estimates gas. It never signs or broadcasts a transaction, and a passing simulation is not proof of future profitability.

The old address `0xB0c8F0eb0138B38D23A188c090F206B3bA946580` is obsolete and must not be funded or approved. No live trade or profitable execution has been established.

# Sandstorm

Sandstorm is an experimental Ethereum MEV research project focused on transparent, non-predatory arbitrage and backrunning infrastructure.

## Current scope

- Read-only Ethereum JSON-RPC/WebSocket observation
- Pending-transaction telemetry and structured logging
- Opportunity analysis and simulation (planned)
- Backrunning research that does not front-run or deliberately worsen a user's execution
- Reproducible benchmarks and analytics

The initial implementation is read-only. It does not load private keys, sign transactions, submit bundles, or broadcast transactions.

## Requirements

- Rust stable (edition 2021)
- An Ethereum WebSocket RPC endpoint for live pending-transaction notifications

## Quick start

1. Copy `.env.example` to `.env`.
2. Set `ETH_WS_URL` to a WebSocket endpoint from your RPC provider.
3. Run `cargo run`.

If `ETH_WS_URL` is not set, Sandstorm starts the dashboard/API in offline mode and keeps running. The dashboard remains available, but live transaction data will not appear until an Ethereum WebSocket endpoint is configured.

The dashboard/API listens on port `8080` by default. Set `PORT` to override it.

## Deploy with Railway

The repository includes a root-level `Dockerfile`, which Railway can detect automatically.

1. Sign in to Railway and choose **New Project → Deploy from GitHub repo**.
2. Connect GitHub if prompted, then select `SmashDev01/sandstorm`.
3. Wait for the first Docker build and deployment.
4. Open the Sandstorm service's **Variables** tab and add `ETH_WS_URL` with your provider's secure WebSocket endpoint, for example `wss://eth-mainnet.g.alchemy.com/v2/YOUR_NEW_API_KEY`.
5. Review and deploy the staged variable change.
6. In **Settings → Networking**, generate a public domain to open the dashboard.

Keep RPC API keys in Railway Variables only. Do not commit them to source code, paste them into issues, or reuse a key that has been exposed. If a key has been shared in chat or elsewhere, rotate it with the provider before deployment.

Railway automatically rebuilds and deploys when new commits are pushed to the connected branch.

## API

- `GET /api/status` — connection state and notification counters.
- `GET /api/transactions` — the latest unique pending transaction hashes observed.
- `GET /api/opportunities` — pending transactions whose calldata matches known swap-router selectors. These are screening candidates only, not verified arbitrage opportunities or profit estimates.\n- `POST /api/quote` — read-only constant-product AMM estimate. Send JSON with `amount_in`, `reserve_in`, and `reserve_out` as integer strings, plus `fee_bps` as an integer (for example, `30` for 0.30%). Returns `amount_out` as an integer string. This uses caller-supplied reserves; it does not fetch live pool state, account for token decimals, or guarantee execution.

## Safety boundary

Sandstorm is intentionally designed for observation, simulation, and non-predatory execution research. It does not implement victim-targeting sandwich execution.

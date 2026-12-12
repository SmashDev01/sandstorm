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

## API

- `GET /api/status` — connection state and notification counters.
- `GET /api/transactions` — the latest unique pending transaction hashes observed.

## Safety boundary

Sandstorm is intentionally designed for observation, simulation, and non-predatory execution research. It does not implement victim-targeting sandwich execution.

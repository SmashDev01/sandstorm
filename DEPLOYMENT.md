# Sandstorm deployment

## Split deployment

- Vercel serves the static dashboard from the `dashboard/` directory.
- Render runs the Rust API and Sepolia WebSocket observer from the repository root using the root `Dockerfile`.
- `dashboard/vercel.json` forwards `/api/*` requests to `https://sandstorm-api.onrender.com/api/*`.

## Render

Create a Blueprint from this repository and select `render.yaml`. The blueprint creates the `sandstorm-api` Docker web service in Frankfurt, uses `/api/status` as its health check, and starts in read-only mode. The service uses the built-in public Sepolia WebSocket endpoint unless `SEPOLIA_WS_URL` is configured as a secret environment variable. Do not add private keys or executor credentials.

The free Render instance is suitable for initial connectivity testing, not guaranteed always-on production. It can spin down after inactivity and restart at any time. The Vercel dashboard polls the API, which can keep the HTTP service active while the dashboard is open, but cold starts and RPC rate limits remain possible. Render's always-on service currently starts at $7/month.

## Verification

After the Render service is live, verify:

1. `GET https://sandstorm-api.onrender.com/api/status` returns JSON with `connected` and counters.
2. `GET https://sandstorm-dashboard.vercel.app/api/status` returns the same API JSON through the Vercel rewrite.
3. The dashboard reports RPC connected only after the Sepolia WebSocket subscription succeeds.
4. `GET /api/diagnostics/v4-sepolia` and `GET /api/pools/v4` return read-only results. A quote is not proof of arbitrage profitability.

The executor remains unchanged. No signing, approvals, funding, or transaction broadcast is part of this deployment.

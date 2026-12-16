mod api;
mod backtest;
mod executor;
mod metrics;
mod network;
mod opportunity;
pub mod pool;
mod quote;
pub mod simulator;
mod transaction;
mod v3_pool;

use api::{
    record_opportunity, record_pool, record_transaction, record_v2_swap_decode,
    record_v2_venue_lookup, record_v3_pool, serve, set_connected, AppState, DashboardSnapshot,
    HistoryStore,
};
use futures_util::{SinkExt, StreamExt};
use metrics::{summary_interval, PendingMetrics};
use opportunity::candidate_from_transaction;
use pool::{
    decode_decimals, decode_pair_address, decode_reserves, decode_token_address, encode_decimals,
    encode_get_pair, encode_get_reserves, encode_token0, encode_token1, eth_call_request,
    PoolSnapshot, V2_VENUES,
};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    select,
    sync::{RwLock, Semaphore},
    time::interval,
};
use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream};
use tracing::{error, info, warn};
use transaction::pending_transaction_hash;
use v3_pool::{
    decode_liquidity, decode_pool_address, decode_slot0, encode_get_pool, encode_liquidity,
    encode_slot0, V3PoolSnapshot, UNISWAP_V3_FACTORY,
};

fn install_crypto_provider() {
    // Select Ring explicitly because multiple TLS providers may be compiled in.
    // Rustls currently deprecates this constructor while retaining it for Ring users.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    provider
        .install_default()
        .expect("failed to install the Rustls Ring CryptoProvider");
}

#[tokio::main]
async fn main() {
    install_crypto_provider();
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let history_path = std::env::var("SANDSTORM_HISTORY_PATH")
        .unwrap_or_else(|_| "./data/history.jsonl".to_owned());
    let history = match HistoryStore::new(std::path::PathBuf::from(&history_path)) {
        Ok(store) => {
            info!(path = %history_path, "append-only pool history enabled");
            Some(Arc::new(std::sync::Mutex::new(store)))
        }
        Err(err) => {
            warn!(path = %history_path, error = %err, "pool history disabled because storage could not be opened");
            None
        }
    };
    let state = AppState {
        dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
        history,
    };
    let port = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);
    let api_state = state.clone();
    tokio::spawn(async move {
        if let Err(err) = serve(api_state, port).await {
            error!(error = %err, "dashboard/API server stopped");
        }
    });

    let pool_slots = Arc::new(Semaphore::new(2));
    match crate::network::websocket_url_env() {
        Ok(endpoint) if !endpoint.trim().is_empty() => loop {
            if let Err(err) =
                observe_pending_transactions(&endpoint, state.clone(), pool_slots.clone()).await
            {
                error!(error = %err, "Ethereum WebSocket observer failed");
            }
            set_connected(&state, false).await;
            warn!("Ethereum WebSocket observer stopped; retrying in 5 seconds");
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        },
        _ => {
            warn!(
                "SEPOLIA_WS_URL is not configured; dashboard API remains available in offline mode"
            );
            info!("No network connection or transaction submission performed.");
            std::future::pending::<()>().await;
        }
    }
}

/// Uses read-only factory lookups to resolve each adjacent token pair across
/// explicitly identified Ethereum-mainnet V2 venues.
async fn discover_candidate_pools(
    endpoint: &str,
    state: &AppState,
    transaction_hash: &str,
    token_path: &[String],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if token_path.len() < 2 || token_path.len() > 10 {
        return Ok(());
    }
    let (mut socket, _) = connect_async(endpoint).await?;
    let mut request_id = 1_u64;
    for pair_tokens in token_path.windows(2) {
        let token_in = &pair_tokens[0];
        let token_out = &pair_tokens[1];
        let calldata = encode_get_pair(token_in, token_out)
            .ok_or_else(|| std::io::Error::other("invalid token address in swap path"))?;
        for (venue, factory_address) in V2_VENUES {
            record_v2_venue_lookup(state, venue, factory_address, "attempt", None).await;
            let result = match eth_call(&mut socket, request_id, factory_address, &calldata).await {
                Ok(result) => result,
                Err(error) => {
                    record_v2_venue_lookup(state, venue, factory_address, "rpc_error", None).await;
                    warn!(
                        transaction_hash,
                        venue,
                        factory_address,
                        error = %error,
                        "V2 factory lookup failed; reconnecting before checking the next venue"
                    );
                    // A failed call must not silently prevent the next configured
                    // venue from being checked. Reconnect to recover from a closed or
                    // desynchronized socket; if reconnecting also fails, surface it.
                    socket = match connect_async(endpoint).await {
                        Ok((reconnected, _)) => reconnected,
                        Err(reconnect_error) => return Err(reconnect_error.into()),
                    };
                    continue;
                }
            };
            request_id += 1;
            let pair_address = match decode_pair_address(&result) {
                Some(Some(address)) => address,
                Some(None) => {
                    record_v2_venue_lookup(state, venue, factory_address, "no_pair", None).await;
                    tracing::debug!(
                        transaction_hash,
                        venue,
                        factory_address,
                        token_in,
                        token_out,
                        "no V2 factory pair exists for observed swap hop"
                    );
                    continue;
                }
                None => {
                    record_v2_venue_lookup(state, venue, factory_address, "invalid_response", None)
                        .await;
                    warn!(
                        transaction_hash,
                        venue,
                        factory_address,
                        "V2 factory returned an invalid pair address response"
                    );
                    continue;
                }
            };
            let token0_call =
                eth_call(&mut socket, request_id, &pair_address, &encode_token0()).await?;
            request_id += 1;
            let token1_call =
                eth_call(&mut socket, request_id, &pair_address, &encode_token1()).await?;
            request_id += 1;
            let Some(token0) = decode_token_address(&token0_call) else {
                continue;
            };
            let Some(token1) = decode_token_address(&token1_call) else {
                continue;
            };
            let token0_decimals = eth_call(&mut socket, request_id, &token0, &encode_decimals())
                .await
                .ok()
                .and_then(|result| decode_decimals(&result));
            request_id += 1;
            let token1_decimals = eth_call(&mut socket, request_id, &token1, &encode_decimals())
                .await
                .ok()
                .and_then(|result| decode_decimals(&result));
            request_id += 1;
            let reserves_call = eth_call(
                &mut socket,
                request_id,
                &pair_address,
                &encode_get_reserves(),
            )
            .await?;
            request_id += 1;
            let pair_matches_path = (token0.eq_ignore_ascii_case(token_in)
                && token1.eq_ignore_ascii_case(token_out))
                || (token0.eq_ignore_ascii_case(token_out)
                    && token1.eq_ignore_ascii_case(token_in));
            if !pair_matches_path {
                warn!(
                    transaction_hash,
                    venue,
                    factory_address,
                    pair_address,
                    token_in,
                    token_out,
                    "factory pair token metadata did not match requested swap path; skipping snapshot"
                );
                continue;
            }
            let Some((reserve0, reserve1, reserve_timestamp)) = decode_reserves(&reserves_call)
            else {
                continue;
            };
            record_v2_venue_lookup(
                state,
                venue,
                factory_address,
                "pair_verified",
                Some(&pair_address),
            )
            .await;
            tracing::info!(
                transaction_hash,
                venue,
                factory_address,
                pair_address,
                token_in,
                token_out,
                reserve0,
                reserve1,
                "verified V2 pair snapshot discovered"
            );
            record_pool(
                state,
                PoolSnapshot {
                    transaction_hash: transaction_hash.to_owned(),
                    token_in: token_in.clone(),
                    token_out: token_out.clone(),
                    pair_address,
                    venue: (*venue).to_owned(),
                    factory_address: (*factory_address).to_owned(),
                    token0,
                    token0_decimals,
                    token1_decimals,
                    reserve0: reserve0.to_string(),
                    reserve1: reserve1.to_string(),
                    reserve_timestamp,
                    observed_at_unix_secs: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs(),
                },
            )
            .await;
        }
    }
    Ok(())
}

/// Discovers V3 pools across the common fee tiers for every adjacent token pair.
/// Decoded swap fee tiers are included first; standard tiers fill out the cross-venue
/// search. All reads use eth_call and no transaction is submitted.
async fn discover_candidate_v3_pools(
    endpoint: &str,
    state: &AppState,
    transaction_hash: &str,
    token_path: &[String],
    decoded_fee_tiers: &[u32],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if token_path.len() < 2 || token_path.len() > 10 {
        return Ok(());
    }
    let common_fee_tiers = [100_u32, 500, 3000, 10000];
    let (mut socket, _) = connect_async(endpoint).await?;
    let mut request_id = 1_u64;
    for (hop_index, pair_tokens) in token_path.windows(2).enumerate() {
        let token_in = &pair_tokens[0];
        let token_out = &pair_tokens[1];
        let mut hop_fee_tiers = common_fee_tiers.to_vec();
        if let Some(decoded_fee_tier) = decoded_fee_tiers.get(hop_index) {
            if !hop_fee_tiers.contains(decoded_fee_tier) {
                hop_fee_tiers.push(*decoded_fee_tier);
            }
        }
        for fee_tier in &hop_fee_tiers {
            let calldata = encode_get_pool(token_in, token_out, *fee_tier)
                .ok_or_else(|| std::io::Error::other("invalid V3 token path or fee tier"))?;
            let result = eth_call(&mut socket, request_id, UNISWAP_V3_FACTORY, &calldata).await?;
            request_id += 1;
            let Some(pool_address) = decode_pool_address(&result).flatten() else {
                continue;
            };
            let token0_result =
                eth_call(&mut socket, request_id, &pool_address, &encode_token0()).await?;
            request_id += 1;
            let token1_result =
                eth_call(&mut socket, request_id, &pool_address, &encode_token1()).await?;
            request_id += 1;
            let (Some(token0), Some(token1)) = (
                decode_token_address(&token0_result),
                decode_token_address(&token1_result),
            ) else {
                continue;
            };
            let matches_path = (token0.eq_ignore_ascii_case(token_in)
                && token1.eq_ignore_ascii_case(token_out))
                || (token0.eq_ignore_ascii_case(token_out)
                    && token1.eq_ignore_ascii_case(token_in));
            if !matches_path {
                warn!(
                    transaction_hash,
                    pool_address,
                    "V3 factory pool token metadata did not match swap path; skipping"
                );
                continue;
            }
            let token0_decimals = eth_call(&mut socket, request_id, &token0, &encode_decimals())
                .await
                .ok()
                .and_then(|value| decode_decimals(&value));
            request_id += 1;
            let token1_decimals = eth_call(&mut socket, request_id, &token1, &encode_decimals())
                .await
                .ok()
                .and_then(|value| decode_decimals(&value));
            request_id += 1;
            let liquidity_result =
                eth_call(&mut socket, request_id, &pool_address, &encode_liquidity()).await?;
            request_id += 1;
            let slot0_result =
                eth_call(&mut socket, request_id, &pool_address, &encode_slot0()).await?;
            request_id += 1;
            let (Some(liquidity), Some((sqrt_price_x96, tick))) = (
                decode_liquidity(&liquidity_result),
                decode_slot0(&slot0_result),
            ) else {
                continue;
            };
            record_v3_pool(
                state,
                V3PoolSnapshot {
                    transaction_hash: transaction_hash.to_owned(),
                    token_in: token_in.clone(),
                    token_out: token_out.clone(),
                    pool_address,
                    token0,
                    token1,
                    token0_decimals,
                    token1_decimals,
                    fee_tier: *fee_tier,
                    sqrt_price_x96,
                    tick,
                    liquidity,
                    observed_at_unix_secs: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs(),
                },
            )
            .await;
        }
    }
    Ok(())
}

async fn eth_call<S>(
    socket: &mut WebSocketStream<S>,
    id: u64,
    to: &str,
    data: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = eth_call_request(id, to, data)
        .ok_or_else(|| std::io::Error::other("invalid eth_call request"))?;
    socket
        .send(Message::Text(request.to_string().into()))
        .await?;
    loop {
        let Some(message) = socket.next().await else {
            return Err(std::io::Error::other("pool RPC WebSocket closed").into());
        };
        match message? {
            Message::Text(text) => {
                let response: Value = serde_json::from_str(&text)?;
                if response.get("id").and_then(Value::as_u64) != Some(id) {
                    continue;
                }
                if let Some(error) = response.get("error") {
                    return Err(std::io::Error::other(format!("eth_call failed: {error}")).into());
                }
                let result = response
                    .get("result")
                    .and_then(Value::as_str)
                    .ok_or_else(|| std::io::Error::other("eth_call response missing result"))?;
                return Ok(result.to_owned());
            }
            Message::Ping(payload) => socket.send(Message::Pong(payload)).await?,
            Message::Close(_) => {
                return Err(std::io::Error::other("pool RPC WebSocket closed").into())
            }
            _ => {}
        }
    }
}
async fn observe_pending_transactions(
    endpoint: &str,
    state: AppState,
    pool_slots: Arc<Semaphore>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("connecting to Ethereum WebSocket endpoint in read-only mode");
    let (mut socket, response) = connect_async(endpoint).await?;
    info!(status = %response.status(), "WebSocket connected");

    let subscription = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_subscribe",
        "params": ["newPendingTransactions"]
    });
    socket
        .send(Message::Text(subscription.to_string().into()))
        .await?;

    let mut metrics = PendingMetrics::default();
    let mut report_tick = interval(summary_interval());
    let mut subscription_id: Option<String> = None;
    let mut lookup_requests: HashMap<u64, String> = HashMap::new();
    let mut next_request_id = 2_u64;

    loop {
        select! {
            message = socket.next() => {
                let Some(message) = message else {
                    warn!("Ethereum WebSocket stream ended; provider closed the connection");
                    break;
                };
                match message? {
                    Message::Text(text) => {
                        let parsed: Value = match serde_json::from_str(&text) {
                            Ok(value) => value,
                            Err(err) => { warn!(error = %err, "received invalid JSON message"); continue; }
                        };
                        if let Some(id) = parsed.get("result").and_then(Value::as_str) {
                            if parsed.get("id").and_then(Value::as_u64) == Some(1) {
                                subscription_id = Some(id.to_owned());
                                set_connected(&state, true).await;
                                info!(subscription = %id, "pending transaction subscription active");
                                continue;
                            }
                        }
                        if let Some(request_id) = parsed.get("id").and_then(Value::as_u64) {
                            if let Some(hash) = lookup_requests.remove(&request_id) {
                                if let Some(input) = parsed.get("result").and_then(|tx| tx.get("input")).and_then(Value::as_str) {
                                    let transaction_value = parsed.get("result").and_then(|tx| tx.get("value")).and_then(Value::as_str);
                                    if let Some(candidate) = candidate_from_transaction(&hash, input, transaction_value) {
                                        info!(transaction_hash = %hash, protocol = %candidate.protocol_hint, selector = %candidate.selector, "swap activity candidate screened");
                                        record_opportunity(&state, candidate.clone()).await;
                                        if let Some(decoded) = candidate.decoded_swap {
                                            if candidate.protocol_hint == "v2-compatible-router" {
                                                record_v2_swap_decode(
                                                    &state,
                                                    &candidate.selector,
                                                    &decoded.method,
                                                    &decoded.token_path,
                                                )
                                                .await;
                                            }
                                            let path = decoded.token_path;
                                            let fee_tiers = decoded.fee_tiers;
                                            let endpoint = endpoint.to_owned();
                                            let state = state.clone();
                                            let slots = pool_slots.clone();
                                            let transaction_hash = candidate.hash;
                                            tokio::spawn(async move {
                                                let Ok(_permit) = slots.acquire_owned().await else { return; };
                                                let v2_result = discover_candidate_pools(
                                                    &endpoint,
                                                    &state,
                                                    &transaction_hash,
                                                    &path,
                                                )
                                                .await;
                                                if let Err(err) = v2_result {
                                                    warn!(
                                                        transaction_hash = %transaction_hash,
                                                        error = %err,
                                                        "cross-protocol V2 pool lookup failed"
                                                    );
                                                }
                                                let v3_result = discover_candidate_v3_pools(
                                                    &endpoint,
                                                    &state,
                                                    &transaction_hash,
                                                    &path,
                                                    &fee_tiers,
                                                )
                                                .await;
                                                if let Err(err) = v3_result {
                                                    warn!(
                                                        transaction_hash = %transaction_hash,
                                                        error = %err,
                                                        "cross-protocol V3 pool lookup failed"
                                                    );
                                                }
                                            });
                                        }
                                    }
                                }
                                continue;
                            }
                        }
                        if let Some(hash) = pending_transaction_hash(&parsed) {
                            let is_new = metrics.record(hash);
                            record_transaction(
                                &state,
                                hash,
                                is_new,
                                metrics.total_notifications,
                                metrics.unique_transactions,
                                metrics.duplicate_notifications,
                            )
                            .await;
                            if is_new {
                                info!(transaction_hash = %hash, unique_seen = metrics.unique_count(), "pending transaction observed");
                                let request_id = next_request_id;
                                next_request_id = next_request_id.saturating_add(1);
                                lookup_requests.insert(request_id, hash.to_owned());
                                let lookup = json!({
                                    "jsonrpc": "2.0",
                                    "id": request_id,
                                    "method": "eth_getTransactionByHash",
                                    "params": [hash]
                                });
                                socket.send(Message::Text(lookup.to_string().into())).await?;
                            }
                        } else if let Some(err) = parsed.get("error") {
                            if parsed.get("id").and_then(Value::as_u64) == Some(1) {
                                return Err(std::io::Error::other(format!("subscription rejected: {err}")).into());
                            }
                            warn!(error = %err, "JSON-RPC returned an error");
                        }
                    }
                    Message::Ping(payload) => socket.send(Message::Pong(payload)).await?,
                    Message::Close(frame) => {
                        warn!(?frame, subscribed = subscription_id.is_some(), "WebSocket closed by provider");
                        break;
                    }
                    _ => {}
                }
            }
            _ = report_tick.tick() => {
                info!(summary = %metrics.summary(), "pending transaction telemetry");
            }
        }
    }
    set_connected(&state, false).await;
    if let Some(id) = subscription_id {
        info!(subscription = %id, summary = %metrics.summary(), "observer disconnected");
    }
    Ok(())
}

#[cfg(test)]
mod observer_tests {
    use super::*;
    use crate::pool::{SUSHISWAP_V2_FACTORY, UNISWAP_V2_FACTORY};
    use tokio_tungstenite::accept_async;

    #[tokio::test]
    async fn pool_discovery_reads_factory_pair_metadata_and_reserves() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let token_in = format!("0x{}", "1".repeat(40));
        let token_out = format!("0x{}", "2".repeat(40));
        let pair_address = format!("0x{}", "3".repeat(40));
        let transaction_hash = format!("0x{}", "a".repeat(64));

        let provider_pair = pair_address.clone();
        let provider_token_in = token_in.clone();
        let provider_token_out = token_out.clone();
        let provider = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();

            for step in 0..7 {
                let message = socket.next().await.unwrap().unwrap();
                let request: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
                assert_eq!(request["method"], "eth_call");
                let id = request["id"].as_u64().unwrap();
                let result = match step {
                    0 => {
                        assert_eq!(request["params"][0]["to"], UNISWAP_V2_FACTORY);
                        format!("0x{}{}", "0".repeat(24), &provider_pair[2..])
                    }
                    1 => {
                        assert_eq!(request["params"][0]["to"], provider_pair);
                        format!("0x{}{}", "0".repeat(24), "1".repeat(40))
                    }
                    2 => {
                        assert_eq!(request["params"][0]["to"], provider_pair);
                        format!("0x{}{}", "0".repeat(24), "2".repeat(40))
                    }
                    3 => {
                        assert_eq!(request["params"][0]["to"], provider_token_in);
                        assert_eq!(request["params"][0]["data"], "0x313ce567");
                        format!("0x{:064x}", 18_u8)
                    }
                    4 => {
                        assert_eq!(request["params"][0]["to"], provider_token_out);
                        assert_eq!(request["params"][0]["data"], "0x313ce567");
                        format!("0x{:064x}", 6_u8)
                    }
                    5 => {
                        assert_eq!(request["params"][0]["to"], provider_pair);
                        format!("0x{:064x}{:064x}{:064x}", 1_000_u64, 2_000_u64, 123_456_u64)
                    }
                    _ => {
                        assert_eq!(request["params"][0]["to"], SUSHISWAP_V2_FACTORY);
                        format!("0x{}", "0".repeat(64))
                    }
                };
                socket
                    .send(Message::Text(
                        json!({"jsonrpc":"2.0","id":id,"result":result})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
            }
            socket.close(None).await.unwrap();
        });

        let state = AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
            history: None,
        };
        let endpoint = format!("ws://{address}");
        discover_candidate_pools(
            &endpoint,
            &state,
            &transaction_hash,
            &[token_in.clone(), token_out.clone()],
        )
        .await
        .unwrap();
        provider.await.unwrap();

        let snapshot = state.dashboard.read().await.clone();
        assert_eq!(snapshot.pools.len(), 1);
        assert_eq!(snapshot.pools[0].transaction_hash, transaction_hash);
        assert_eq!(snapshot.pools[0].pair_address, pair_address);
        assert_eq!(snapshot.pools[0].venue, "Uniswap V2");
        assert_eq!(snapshot.pools[0].factory_address, UNISWAP_V2_FACTORY);
        assert_eq!(snapshot.pools[0].token0, token_in);
        assert_eq!(snapshot.pools[0].token0_decimals, Some(18));
        assert_eq!(snapshot.pools[0].token1_decimals, Some(6));
        assert_eq!(snapshot.pools[0].token_in, token_in);
        assert_eq!(snapshot.pools[0].token_out, token_out);
        assert_eq!(snapshot.pools[0].reserve0, "1000");
        assert_eq!(snapshot.pools[0].reserve1, "2000");
        assert_eq!(snapshot.pools[0].reserve_timestamp, 123_456);
    }

    #[tokio::test]
    async fn pool_discovery_reads_sushiswap_v2_pair_metadata_and_reserves() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let token_in = format!("0x{}", "1".repeat(40));
        let token_out = format!("0x{}", "2".repeat(40));
        let pair_address = format!("0x{}", "3".repeat(40));
        let transaction_hash = format!("0x{}", "a".repeat(64));

        let provider_pair = pair_address.clone();
        let provider_token_in = token_in.clone();
        let provider_token_out = token_out.clone();
        let provider = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();

            for step in 0..7 {
                let message = socket.next().await.unwrap().unwrap();
                let request: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
                assert_eq!(request["method"], "eth_call");
                let id = request["id"].as_u64().unwrap();
                let result = match step {
                    0 => {
                        assert_eq!(request["params"][0]["to"], UNISWAP_V2_FACTORY);
                        format!("0x{}", "0".repeat(64))
                    }
                    1 => {
                        assert_eq!(request["params"][0]["to"], SUSHISWAP_V2_FACTORY);
                        format!("0x{}{}", "0".repeat(24), &provider_pair[2..])
                    }
                    2 => {
                        assert_eq!(request["params"][0]["to"], provider_pair);
                        format!("0x{}{}", "0".repeat(24), "1".repeat(40))
                    }
                    3 => {
                        assert_eq!(request["params"][0]["to"], provider_pair);
                        format!("0x{}{}", "0".repeat(24), "2".repeat(40))
                    }
                    4 => {
                        assert_eq!(request["params"][0]["to"], provider_token_in);
                        assert_eq!(request["params"][0]["data"], "0x313ce567");
                        format!("0x{:064x}", 18_u8)
                    }
                    5 => {
                        assert_eq!(request["params"][0]["to"], provider_token_out);
                        assert_eq!(request["params"][0]["data"], "0x313ce567");
                        format!("0x{:064x}", 6_u8)
                    }
                    _ => {
                        assert_eq!(request["params"][0]["to"], provider_pair);
                        format!("0x{:064x}{:064x}{:064x}", 1_000_u64, 2_000_u64, 123_456_u64)
                    }
                };
                socket
                    .send(Message::Text(
                        json!({"jsonrpc":"2.0","id":id,"result":result})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
            }
            socket.close(None).await.unwrap();
        });

        let state = AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
            history: None,
        };
        let endpoint = format!("ws://{address}");
        discover_candidate_pools(
            &endpoint,
            &state,
            &transaction_hash,
            &[token_in.clone(), token_out.clone()],
        )
        .await
        .unwrap();
        provider.await.unwrap();

        let snapshot = state.dashboard.read().await.clone();
        assert_eq!(snapshot.pools.len(), 1);
        assert_eq!(snapshot.pools[0].transaction_hash, transaction_hash);
        assert_eq!(snapshot.pools[0].pair_address, pair_address);
        assert_eq!(snapshot.pools[0].venue, "SushiSwap V2");
        assert_eq!(snapshot.pools[0].factory_address, SUSHISWAP_V2_FACTORY);
        assert_eq!(snapshot.pools[0].token0, token_in);
        assert_eq!(snapshot.pools[0].token0_decimals, Some(18));
        assert_eq!(snapshot.pools[0].token1_decimals, Some(6));
        assert_eq!(snapshot.pools[0].token_in, token_in);
        assert_eq!(snapshot.pools[0].token_out, token_out);
        assert_eq!(snapshot.pools[0].reserve0, "1000");
        assert_eq!(snapshot.pools[0].reserve1, "2000");
        assert_eq!(snapshot.pools[0].reserve_timestamp, 123_456);
    }

    #[tokio::test]
    async fn observer_receives_pending_hash_and_updates_dashboard_state() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hash = format!("0x{}", "a".repeat(64));

        let provider_hash = hash.clone();
        let provider = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();

            let subscription_request = socket.next().await.unwrap().unwrap();
            let request: Value =
                serde_json::from_str(subscription_request.to_text().unwrap()).unwrap();
            assert_eq!(request["method"], "eth_subscribe");
            assert_eq!(request["params"][0], "newPendingTransactions");

            socket
                .send(Message::Text(
                    json!({"jsonrpc":"2.0","id":1,"result":"0xsubscription"})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            socket
                .send(Message::Text(
                    json!({
                        "jsonrpc":"2.0",
                        "method":"eth_subscription",
                        "params":{
                            "subscription":"0xsubscription",
                            "result":provider_hash
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();

            let lookup_request = socket.next().await.unwrap().unwrap();
            let lookup: Value = serde_json::from_str(lookup_request.to_text().unwrap()).unwrap();
            assert_eq!(lookup["method"], "eth_getTransactionByHash");
            assert_eq!(lookup["params"][0], provider_hash);
            socket
                .send(Message::Text(
                    json!({
                        "jsonrpc":"2.0",
                        "id":lookup["id"],
                        "result":{"hash":provider_hash,"input":"0x38ed1739deadbeef"}
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            socket.close(None).await.unwrap();
        });

        let state = AppState {
            dashboard: Arc::new(RwLock::new(DashboardSnapshot::default())),
            history: None,
        };
        let endpoint = format!("ws://{address}");
        observe_pending_transactions(&endpoint, state.clone(), Arc::new(Semaphore::new(1)))
            .await
            .unwrap();
        provider.await.unwrap();

        let snapshot = state.dashboard.read().await.clone();
        assert!(!snapshot.connected);
        assert_eq!(snapshot.total_notifications, 1);
        assert_eq!(snapshot.unique_transactions, 1);
        assert_eq!(snapshot.latest_transactions.len(), 1);
        assert_eq!(snapshot.latest_transactions[0].hash, hash);
        assert_eq!(snapshot.opportunity_candidates.len(), 1);
        assert_eq!(
            snapshot.opportunity_candidates[0].protocol_hint,
            "v2-compatible-router"
        );
    }
}
